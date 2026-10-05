// Package bind decodes and validates request input (body, query, path).
//
// Validation uses go-playground/validator. Each constraint can be mapped to a business
// error code with the `errcode` struct tag, mirroring `@NotBlank(message = "4000012")`:
//
//	Name string `json:"name" validate:"required,max=255" errcode:"required=4000012,max=4000013"`
//	Kind Kind   `json:"kind" validate:"required,enum"     errcode:"4000029"` // one code for all tags
package bind

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"

	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"

	"github.com/ntdat104/go-template/internal/apperr"
)

var (
	validate = newValidator()
	tagCache sync.Map // reflect.Type+namespace -> map[string]apperr.Code
)

// Enum is implemented by enum-like types checked by the `enum` tag.
type Enum interface{ IsValid() bool }

func newValidator() *validator.Validate {
	v := validator.New(validator.WithRequiredStructEnabled())
	v.RegisterTagNameFunc(func(f reflect.StructField) string {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			return ""
		}
		if name == "" {
			return f.Name
		}
		return name
	})
	_ = v.RegisterValidation("enum", func(fl validator.FieldLevel) bool {
		if e, ok := fl.Field().Interface().(Enum); ok {
			return e.IsValid()
		}
		return false
	})
	return v
}

// JSON decodes the body into dst then validates it.
func JSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("empty body")
		}
		return apperr.Wrap(err, apperr.InvalidParameters)
	}
	return Struct(dst)
}

// Struct validates dst and converts failures into *apperr.ValidationError.
func Struct(dst any) error {
	err := validate.Struct(dst)
	if err == nil {
		return nil
	}
	var ves validator.ValidationErrors
	if !errors.As(err, &ves) {
		return apperr.Wrap(err, apperr.InvalidParameters)
	}
	root := reflect.TypeOf(dst)
	out := &apperr.ValidationError{Violations: make([]apperr.Violation, 0, len(ves))}
	for _, fe := range ves {
		out.Violations = append(out.Violations, apperr.Violation{
			Field:         trimRoot(fe.Namespace()),
			RejectedValue: fe.Value(),
			Code:          codeFor(root, fe),
		})
	}
	return out
}

func trimRoot(ns string) string {
	if _, rest, ok := strings.Cut(ns, "."); ok {
		return rest
	}
	return ns
}

func codeFor(root reflect.Type, fe validator.FieldError) apperr.Code {
	codes := fieldCodes(root, fe.StructNamespace())
	if c, ok := codes[fe.Tag()]; ok {
		return c
	}
	if c, ok := codes["*"]; ok {
		return c
	}
	return apperr.InvalidParameters
}

// fieldCodes parses the errcode tag of the field addressed by a struct namespace ("Req.A.B[0].C").
func fieldCodes(root reflect.Type, ns string) map[string]apperr.Code {
	key := root.String() + "|" + ns
	if v, ok := tagCache.Load(key); ok {
		return v.(map[string]apperr.Code)
	}
	codes := map[string]apperr.Code{}
	t := root
	parts := strings.Split(ns, ".")
	var field reflect.StructField
	found := false
	for _, p := range parts[1:] {
		if i := strings.IndexByte(p, '['); i >= 0 {
			p = p[:i]
		}
		t = deref(t)
		if t.Kind() != reflect.Struct {
			found = false
			break
		}
		if field, found = t.FieldByName(p); !found {
			break
		}
		t = field.Type
	}
	if found {
		for _, item := range strings.Split(field.Tag.Get("errcode"), ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			tag, val, hasTag := strings.Cut(item, "=")
			if !hasTag {
				tag, val = "*", item
			}
			if n, err := strconv.Atoi(val); err == nil {
				codes[tag] = apperr.Code(n)
			}
		}
	}
	tagCache.Store(key, codes)
	return codes
}

func deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array || t.Kind() == reflect.Map {
		t = t.Elem()
	}
	return t
}

// QueryRequired returns a mandatory query parameter (≈ @RequestParam(required = true)).
func QueryRequired(r *http.Request, name string) (string, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return "", apperr.New(apperr.MissingRequestParam, name)
	}
	return v, nil
}

// QueryInt returns an int query parameter or def when absent.
func QueryInt(r *http.Request, name string, def int) (int, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, apperr.Wrap(err, apperr.InvalidPathVariable, name)
	}
	return n, nil
}

// QueryString returns a query parameter or def when absent.
func QueryString(r *http.Request, name, def string) string {
	if v := r.URL.Query().Get(name); v != "" {
		return v
	}
	return def
}

// PathInt64 parses a chi URL parameter as int64.
func PathInt64(r *http.Request, name string) (int64, error) {
	n, err := strconv.ParseInt(chi.URLParam(r, name), 10, 64)
	if err != nil {
		return 0, apperr.Wrap(err, apperr.InvalidPathVariable, name)
	}
	return n, nil
}
