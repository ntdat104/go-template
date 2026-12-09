package bind

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/go-playground/validator/v10"
	"github.com/gorilla/mux"
	"github.com/pkg/errors"

	"github.com/ntdat104/go-template/internal/apperr"
)

var (
	validate           = newValidator()
	tagCache           sync.Map
	nonNegativeDecimal = regexp.MustCompile(`^\d{1,17}(\.\d+)?$`)
)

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
	_ = v.RegisterValidation("decimal_gte0", func(fl validator.FieldLevel) bool {
		return nonNegativeDecimal.MatchString(fl.Field().String())
	})
	return v
}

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

func QueryRequired(r *http.Request, name string) (string, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return "", apperr.New(apperr.MissingRequestParam, name)
	}
	return v, nil
}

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

func QueryString(r *http.Request, name, def string) string {
	if v := r.URL.Query().Get(name); v != "" {
		return v
	}
	return def
}

func PathInt64(r *http.Request, name string) (int64, error) {
	n, err := strconv.ParseInt(mux.Vars(r)[name], 10, 64)
	if err != nil {
		return 0, apperr.Wrap(err, apperr.InvalidPathVariable, name)
	}
	return n, nil
}
