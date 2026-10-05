package bind

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/domain"
)

type nested struct {
	Value string `json:"value" validate:"required" errcode:"4000009"`
}

type req struct {
	Name    string                `json:"name"    validate:"required,max=5" errcode:"required=4000012,max=4000013"`
	Channel domain.SessionChannel `json:"channel" validate:"required,enum"  errcode:"4000031"`
	Items   []nested              `json:"items"   validate:"dive"`
}

func TestJSONValidation(t *testing.T) {
	r := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(`{"name":"too-long","channel":"FAX","items":[{}]}`))
	var dst req
	err := JSON(r, &dst)
	var ve *apperr.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("want ValidationError, got %v", err)
	}
	got := map[string]apperr.Code{}
	for _, v := range ve.Violations {
		got[v.Field] = v.Code
	}
	want := map[string]apperr.Code{"name": 4000013, "channel": 4000031, "items[0].value": 4000009}
	for f, c := range want {
		if got[f] != c {
			t.Errorf("field %s: code %d, want %d (all: %v)", f, got[f], c, got)
		}
	}
}

func TestJSONMalformed(t *testing.T) {
	r := httptest.NewRequestWithContext(t.Context(), "POST", "/", strings.NewReader(`{`))
	var dst req
	if e, ok := apperr.As(JSON(r, &dst)); !ok || e.Code != apperr.InvalidParameters {
		t.Fatalf("got %v", e)
	}
}

func TestQuery(t *testing.T) {
	r := httptest.NewRequestWithContext(t.Context(), "GET", "/?page=x", nil)
	if _, err := QueryRequired(r, "status"); err == nil {
		t.Fatal("want missing param error")
	}
	if _, err := QueryInt(r, "page", 0); err == nil {
		t.Fatal("want type mismatch error")
	}
	if n, _ := QueryInt(r, "size", 20); n != 20 {
		t.Fatalf("default not applied: %d", n)
	}
}
