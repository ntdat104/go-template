package randomuser

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ntdat104/go-template/internal/apperr"
)

func TestGenerate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"results":[{"name":{"first":"A"}}]}`))
	}))
	defer srv.Close()

	c, _ := New(srv.Client(), srv.URL)
	out, err := c.Generate(context.Background())
	if err != nil || out["results"] == nil {
		t.Fatalf("got %v, %v", out, err)
	}

	bad, _ := New(srv.Client(), srv.URL+"/missing")
	_, err = bad.Generate(context.Background())
	if e, ok := apperr.As(err); !ok || e.Code != apperr.ExternalServiceError {
		t.Fatalf("want ExternalServiceError, got %v", err)
	}
}
