package apperr

import (
	"errors"
	"net/http"
	"testing"
)

func TestHTTPStatus(t *testing.T) {
	cases := map[Code]int{
		Success:              http.StatusOK,
		InvalidParameters:    http.StatusBadRequest,
		Unauthorized:         http.StatusUnauthorized,
		NotFound:             http.StatusNotFound,
		MethodNotAllowed:     http.StatusMethodNotAllowed,
		ResourceLocked:       http.StatusConflict,
		InternalServerError:  http.StatusInternalServerError,
		ExternalServiceError: http.StatusBadGateway,
		HTTPConnectionError:  http.StatusServiceUnavailable,
		Code(9990001):        http.StatusBadRequest,
	}
	for code, want := range cases {
		if got := code.HTTPStatus(); got != want {
			t.Errorf("%d.HTTPStatus() = %d, want %d", code, got, want)
		}
	}
}

func TestAs(t *testing.T) {
	cause := errors.New("boom")
	err := fmtWrap(Wrap(cause, ExternalServiceError))
	e, ok := As(err)
	if !ok || e.Code != ExternalServiceError || !errors.Is(err, cause) {
		t.Fatalf("As() = %v, %v", e, ok)
	}
}

func fmtWrap(err error) error { return errors.Join(errors.New("ctx"), err) }
