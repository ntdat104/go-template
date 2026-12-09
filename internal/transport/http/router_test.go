package http_test

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/platform/logger"
	httptransport "github.com/ntdat104/go-template/internal/transport/http"
	"github.com/ntdat104/go-template/internal/transport/http/handler"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/async"
	"github.com/ntdat104/go-template/pkg/jwtauth"
)

type routes func(r *mux.Router)

func (f routes) Routes(r *mux.Router) { f(r) }

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	log := logger.Discard()
	rw := &response.Writer{ServiceCode: "template", Log: log}
	runner := async.NewRunner(log)
	pool := async.NewPool(1, 1, log)
	t.Cleanup(func() { _ = pool.Shutdown(t.Context()) })
	tokens, err := jwtauth.New([]byte(strings.Repeat("k", 32)), "template", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := httptransport.NewRouter(httptransport.RouterConfig{RequestTimeout: time.Second, MaxBodyBytes: 1 << 10}, rw,
		handler.NewTest(rw, runner, pool, log),
		handler.NewLock(rw, nil),
		handler.NewCache(rw, nil),
		handler.NewAuth(rw, tokens, true),
		routes(func(r *mux.Router) {
			r.HandleFunc("/panic", func(http.ResponseWriter, *http.Request) { panic("boom") }).Methods(http.MethodGet)
			r.HandleFunc("/internal", rw.Handle(func(http.ResponseWriter, *http.Request) error {
				return io.ErrUnexpectedEOF
			})).Methods(http.MethodGet)
		}),
	)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, srv *httptest.Server, method, path, lang, body string) (int, response.Body, http.Header) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
	req.Header.Set("Accept-Language", lang)
	req.Header.Set("X-Request-ID", "rid-1")
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b response.Body
	if err := json.NewDecoder(resp.Body).Decode(&b); err != nil {
		t.Fatalf("%s %s: decode: %v", method, path, err)
	}
	return resp.StatusCode, b, resp.Header
}

func TestEnvelope(t *testing.T) {
	srv := newServer(t)
	cases := []struct {
		name, method, path, lang, body string
		status                         int
		code                           apperr.Code
		message                        string
	}{
		{"business error vi", "GET", "/api/v1/test", "vi", "", 400, apperr.EmailRequired, "Email là bắt buộc"},
		{"business error en", "GET", "/api/v1/test", "en", "", 400, apperr.EmailRequired, "Email is required"},
		{"path type mismatch", "GET", "/api/v1/test/abc", "en", "", 400, apperr.InvalidPathVariable, "Invalid 'id' path variable type"},
		{"missing param", "GET", "/api/v1/test/request-param", "en", "", 400, apperr.MissingRequestParam, "Missing request param 'status'"},
		{"not found", "GET", "/nope", "en", "", 404, apperr.NotFound, "Resource '/nope' not found"},
		{"method not allowed", "DELETE", "/api/v1/thread", "en", "", 405, apperr.MethodNotAllowed, "Request method 'DELETE' is not supported"},
		{"panic", "GET", "/panic", "en", "", 500, apperr.InternalServerError, "Internal server error"},
		{"hidden internal error", "GET", "/internal", "en", "", 500, apperr.InternalServerError, "Internal server error"},
		{"ok", "GET", "/api/v1/test/7", "en", "", 200, apperr.Success, "Success"},
		{"body too large", "POST", "/api/v2/test", "en", `{"name":"` + strings.Repeat("x", 2048) + `"}`, 400, apperr.InvalidParameters, "Invalid parameter"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, body, hdr := do(t, srv, c.method, c.path, c.lang, c.body)
			if status != c.status || body.Meta.Code != c.code || body.Meta.Message != c.message {
				t.Fatalf("got %d %d %q, want %d %d %q", status, body.Meta.Code, body.Meta.Message, c.status, c.code, c.message)
			}
			if body.Meta.RequestID != "rid-1" || hdr.Get("X-Request-ID") != "rid-1" {
				t.Fatalf("request id not propagated: %q", body.Meta.RequestID)
			}
		})
	}
}

func TestValidationViolations(t *testing.T) {
	srv := newServer(t)
	status, body, _ := do(t, srv, "POST", "/api/v2/test", "en", `{"tenantCode":"t","name":"n","channel":"FAX","inputData":{"a":1}}`)
	if status != 400 || len(body.Meta.Errors) != 1 {
		t.Fatalf("got %d %+v", status, body.Meta)
	}
	v := body.Meta.Errors[0]
	if v.Field != "channel" || v.Code != apperr.SessionInvalidChannel || v.Message != "Invalid channel FAX" {
		t.Fatalf("got %+v", v)
	}
}

func TestNestedValidationFields(t *testing.T) {
	srv := newServer(t)
	cases := []struct {
		name, method, path, body string
		want                     map[string]apperr.Code
	}{
		{
			"create product", "POST", "/api/v1/lock/products", `{"code":"","price":-1}`,
			map[string]apperr.Code{"code": 4000044, "name": 4000045, "price": 4000046, "stock": 4000047},
		},
		{
			"update product", "PUT", "/api/v1/lock/products/SKU", `{"name":"n","price":-5}`,
			map[string]apperr.Code{"price": 4000046, "version": 4000049},
		},
		{
			"purchase", "POST", "/api/v1/lock/products/SKU/optimistic/purchase", `{"quantity":0}`,
			map[string]apperr.Code{"quantity": 4000048},
		},
		{
			"order nested item", "POST", "/api/v1/lock/orders", `{"customerId":"CUS-001","item":{"quantity":0}}`,
			map[string]apperr.Code{"item.productCode": 4000044, "item.quantity": 4000048},
		},
		{
			"order missing item", "POST", "/api/v1/lock/orders", `{}`,
			map[string]apperr.Code{"customerId": 4000009, "item": 4000010},
		},
		{
			"profile missing user", "GET", "/api/v1/redis/profiles?language=vi", "",
			map[string]apperr.Code{"user": 4000009},
		},
		{
			"profile update", "PUT", "/api/v1/redis/profiles", `{"user":{}}`,
			map[string]apperr.Code{"user.id": 4000009, "displayName": 4000010},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, body, _ := do(t, srv, c.method, c.path, "en", c.body)
			if status != 400 || body.Meta.Code != apperr.InvalidParameters {
				t.Fatalf("got %d %d", status, body.Meta.Code)
			}
			got := map[string]apperr.Code{}
			for _, v := range body.Meta.Errors {
				got[v.Field] = v.Code
			}
			if len(got) != len(c.want) {
				t.Fatalf("errors = %v, want %v", got, c.want)
			}
			for f, code := range c.want {
				if got[f] != code {
					t.Fatalf("errors = %v, want %v", got, c.want)
				}
			}
		})
	}
}

func TestBurstRejectsUnknownStrategy(t *testing.T) {
	srv := newServer(t)
	status, body, _ := do(t, srv, "POST", "/api/v1/lock/products/SKU/burst?strategy=PESSIMISTIC", "en", "")
	if status != 400 || body.Meta.Code != apperr.InvalidPathVariable {
		t.Fatalf("got %d %d", status, body.Meta.Code)
	}
}

func doAuth(t *testing.T, srv *httptest.Server, method, path, token, body string) (int, response.Body) {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
	req.Header.Set("Accept-Language", "en")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b response.Body
	if err := json.NewDecoder(resp.Body).Decode(&b); err != nil {
		t.Fatalf("%s %s: decode: %v", method, path, err)
	}
	return resp.StatusCode, b
}

func TestJWTAuth(t *testing.T) {
	srv := newServer(t)
	if status, body := doAuth(t, srv, "GET", "/api/v1/auth/me", "", ""); status != 401 || body.Meta.Code != apperr.Unauthorized {
		t.Fatalf("no token: got %d %d", status, body.Meta.Code)
	}
	if status, _ := doAuth(t, srv, "GET", "/api/v1/auth/me", "not-a-jwt", ""); status != 401 {
		t.Fatalf("bad token: got %d", status)
	}
	status, body := doAuth(t, srv, "POST", "/api/v1/auth/token", "", `{"username":"dat","roles":["admin"]}`)
	if status != 200 {
		t.Fatalf("issue: got %d %+v", status, body.Meta)
	}
	token, _ := body.Data.(map[string]any)["accessToken"].(string)
	status, body = doAuth(t, srv, "GET", "/api/v1/auth/me", token, "")
	if status != 200 || body.Data.(map[string]any)["subject"] != "dat" {
		t.Fatalf("me: got %d %+v", status, body)
	}
}

func TestGzip(t *testing.T) {
	srv := newServer(t)
	req, _ := http.NewRequestWithContext(t.Context(), "GET", srv.URL+"/api/v1/test/7", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := srv.Client().Transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q", resp.Header.Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var b response.Body
	if err := json.NewDecoder(zr).Decode(&b); err != nil || b.Meta.Code != apperr.Success {
		t.Fatalf("decode: %v %+v", err, b.Meta)
	}
}
