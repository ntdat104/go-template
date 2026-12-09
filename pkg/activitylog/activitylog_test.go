package activitylog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) records(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatal(err)
		}
		out = append(out, rec)
	}
	return out
}

func payload(t *testing.T, msg, prefix string) map[string]any {
	t.Helper()
	if !strings.HasPrefix(msg, prefix) {
		t.Fatalf("message %q does not start with %q", msg, prefix)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(strings.TrimPrefix(msg, prefix)), &m); err != nil {
		t.Fatalf("payload is not JSON: %v", err)
	}
	return m
}

func newLogger(buf io.Writer) *Logger {
	l := logrus.New()
	l.SetOutput(buf)
	l.SetFormatter(&logrus.JSONFormatter{})
	return New(logrus.NewEntry(l), "template", "1.0.0", nil)
}

func TestMiddlewareLogsRequestAndResponse(t *testing.T) {
	buf := &syncBuffer{}
	l := newLogger(buf)
	r := mux.NewRouter()
	r.Use(l.Middleware)
	r.HandleFunc("/items/{id}", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"meta":{"code":2000000},"data":` + string(body) + `}`))
	}).Methods(http.MethodPost)
	r.HandleFunc("/fail", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"meta":{"code":4090003,"message":"conflict"}}`))
	}).Methods(http.MethodGet)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/items/7?x=1", strings.NewReader(`{"a": 1}`)))
	if !strings.Contains(rec.Body.String(), `"data":{"a": 1}`) {
		t.Fatalf("handler did not receive the body: %s", rec.Body.String())
	}
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/fail", nil))

	recs := buf.records(t)
	if len(recs) != 4 {
		t.Fatalf("got %d records", len(recs))
	}
	req := payload(t, recs[0]["msg"].(string), "API LOG REQUEST: ")
	for _, k := range []string{"request_id", "service_name", "service_version", "code_file", "message_type", "method", "path", "query_string", "request_params", "client_ip", "user_agent", "start_time", "datetime", "request_body", "headers"} {
		if _, ok := req[k]; !ok {
			t.Errorf("request log missing %s", k)
		}
	}
	if req["request_body"] != `{"a":1}` || req["code_file"] != "POST /items/{id}" {
		t.Errorf("request log = %v", req)
	}
	resp := payload(t, recs[1]["msg"].(string), "API LOG RESPONSE SUCCESS: ")
	if resp["status"] != float64(200) || resp["response_body"] == nil {
		t.Errorf("response log = %v", resp)
	}
	failed := payload(t, recs[3]["msg"].(string), "API LOG RESPONSE ERROR: ")
	if failed["status"] != float64(409) || failed["errors"] != "conflict" {
		t.Errorf("error log = %v", failed)
	}
	if payload(t, recs[2]["msg"].(string), "API LOG REQUEST: ")["request_body"] != "{}" {
		t.Errorf("empty request body should be {}")
	}
}

type svc struct{ l *Logger }

func (s *svc) Get(ctx context.Context, id string) (map[string]string, error) {
	return Call(ctx, s.l, "svc.Get", id, func(context.Context) (map[string]string, error) {
		return map[string]string{"id": id}, nil
	})
}

func (s *svc) Fail(ctx context.Context) error {
	return Run(ctx, s.l, "svc.Fail", nil, func(context.Context) error { return errors.New("boom") })
}

func TestMethodLog(t *testing.T) {
	buf := &syncBuffer{}
	s := &svc{l: newLogger(buf)}
	if v, err := s.Get(context.Background(), "u1"); err != nil || v["id"] != "u1" {
		t.Fatal(v, err)
	}
	if err := s.Fail(context.Background()); err == nil {
		t.Fatal("error swallowed")
	}
	recs := buf.records(t)
	ok := payload(t, recs[0]["msg"].(string), "METHOD LOG SUCCESS: ")
	if ok["status"] != "SUCCESS" || ok["request_body"] != `"u1"` || ok["code_file"] != "activitylog.(*svc)" {
		t.Errorf("success log = %v", ok)
	}
	bad := payload(t, recs[1]["msg"].(string), "METHOD LOG ERROR: ")
	if bad["status"] != "ERROR" || bad["errors"] != "boom" || bad["code_file"] != "activitylog.(*svc)" {
		t.Errorf("error log = %v", bad)
	}
}
