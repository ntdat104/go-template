package activitylog

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"

	"github.com/ntdat104/go-template/pkg/requestctx"
	"github.com/ntdat104/go-template/pkg/timeutil"
)

const (
	TypeRequest  = "request"
	TypeResponse = "response"
	TypeMethod   = "method"

	StatusSuccess = "SUCCESS"
	StatusError   = "ERROR"

	javaDateLayout = "Mon Jan 02 15:04:05 MST 2006"
	maxLoggedBody  = 64 << 10
)

type MessageFunc func(ctx context.Context, success bool) string

type Logger struct {
	log            *slog.Logger
	serviceName    string
	serviceVersion string
	message        MessageFunc
}

func New(log *slog.Logger, serviceName, serviceVersion string, message MessageFunc) *Logger {
	if message == nil {
		message = func(_ context.Context, success bool) string {
			if success {
				return "Success"
			}
			return "Internal server error"
		}
	}
	return &Logger{log: log, serviceName: serviceName, serviceVersion: serviceVersion, message: message}
}

type entry map[string]any

func (l *Logger) base(ctx context.Context, codeFile, messageType string) entry {
	return entry{
		"request_id":      requestctx.RequestID(ctx),
		"service_name":    l.serviceName,
		"service_version": l.serviceVersion,
		"code_file":       codeFile,
		"message_type":    messageType,
	}
}

func (l *Logger) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		start := time.Now()
		body := captureRequestBody(r)

		req := l.base(ctx, routeOf(r), TypeRequest)
		req["method"] = r.Method
		req["path"] = r.URL.Path
		req["query_string"] = nullable(r.URL.RawQuery)
		req["request_params"] = r.URL.Query()
		req["client_ip"] = clientIP(r)
		req["user_agent"] = r.UserAgent()
		req["start_time"] = start.UnixMilli()
		req["datetime"] = start.In(timeutil.Zone()).Format(javaDateLayout)
		req["request_body"] = requestBody(r, body)
		req["headers"] = headers(r)
		l.log.InfoContext(ctx, "API LOG REQUEST: "+toJSON(req))

		ww := chimw.NewWrapResponseWriter(w, r.ProtoMajor)
		captured := &limitedBuffer{limit: maxLoggedBody}
		ww.Tee(captured)

		completed := false
		defer func() {
			if completed {
				return
			}
			rec := recover()
			if rec == nil {
				return
			}
			l.logResponse(ctx, r, start, http.StatusInternalServerError, nil, fmt.Sprint(rec))
			panic(rec)
		}()
		next.ServeHTTP(ww, r)
		completed = true

		status := ww.Status()
		if status == 0 {
			status = http.StatusOK
		}
		respBody := captured.json()
		errMsg := ""
		if status >= http.StatusBadRequest {
			errMsg = metaMessage(captured.Bytes())
		}
		l.logResponse(ctx, r, start, status, respBody, errMsg)
	})
}

func (l *Logger) logResponse(ctx context.Context, r *http.Request, start time.Time, status int, respBody any, errMsg string) {
	end := time.Now()
	resp := l.base(ctx, routeOf(r), TypeResponse)
	resp["method"] = r.Method
	resp["path"] = r.URL.Path
	resp["status"] = status
	resp["start_time"] = start.UnixMilli()
	resp["end_time"] = end.UnixMilli()
	resp["execution_time"] = end.Sub(start).Milliseconds()
	resp["timestamp"] = time.Now().UnixMilli()
	if status >= http.StatusBadRequest {
		resp["errors"] = errMsg
		resp["message"] = l.message(ctx, false)
		l.log.ErrorContext(ctx, "API LOG RESPONSE ERROR: "+toJSON(resp))
		return
	}
	resp["response_body"] = respBody
	resp["message"] = l.message(ctx, true)
	l.log.InfoContext(ctx, "API LOG RESPONSE SUCCESS: "+toJSON(resp))
}

func Call[T any](ctx context.Context, l *Logger, method string, args any, fn func(ctx context.Context) (T, error)) (T, error) {
	return call(ctx, l, callerFile(2), method, args, fn)
}

func Run(ctx context.Context, l *Logger, method string, args any, fn func(ctx context.Context) error) error {
	_, err := call(ctx, l, callerFile(2), method, args, func(ctx context.Context) (any, error) { return nil, fn(ctx) })
	return err
}

func call[T any](ctx context.Context, l *Logger, codeFile, method string, args any, fn func(ctx context.Context) (T, error)) (T, error) {
	if l == nil {
		return fn(ctx)
	}
	start := time.Now()
	e := l.base(ctx, codeFile, TypeMethod)
	e["method"] = method
	e["start_time"] = start.UnixMilli()
	e["datetime"] = start.In(timeutil.Zone()).Format(javaDateLayout)
	e["request_body"] = toJSON(args)

	completed := false
	defer func() {
		if completed {
			return
		}
		rec := recover()
		if rec == nil {
			return
		}
		l.finishMethod(ctx, e, start, nil, fmt.Errorf("panic: %v", rec))
		panic(rec)
	}()
	out, err := fn(ctx)
	completed = true
	l.finishMethod(ctx, e, start, out, err)
	return out, err
}

func (l *Logger) finishMethod(ctx context.Context, e entry, start time.Time, out any, err error) {
	end := time.Now()
	e["end_time"] = end.UnixMilli()
	e["execution_time"] = end.Sub(start).Milliseconds()
	e["timestamp"] = time.Now().UnixMilli()
	if err != nil {
		e["errors"] = err.Error()
		e["status"] = StatusError
		e["message"] = l.message(ctx, false)
		l.log.ErrorContext(ctx, "METHOD LOG ERROR: "+toJSON(e))
		return
	}
	e["response_body"] = out
	e["status"] = StatusSuccess
	e["message"] = l.message(ctx, true)
	l.log.InfoContext(ctx, "METHOD LOG SUCCESS: "+toJSON(e))
}

func toJSON(v any) (out string) {
	defer func() {
		if rec := recover(); rec != nil {
			out = fmt.Sprint(v)
		}
	}()
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(raw)
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func routeOf(r *http.Request) string {
	if rc := chi.RouteContext(r.Context()); rc != nil {
		if p := rc.RoutePattern(); p != "" {
			return r.Method + " " + p
		}
	}
	return r.Method + " " + r.URL.Path
}

func callerFile(skip int) string {
	pc, _, _, ok := runtime.Caller(skip)
	if !ok {
		return "unknown"
	}
	fn := runtime.FuncForPC(pc)
	if fn == nil {
		return "unknown"
	}
	name := fn.Name()
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}
	if i := strings.LastIndex(name, "."); i > 0 {
		name = name[:i]
	}
	return name
}

func clientIP(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

func headers(r *http.Request) map[string]string {
	out := make(map[string]string, len(r.Header))
	for name, values := range r.Header {
		if len(values) > 0 {
			out[strings.ToLower(name)] = values[0]
		}
	}
	return out
}

func captureRequestBody(r *http.Request) []byte {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxLoggedBody+1))
	rest := r.Body
	var tail io.Reader = rest
	if err != nil {
		tail = errReader{err: err}
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(raw), tail), rest}
	if len(raw) > maxLoggedBody {
		return raw[:maxLoggedBody]
	}
	return raw
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func requestBody(r *http.Request, body []byte) string {
	if len(bytes.TrimSpace(body)) > 0 {
		var compact bytes.Buffer
		if json.Compact(&compact, body) == nil {
			return compact.String()
		}
		return toJSON(string(body))
	}
	params := map[string]string{}
	if rc := chi.RouteContext(r.Context()); rc != nil {
		for i, k := range rc.URLParams.Keys {
			if k != "*" && i < len(rc.URLParams.Values) {
				params[k] = rc.URLParams.Values[i]
			}
		}
	}
	if len(params) == 1 {
		for _, v := range params {
			return toJSON(v)
		}
	}
	return toJSON(params)
}

func metaMessage(body []byte) string {
	var env struct {
		Meta struct {
			Message string `json:"message"`
		} `json:"meta"`
	}
	if json.Unmarshal(body, &env) == nil {
		return env.Meta.Message
	}
	return ""
}

type limitedBuffer struct {
	bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if room := b.limit - b.Len(); room > 0 {
		if len(p) > room {
			b.truncated = true
			b.Buffer.Write(p[:room])
		} else {
			b.Buffer.Write(p)
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *limitedBuffer) json() any {
	raw := bytes.TrimSpace(b.Bytes())
	if len(raw) == 0 {
		return nil
	}
	if !b.truncated && json.Valid(raw) {
		return json.RawMessage(raw)
	}
	return string(raw)
}
