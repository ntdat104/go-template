package middleware

import (
	"context"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/mux"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/i18n"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/httpx"
	"github.com/ntdat104/go-template/pkg/idgen"
	"github.com/ntdat104/go-template/pkg/jwtauth"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

const HeaderRequestID = "X-Request-ID"

func Chain(h http.Handler, mws ...func(http.Handler) http.Handler) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(HeaderRequestID)
		if id == "" || len(id) > 128 {
			id = idgen.New()
		}
		w.Header().Set(HeaderRequestID, id)
		next.ServeHTTP(w, r.WithContext(requestctx.WithRequestID(r.Context(), id)))
	})
}

func Locale(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tag := i18n.Match(r.Header.Get("Accept-Language"))
		next.ServeHTTP(w, r.WithContext(requestctx.WithLanguage(r.Context(), tag)))
	})
}

func Recoverer(rw *response.Writer) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					if err, ok := rec.(error); ok && errors.Is(err, http.ErrAbortHandler) {
						panic(rec)
					}
					rw.Log.WithContext(r.Context()).WithFields(logrus.Fields{
						"panic": rec, "stack": string(debug.Stack()),
					}).Error("panic recovered")
					rw.Error(w, r, apperr.New(apperr.InternalServerError))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func MaxBody(n int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, n)
			}
			next.ServeHTTP(w, r)
		})
	}
}

func Timeout(d time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if d <= 0 {
				next.ServeHTTP(w, r)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func Auth(rw *response.Writer, tokens *jwtauth.Manager) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scheme, raw, ok := strings.Cut(r.Header.Get("Authorization"), " ")
			if !ok || !strings.EqualFold(scheme, "Bearer") || raw == "" {
				rw.Error(w, r, apperr.New(apperr.Unauthorized))
				return
			}
			claims, err := tokens.Parse(strings.TrimSpace(raw))
			if err != nil {
				rw.Error(w, r, apperr.Wrap(err, apperr.Unauthorized))
				return
			}
			next.ServeHTTP(w, r.WithContext(jwtauth.WithClaims(r.Context(), claims)))
		})
	}
}

type routeHolder struct{ pattern string }

type routeKey struct{}

func CaptureRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h, ok := r.Context().Value(routeKey{}).(*routeHolder); ok {
			if route := mux.CurrentRoute(r); route != nil {
				if tpl, err := route.GetPathTemplate(); err == nil {
					h.pattern = tpl
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

var (
	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_server_requests_total", Help: "HTTP requests by route, method and status.",
	}, []string{"method", "route", "status"})
	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_server_request_duration_seconds", Help: "HTTP request latency.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route"})
)

func AccessLog(log *logrus.Entry) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := httpx.WrapResponseWriter(w)
			holder := &routeHolder{}
			r = r.WithContext(context.WithValue(r.Context(), routeKey{}, holder))
			next.ServeHTTP(ww, r)

			route := "unmatched"
			if holder.pattern != "" {
				route = holder.pattern
			}
			status := ww.Status()
			if status == 0 {
				status = http.StatusOK
			}
			elapsed := time.Since(start)
			httpRequests.WithLabelValues(r.Method, route, strconv.Itoa(status)).Inc()
			httpDuration.WithLabelValues(r.Method, route).Observe(elapsed.Seconds())

			level := logrus.InfoLevel
			if status >= 500 {
				level = logrus.ErrorLevel
			}
			log.WithContext(r.Context()).WithFields(logrus.Fields{
				"method": r.Method, "path": r.URL.Path, "query": r.URL.RawQuery, "route": route,
				"status": status, "bytes": ww.BytesWritten(), "duration_ms": elapsed.Milliseconds(),
				"client_ip": r.RemoteAddr, "user_agent": r.UserAgent(),
			}).Log(level, "http request")
		})
	}
}
