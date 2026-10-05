// Package http wires the router: global middlewares, error handlers and routes.
package http

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/transport/http/middleware"
	"github.com/ntdat104/go-template/internal/transport/http/response"
)

// RouteRegistrar is implemented by every handler group.
type RouteRegistrar interface {
	Routes(r chi.Router)
}

type RouterConfig struct {
	RequestTimeout time.Duration
	MaxBodyBytes   int64
}

func NewRouter(cfg RouterConfig, rw *response.Writer, groups ...RouteRegistrar) http.Handler {
	r := chi.NewRouter()

	r.Use(
		// No chi RealIP: it trusts spoofable X-Forwarded-For headers. If you run behind a proxy,
		// resolve the client IP from the header your proxy sets (and only from trusted hops).
		middleware.RequestID,
		middleware.AccessLog(rw.Log),
		middleware.Recoverer(rw),
		middleware.Locale,
		middleware.MaxBody(cfg.MaxBodyBytes),
		chimw.Timeout(cfg.RequestTimeout),
		chimw.Compress(5, "application/json", "text/plain", "text/html", "text/css",
			"application/javascript", "image/svg+xml"),
	)

	r.NotFound(func(w http.ResponseWriter, req *http.Request) {
		rw.Error(w, req, apperr.New(apperr.NotFound, req.URL.Path))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, req *http.Request) {
		rw.Error(w, req, apperr.New(apperr.MethodNotAllowed, req.Method))
	})

	r.Handle("/actuator/prometheus", promhttp.Handler())
	for _, g := range groups {
		g.Routes(r)
	}
	return r
}
