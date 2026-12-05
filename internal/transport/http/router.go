package http

import (
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/transport/http/middleware"
	"github.com/ntdat104/go-template/internal/transport/http/response"
)

type RouteRegistrar interface {
	Routes(r chi.Router)
}

type RouterConfig struct {
	RequestTimeout time.Duration
	MaxBodyBytes   int64
	ActivityLog    func(http.Handler) http.Handler
}

func NewRouter(cfg RouterConfig, rw *response.Writer, groups ...RouteRegistrar) http.Handler {
	r := chi.NewRouter()

	r.Use(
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
	routes := chi.Router(r)
	if cfg.ActivityLog != nil {
		routes = r.With(apiOnly(cfg.ActivityLog))
	}
	for _, g := range groups {
		g.Routes(routes)
	}
	return r
}

func apiOnly(mw func(http.Handler) http.Handler) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		logged := mw(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if strings.HasPrefix(req.URL.Path, "/api/") {
				logged.ServeHTTP(w, req)
				return
			}
			next.ServeHTTP(w, req)
		})
	}
}
