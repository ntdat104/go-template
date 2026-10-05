package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
)

// Check is a named dependency probe.
type Check struct {
	Name string
	Fn   func(ctx context.Context) error
}

// Health exposes Spring-Actuator-compatible probes:
//
//	/actuator/health            all checks
//	/actuator/health/liveness   process is alive (no dependency checks)
//	/actuator/health/readiness  ready to receive traffic (readiness checks + not shutting down)
type Health struct {
	checks    []Check
	readiness []Check
	draining  atomic.Bool
}

func NewHealth(checks, readiness []Check) *Health {
	return &Health{checks: checks, readiness: readiness}
}

// Drain makes readiness fail, so load balancers stop sending traffic before shutdown.
func (h *Health) Drain() { h.draining.Store(true) }

func (h *Health) Routes(r chi.Router) {
	r.Get("/actuator/health", h.serve(func() []Check { return h.checks }, false))
	r.Get("/actuator/health/liveness", h.serve(func() []Check { return nil }, false))
	r.Get("/actuator/health/readiness", h.serve(func() []Check { return h.readiness }, true))
}

type component struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func (h *Health) serve(checks func() []Check, readiness bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		status := "UP"
		components := map[string]component{}
		for _, c := range checks() {
			if err := c.Fn(ctx); err != nil {
				status = "DOWN"
				components[c.Name] = component{Status: "DOWN", Error: err.Error()}
			} else {
				components[c.Name] = component{Status: "UP"}
			}
		}
		if readiness && h.draining.Load() {
			status = "OUT_OF_SERVICE"
		}
		code := http.StatusOK
		if status != "UP" {
			code = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		body := map[string]any{"status": status}
		if len(components) > 0 {
			body["components"] = components
		}
		_ = json.NewEncoder(w).Encode(body)
	}
}
