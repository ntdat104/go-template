package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
)

type Check struct {
	Name string
	Fn   func(ctx context.Context) error
}

type Health struct {
	checks    []Check
	readiness []Check
	draining  atomic.Bool
}

func NewHealth(checks, readiness []Check) *Health {
	return &Health{checks: checks, readiness: readiness}
}

func (h *Health) Drain() { h.draining.Store(true) }

func (h *Health) Routes(r *mux.Router) {
	r.HandleFunc("/actuator/health", h.serve(func() []Check { return h.checks }, false)).Methods(http.MethodGet)
	r.HandleFunc("/actuator/health/liveness", h.serve(func() []Check { return nil }, false)).Methods(http.MethodGet)
	r.HandleFunc("/actuator/health/readiness", h.serve(func() []Check { return h.readiness }, true)).Methods(http.MethodGet)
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
