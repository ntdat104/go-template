// Package handler holds the HTTP handlers. Handlers only parse input, call a service and
// render the result; they contain no business logic.
package handler

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"

	"github.com/go-chi/chi/v5"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/async"
)

// Test groups the sample endpoints of the template (request parsing, errors, async).
type Test struct {
	rw     *response.Writer
	runner *async.Runner
	pool   *async.Pool
	log    *slog.Logger
}

func NewTest(rw *response.Writer, runner *async.Runner, pool *async.Pool, log *slog.Logger) *Test {
	return &Test{rw: rw, runner: runner, pool: pool, log: log}
}

func (h *Test) Routes(r chi.Router) {
	r.Get("/api/v1/test/request-param", h.rw.Handle(h.requestParam))
	r.Get("/api/v1/test/{id}", h.rw.Handle(h.pathVariable))
	r.Get("/api/v1/test", h.rw.Handle(h.businessError))
	r.Post("/api/v2/test", h.rw.Handle(h.validateBody))

	r.Get("/api/v1/thread", h.rw.Handle(h.thread))
	r.Get("/api/v1/thread/virtual", h.rw.Handle(h.asyncGoroutine))
	r.Get("/api/v1/thread/platform", h.rw.Handle(h.asyncPool))
}

func (h *Test) requestParam(w http.ResponseWriter, r *http.Request) error {
	status, err := bind.QueryRequired(r, "status")
	if err != nil {
		return err
	}
	page, err := bind.QueryInt(r, "page", 0)
	if err != nil {
		return err
	}
	size, err := bind.QueryInt(r, "size", 20)
	if err != nil {
		return err
	}
	h.rw.OK(w, r, map[string]any{"status": status, "page": page, "size": size})
	return nil
}

func (h *Test) pathVariable(w http.ResponseWriter, r *http.Request) error {
	id, err := bind.PathInt64(r, "id")
	if err != nil {
		return err
	}
	h.rw.OK(w, r, fmt.Sprintf("Lấy thông tin người dùng có ID: %d", id))
	return nil
}

func (h *Test) businessError(_ http.ResponseWriter, r *http.Request) error {
	h.log.InfoContext(r.Context(), "Hello tôi là nguyễn Tiến Đạt")
	return apperr.New(apperr.EmailRequired)
}

// TestRequest shows how validation tags map to business error codes.
type TestRequest struct {
	TenantCode string                `json:"tenantCode" validate:"required"       errcode:"4000011"`
	Name       string                `json:"name"       validate:"required,max=255" errcode:"required=4000012,max=4000013"`
	Channel    domain.SessionChannel `json:"channel"    validate:"required,enum"  errcode:"required=4000029,enum=4000031"`
	InputData  map[string]any        `json:"inputData"  validate:"required,min=1" errcode:"4000031"`
}

func (h *Test) validateBody(w http.ResponseWriter, r *http.Request) error {
	var req TestRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	h.rw.OK(w, r, req)
	return nil
}

func (h *Test) thread(w http.ResponseWriter, r *http.Request) error {
	h.rw.OK(w, r, fmt.Sprintf("Goroutines: %d | GOMAXPROCS: %d | NumCPU: %d",
		runtime.NumGoroutine(), runtime.GOMAXPROCS(0), runtime.NumCPU()))
	return nil
}

// asyncGoroutine ≈ @Async on the virtual-thread executor: one cheap goroutine per task.
func (h *Test) asyncGoroutine(w http.ResponseWriter, r *http.Request) error {
	h.runner.Go(r.Context(), "demo.io-task", func(ctx context.Context) {
		h.log.InfoContext(ctx, "running io-bound task on a goroutine")
	})
	h.rw.OK(w, r, nil)
	return nil
}

// asyncPool ≈ @Async("platformThreadExecutor"): bounded workers for CPU-bound work.
func (h *Test) asyncPool(w http.ResponseWriter, r *http.Request) error {
	err := h.pool.Submit(r.Context(), "demo.cpu-task", func(ctx context.Context) {
		h.log.InfoContext(ctx, "running cpu-bound task on the worker pool")
	})
	if err != nil {
		return apperr.Wrap(err, apperr.TooManyRequests)
	}
	h.rw.OK(w, r, nil)
	return nil
}
