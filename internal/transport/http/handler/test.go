package handler

import (
	"context"
	"fmt"
	"net/http"
	"runtime"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/async"
)

type Test struct {
	rw     *response.Writer
	runner *async.Runner
	pool   *async.Pool
	log    *logrus.Entry
}

func NewTest(rw *response.Writer, runner *async.Runner, pool *async.Pool, log *logrus.Entry) *Test {
	return &Test{rw: rw, runner: runner, pool: pool, log: log}
}

func (h *Test) Routes(r *mux.Router) {
	r.HandleFunc("/api/v1/test/request-param", h.rw.Handle(h.requestParam)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/test/{id}", h.rw.Handle(h.pathVariable)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/test", h.rw.Handle(h.businessError)).Methods(http.MethodGet)
	r.HandleFunc("/api/v2/test", h.rw.Handle(h.validateBody)).Methods(http.MethodPost)

	r.HandleFunc("/api/v1/thread", h.rw.Handle(h.thread)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/thread/virtual", h.rw.Handle(h.asyncGoroutine)).Methods(http.MethodGet)
	r.HandleFunc("/api/v1/thread/platform", h.rw.Handle(h.asyncPool)).Methods(http.MethodGet)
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
	h.log.WithContext(r.Context()).Info("Hello tôi là nguyễn Tiến Đạt")
	return apperr.New(apperr.EmailRequired)
}

type TestRequest struct {
	TenantCode string                `json:"tenantCode" validate:"required"       errcode:"4000011"`
	Name       string                `json:"name"       validate:"required,max=255" errcode:"required=4000012,max=4000013"`
	Channel    domain.SessionChannel `json:"channel"    validate:"required,enum"  errcode:"required=4000029,enum=4000031"`
	InputData  map[string]any        `json:"inputData"  validate:"required,min=1" errcode:"4000051"`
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
	h.rw.OK(w, r, fmt.Sprintf("Thread info: goroutine | Goroutines: %d | GOMAXPROCS: %d | NumCPU: %d",
		runtime.NumGoroutine(), runtime.GOMAXPROCS(0), runtime.NumCPU()))
	return nil
}

func (h *Test) asyncGoroutine(w http.ResponseWriter, r *http.Request) error {
	h.runner.Go(r.Context(), "demo.io-task", func(ctx context.Context) {
		h.log.WithContext(ctx).Info("running io-bound task on a goroutine")
	})
	h.rw.OK(w, r, nil)
	return nil
}

func (h *Test) asyncPool(w http.ResponseWriter, r *http.Request) error {
	err := h.pool.Submit(r.Context(), "demo.cpu-task", func(ctx context.Context) {
		h.log.WithContext(ctx).Info("running cpu-bound task on the worker pool")
	})
	if err != nil {
		return apperr.Wrap(err, apperr.TooManyRequests)
	}
	h.rw.OK(w, r, nil)
	return nil
}
