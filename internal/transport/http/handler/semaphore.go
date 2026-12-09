package handler

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/mux"

	"github.com/ntdat104/go-template/internal/service"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/response"
	"github.com/ntdat104/go-template/pkg/semaphore"
)

type Semaphore struct {
	rw  *response.Writer
	svc *service.SemaphoreService
}

func NewSemaphore(rw *response.Writer, svc *service.SemaphoreService) *Semaphore {
	return &Semaphore{rw: rw, svc: svc}
}

func (h *Semaphore) Routes(r *mux.Router) {
	s := r.PathPrefix("/api/v1/semaphore").Subrouter()
	s.HandleFunc("/local/burst", h.rw.Handle(h.localBurst)).Methods(http.MethodGet)
	s.HandleFunc("/local/fallback/{orderId}", h.rw.Handle(h.single(h.svc.ProcessOrderWithFallback))).Methods(http.MethodGet)
	s.HandleFunc("/local/notify/{userId}", h.rw.Handle(h.notify)).Methods(http.MethodGet)
	s.HandleFunc("/local/{orderId}", h.rw.Handle(h.single(h.svc.ProcessOrder))).Methods(http.MethodGet)
	s.HandleFunc("/distributed/burst", h.rw.Handle(h.distributedBurst)).Methods(http.MethodGet)
	s.HandleFunc("/distributed/blocking/burst", h.rw.Handle(h.distributedBlockingBurst)).Methods(http.MethodGet)
	s.HandleFunc("/distributed/blocking/{orderId}", h.rw.Handle(h.single(h.svc.PlaceOrderBlocking))).Methods(http.MethodGet)
	s.HandleFunc("/distributed/{orderId}", h.rw.Handle(h.single(h.svc.PlaceOrder))).Methods(http.MethodGet)
}

func describe(result string, start time.Time) map[string]any {
	return map[string]any{"result": result, "elapsedMillis": time.Since(start).Milliseconds()}
}

func (h *Semaphore) single(fn func(context.Context, string) (string, error)) response.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		start := time.Now()
		res, err := fn(r.Context(), mux.Vars(r)["orderId"])
		if err != nil {
			return err
		}
		h.rw.OK(w, r, describe(res, start))
		return nil
	}
}

func (h *Semaphore) notify(w http.ResponseWriter, r *http.Request) error {
	start := time.Now()
	id := mux.Vars(r)["userId"]
	if err := h.svc.SendNotification(r.Context(), id); err != nil {
		return err
	}
	h.rw.OK(w, r, describe("Đã gửi thông báo cho: "+id, start))
	return nil
}

type burstParams struct {
	concurrency int
	hold        time.Duration
	timeout     time.Duration
}

func parseBurst(r *http.Request, defConcurrency, defHold, defTimeout int) (burstParams, error) {
	c, err := bind.QueryInt(r, "concurrency", defConcurrency)
	if err != nil {
		return burstParams{}, err
	}
	hold, err := bind.QueryInt(r, "holdMillis", defHold)
	if err != nil {
		return burstParams{}, err
	}
	to, err := bind.QueryInt(r, "timeoutMillis", defTimeout)
	if err != nil {
		return burstParams{}, err
	}
	return burstParams{
		concurrency: min(max(c, 1), 1000), hold: time.Duration(hold) * time.Millisecond,
		timeout: time.Duration(to) * time.Millisecond,
	}, nil
}

func runBurst(ctx context.Context, p burstParams, task func(ctx context.Context, i int) (string, error)) map[string]any {
	start := time.Now()
	tasks := make([]map[string]any, p.concurrency)
	var wg sync.WaitGroup
	for i := range p.concurrency {
		wg.Go(func() {
			t0 := time.Now()
			res, err := task(ctx, i+1)
			if err != nil {
				res = "ERROR - " + err.Error()
			}
			tasks[i] = map[string]any{"task": i + 1, "result": res, "elapsedMillis": time.Since(t0).Milliseconds()}
		})
	}
	wg.Wait()
	acquired := 0
	for _, t := range tasks {
		if strings.HasPrefix(t["result"].(string), "ACQUIRED") {
			acquired++
		}
	}
	return map[string]any{
		"concurrency": p.concurrency, "acquired": acquired, "fallback": p.concurrency - acquired,
		"totalMillis": time.Since(start).Milliseconds(), "tasks": tasks,
	}
}

func holdThen(p burstParams) func(ctx context.Context, i int) func(context.Context) (string, error) {
	return func(_ context.Context, i int) func(context.Context) (string, error) {
		return func(ctx context.Context) (string, error) {
			select {
			case <-time.After(p.hold):
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return fmt.Sprintf("ACQUIRED - task %d", i), nil
		}
	}
}

func withFallback(s semaphore.Semaphore, p burstParams) func(ctx context.Context, i int) (string, error) {
	work := holdThen(p)
	return func(ctx context.Context, i int) (string, error) {
		return semaphore.DoWithTimeout(ctx, s, p.timeout, work(ctx, i),
			func(context.Context) (string, error) {
				return fmt.Sprintf("FALLBACK - task %d không lấy được permit trong %dms", i, p.timeout.Milliseconds()), nil
			})
	}
}

func (h *Semaphore) localBurst(w http.ResponseWriter, r *http.Request) error {
	p, err := parseBurst(r, 6, 1000, 500)
	if err != nil {
		return err
	}
	h.rw.OK(w, r, runBurst(r.Context(), p, withFallback(h.svc.Local(), p)))
	return nil
}

func (h *Semaphore) distributedBurst(w http.ResponseWriter, r *http.Request) error {
	p, err := parseBurst(r, 6, 1000, 500)
	if err != nil {
		return err
	}
	permits, err := bind.QueryInt(r, "permits", 3)
	if err != nil {
		return err
	}
	s := h.svc.Distributed(bind.QueryString(r, "key", "semaphore:test-burst"), permits)
	h.rw.OK(w, r, runBurst(r.Context(), p, withFallback(s, p)))
	return nil
}

func (h *Semaphore) distributedBlockingBurst(w http.ResponseWriter, r *http.Request) error {
	p, err := parseBurst(r, 6, 500, 0)
	if err != nil {
		return err
	}
	permits, err := bind.QueryInt(r, "permits", 2)
	if err != nil {
		return err
	}
	s := h.svc.Distributed(bind.QueryString(r, "key", "semaphore:test-blocking-burst"), permits)
	work := holdThen(p)
	h.rw.OK(w, r, runBurst(r.Context(), p, func(ctx context.Context, i int) (string, error) {
		return semaphore.Do(ctx, s, work(ctx, i))
	}))
	return nil
}
