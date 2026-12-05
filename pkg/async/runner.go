package async

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

type Runner struct {
	wg     sync.WaitGroup
	log    *slog.Logger
	closed chan struct{}
	once   sync.Once
}

func NewRunner(log *slog.Logger) *Runner {
	return &Runner{log: log, closed: make(chan struct{})}
}

func (r *Runner) Go(ctx context.Context, name string, fn func(ctx context.Context)) {
	select {
	case <-r.closed:
		r.log.WarnContext(ctx, "async runner is shutting down, task dropped", "task", name)
		return
	default:
	}
	r.wg.Add(1)
	detached := context.WithoutCancel(ctx)
	go func() {
		defer r.wg.Done()
		defer recoverAndLog(detached, r.log, name)
		fn(detached)
	}()
}

func (r *Runner) Wait(ctx context.Context) error {
	r.once.Do(func() { close(r.closed) })
	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("async runner: %w", ctx.Err())
	}
}

func recoverAndLog(ctx context.Context, log *slog.Logger, name string) {
	if rec := recover(); rec != nil {
		log.ErrorContext(ctx, "async task panicked", "task", name, "panic", rec, "stack", string(debug.Stack()))
	}
}

func Every(ctx context.Context, interval time.Duration, fn func(ctx context.Context)) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
		}
	}
}
