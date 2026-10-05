// Package async runs background work that must survive the request but not the process.
//
// It replaces Spring's @Async executors:
//   - Runner: unbounded "fire and forget" goroutines (≈ virtual-thread executor), tracked for graceful shutdown.
//   - Pool:   fixed workers + bounded queue (≈ ThreadPoolTaskExecutor) for CPU-bound work.
package async

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

// Runner starts tracked goroutines. Wait blocks until all of them finish.
type Runner struct {
	wg     sync.WaitGroup
	log    *slog.Logger
	closed chan struct{}
	once   sync.Once
}

func NewRunner(log *slog.Logger) *Runner {
	return &Runner{log: log, closed: make(chan struct{})}
}

// Go runs fn in a new goroutine. The context passed to fn keeps the values of ctx
// (request id, language...) but is NOT cancelled when the HTTP request ends.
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

// Wait stops accepting tasks and waits for running ones until ctx is done.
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

// Every runs fn every interval until ctx is cancelled. Useful for relays/sweepers.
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
