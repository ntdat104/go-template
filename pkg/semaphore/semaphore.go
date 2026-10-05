// Package semaphore limits concurrency, either inside one process (Local) or across
// all instances through Redis (Distributed).
//
// Both implement Semaphore, so business code can switch between them freely.
package semaphore

import (
	"context"
	"errors"
	"time"
)

// ErrNotAcquired is returned when a permit could not be obtained before the deadline.
var ErrNotAcquired = errors.New("semaphore: permit not acquired")

// Semaphore is the common contract of Local and Distributed.
type Semaphore interface {
	// Acquire blocks until a permit is obtained or ctx is done.
	// The returned release func must be called exactly once (safe to call more).
	Acquire(ctx context.Context) (release func(), err error)
}

// Do runs fn while holding a permit, waiting as long as ctx allows (≈ SemaphoreTemplate.execute).
func Do[T any](ctx context.Context, s Semaphore, fn func(ctx context.Context) (T, error)) (T, error) {
	release, err := s.Acquire(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return fn(ctx)
}

// DoWithTimeout waits at most timeout for a permit; on failure it calls fallback instead of fn
// (≈ SemaphoreTemplate.executeWithTimeout). The timeout only bounds the wait, not fn.
func DoWithTimeout[T any](
	ctx context.Context, s Semaphore, timeout time.Duration,
	fn func(ctx context.Context) (T, error),
	fallback func(ctx context.Context) (T, error),
) (T, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	release, err := s.Acquire(waitCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil { // parent cancelled: do not fall back, propagate
			var zero T
			return zero, ctx.Err()
		}
		return fallback(ctx)
	}
	defer release()
	return fn(ctx)
}
