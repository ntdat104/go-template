package semaphore

import (
	"context"
	"time"

	"github.com/pkg/errors"
)

var ErrNotAcquired = errors.New("semaphore: permit not acquired")

type Semaphore interface {
	Acquire(ctx context.Context) (release func(), err error)
}

func Do[T any](ctx context.Context, s Semaphore, fn func(ctx context.Context) (T, error)) (T, error) {
	release, err := s.Acquire(ctx)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return fn(ctx)
}

func DoWithTimeout[T any](
	ctx context.Context, s Semaphore, timeout time.Duration,
	fn func(ctx context.Context) (T, error),
	fallback func(ctx context.Context) (T, error),
) (T, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	release, err := s.Acquire(waitCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			var zero T
			return zero, ctx.Err()
		}
		return fallback(ctx)
	}
	defer release()
	return fn(ctx)
}
