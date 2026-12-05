package retry

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

type Policy struct {
	MaxRetries int
	Delay      time.Duration
	Jitter     time.Duration
	Multiplier float64
	MaxDelay   time.Duration
}

func (p Policy) Backoff(retry int) time.Duration {
	if retry < 1 {
		retry = 1
	}
	multiplier := p.Multiplier
	if multiplier < 1 {
		multiplier = 1
	}
	d := time.Duration(float64(p.Delay) * math.Pow(multiplier, float64(retry-1)))
	if p.MaxDelay > 0 && d > p.MaxDelay {
		d = p.MaxDelay
	}
	if p.Jitter > 0 {
		d += time.Duration(rand.Int64N(int64(2*p.Jitter)+1)) - p.Jitter //nolint:gosec
	}
	if d < 0 {
		d = 0
	}
	if p.MaxDelay > 0 && d > p.MaxDelay {
		d = p.MaxDelay
	}
	return d
}

type OnRetry func(retry int, wait time.Duration, err error)

func Do(ctx context.Context, p Policy, retryable func(error) bool, onRetry OnRetry, fn func(ctx context.Context) error) error {
	for retry := 1; ; retry++ {
		err := fn(ctx)
		if err == nil || !retryable(err) || retry > p.MaxRetries {
			return err
		}
		wait := p.Backoff(retry)
		if onRetry != nil {
			onRetry(retry, wait, err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
}

func DoValue[T any](ctx context.Context, p Policy, retryable func(error) bool, onRetry OnRetry, fn func(ctx context.Context) (T, error)) (T, error) {
	var out T
	err := Do(ctx, p, retryable, onRetry, func(ctx context.Context) error {
		v, err := fn(ctx)
		if err == nil {
			out = v
		}
		return err
	})
	return out, err
}
