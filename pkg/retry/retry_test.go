package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errConflict = errors.New("conflict")

func TestDoRetriesUntilSuccess(t *testing.T) {
	p := Policy{MaxRetries: 5, Delay: time.Millisecond, Multiplier: 2, MaxDelay: 4 * time.Millisecond}
	calls := 0
	err := Do(context.Background(), p, func(err error) bool { return errors.Is(err, errConflict) }, nil, func(context.Context) error {
		calls++
		if calls < 3 {
			return errConflict
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestDoStopsAfterMaxRetries(t *testing.T) {
	p := Policy{MaxRetries: 2, Delay: time.Millisecond}
	calls := 0
	err := Do(context.Background(), p, func(error) bool { return true }, nil, func(context.Context) error {
		calls++
		return errConflict
	})
	if !errors.Is(err, errConflict) || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestDoDoesNotRetryOtherErrors(t *testing.T) {
	other := errors.New("business")
	calls := 0
	_, err := DoValue(context.Background(), Policy{MaxRetries: 5}, func(err error) bool { return errors.Is(err, errConflict) }, nil,
		func(context.Context) (int, error) {
			calls++
			return 0, other
		})
	if !errors.Is(err, other) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestBackoff(t *testing.T) {
	p := Policy{Delay: 20 * time.Millisecond, Jitter: 10 * time.Millisecond, Multiplier: 2, MaxDelay: 200 * time.Millisecond}
	for retry, base := range map[int]time.Duration{1: 20 * time.Millisecond, 2: 40 * time.Millisecond, 3: 80 * time.Millisecond, 5: 200 * time.Millisecond} {
		for range 50 {
			d := p.Backoff(retry)
			if d < base-p.Jitter || d > min(base+p.Jitter, p.MaxDelay) {
				t.Fatalf("retry %d: backoff %v outside [%v, %v]", retry, d, base-p.Jitter, base+p.Jitter)
			}
		}
	}
}
