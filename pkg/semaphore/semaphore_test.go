package semaphore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func runBurst(t *testing.T, s Semaphore, workers int, hold, timeout time.Duration) (acquired, fallback int32, maxConcurrent int32) {
	t.Helper()
	var inFlight, peak, acq, fb atomic.Int32
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			_, err := DoWithTimeout(context.Background(), s, timeout,
				func(context.Context) (string, error) {
					cur := inFlight.Add(1)
					for {
						p := peak.Load()
						if cur <= p || peak.CompareAndSwap(p, cur) {
							break
						}
					}
					time.Sleep(hold)
					inFlight.Add(-1)
					acq.Add(1)
					return "ok", nil
				},
				func(context.Context) (string, error) { fb.Add(1); return "fallback", nil },
			)
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	return acq.Load(), fb.Load(), peak.Load()
}

func TestLocalBurst(t *testing.T) {
	acq, fb, peak := runBurst(t, NewLocal(3), 6, 200*time.Millisecond, 50*time.Millisecond)
	if acq != 3 || fb != 3 || peak > 3 {
		t.Fatalf("acquired=%d fallback=%d peak=%d", acq, fb, peak)
	}
}

func newRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestDistributedBurst(t *testing.T) {
	rdb := newRedis(t)
	// Two "instances" share the same key => permits are global.
	a := NewDistributed(rdb, "sem:test", 3)
	b := NewDistributed(rdb, "sem:test", 3)
	var acq, fb atomic.Int32
	var wg sync.WaitGroup
	for i := range 6 {
		s := Semaphore(a)
		if i%2 == 1 {
			s = b
		}
		wg.Go(func() {
			res, _ := DoWithTimeout(context.Background(), s, 50*time.Millisecond,
				func(context.Context) (bool, error) { time.Sleep(300 * time.Millisecond); return true, nil },
				func(context.Context) (bool, error) { return false, nil })
			if res {
				acq.Add(1)
			} else {
				fb.Add(1)
			}
		})
	}
	wg.Wait()
	if acq.Load() != 3 || fb.Load() != 3 {
		t.Fatalf("acquired=%d fallback=%d", acq.Load(), fb.Load())
	}
	if n := rdb.ZCard(context.Background(), "sem:test").Val(); n != 0 {
		t.Fatalf("permits leaked: %d", n)
	}
}

func TestDistributedBlockingQueues(t *testing.T) {
	rdb := newRedis(t)
	s := NewDistributed(rdb, "sem:block", 2)
	var wg sync.WaitGroup
	var done atomic.Int32
	for range 4 {
		wg.Go(func() {
			if _, err := Do(context.Background(), s, func(context.Context) (int, error) {
				time.Sleep(50 * time.Millisecond)
				return 1, nil
			}); err != nil {
				t.Error(err)
			}
			done.Add(1)
		})
	}
	wg.Wait()
	if done.Load() != 4 {
		t.Fatalf("done=%d", done.Load())
	}
}

func TestDistributedTimeout(t *testing.T) {
	rdb := newRedis(t)
	s := NewDistributed(rdb, "sem:one", 1)
	release, err := s.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.Acquire(ctx); !errors.Is(err, ErrNotAcquired) {
		t.Fatalf("want ErrNotAcquired, got %v", err)
	}
}
