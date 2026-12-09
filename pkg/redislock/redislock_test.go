package redislock

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/sirupsen/logrus"
)

func setup(t *testing.T, opts ...Option) (*miniredis.Miniredis, *Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	l := logrus.New()
	l.SetOutput(io.Discard)
	return mr, New(rdb, logrus.NewEntry(l), opts...)
}

func TestMutualExclusion(t *testing.T) {
	_, c := setup(t)
	var inside, peak, done atomic.Int32
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			_, err := Do(context.Background(), c, "product:SKU", 5*time.Second, func(context.Context) (struct{}, error) {
				n := inside.Add(1)
				if n > peak.Load() {
					peak.Store(n)
				}
				time.Sleep(5 * time.Millisecond)
				inside.Add(-1)
				done.Add(1)
				return struct{}{}, nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if peak.Load() != 1 || done.Load() != 10 {
		t.Fatalf("peak=%d done=%d", peak.Load(), done.Load())
	}
}

func TestTimeout(t *testing.T) {
	mr, c := setup(t)
	l, err := c.Acquire(context.Background(), "product:A", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Acquire(context.Background(), "product:A", 50*time.Millisecond)
	var te *TimeoutError
	if !errors.Is(err, ErrNotAcquired) || !errors.As(err, &te) || te.Key != "product:A" {
		t.Fatalf("err=%v", err)
	}
	if err := l.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if mr.Exists("lock:product:A") {
		t.Fatal("lock not released")
	}
}

func TestWatchdogRenewsLease(t *testing.T) {
	mr, c := setup(t, WithLease(90*time.Millisecond))
	l, err := c.Acquire(context.Background(), "job", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		time.Sleep(60 * time.Millisecond)
		mr.FastForward(60 * time.Millisecond)
		if !mr.Exists("lock:job") {
			t.Fatal("lease expired while held")
		}
	}
	_ = l.Release(context.Background())
	if mr.Exists("lock:job") {
		t.Fatal("lock not released")
	}
}

func TestReleaseOnlyByOwner(t *testing.T) {
	mr, c := setup(t)
	l, err := c.Acquire(context.Background(), "k", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = mr.Set("lock:k", "someone-else")
	_ = l.Release(context.Background())
	if v, _ := mr.Get("lock:k"); v != "someone-else" {
		t.Fatalf("released a lock owned by another holder: %q", v)
	}
}
