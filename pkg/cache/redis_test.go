package cache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type user struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

func setup(t *testing.T) (*miniredis.Miniredis, redis.UniversalClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestGetOrLoadSingleFlight(t *testing.T) {
	mr, rdb := setup(t)
	ctx := context.Background()
	var calls atomic.Int32
	loader := func(context.Context) (user, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		return user{ID: "1", Name: "A"}, nil
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			u, err := GetOrLoad(ctx, rdb, "users:1", time.Minute, loader)
			if err != nil || u.Name != "A" {
				t.Errorf("got %+v %v", u, err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("loader called %d times, want 1", calls.Load())
	}
	if ttl := mr.TTL("users:1"); ttl != time.Minute {
		t.Fatalf("ttl = %v", ttl)
	}
	if _, err := Get[user](ctx, rdb, "missing"); !errors.Is(err, ErrMiss) {
		t.Fatalf("want ErrMiss, got %v", err)
	}
}

func TestTypedAndDeleteByPattern(t *testing.T) {
	_, rdb := setup(t)
	ctx := context.Background()
	users := NewTyped[string](rdb, "users", time.Minute)
	if _, err := users.GetOrLoad(ctx, "7", func(context.Context) (string, error) { return "x", nil }); err != nil {
		t.Fatal(err)
	}
	if v, _ := Get[string](ctx, rdb, "users::7"); v != "x" {
		t.Fatalf("got %q", v)
	}
	for i := range 1200 {
		_ = rdb.Set(ctx, fmt.Sprintf("tmp:%d", i), 1, 0).Err()
	}
	n, err := DeleteByPattern(ctx, rdb, "tmp:*")
	if err != nil || n != 1200 {
		t.Fatalf("deleted %d, err %v", n, err)
	}
	if err := users.Evict(ctx, "7"); err != nil {
		t.Fatal(err)
	}
}
