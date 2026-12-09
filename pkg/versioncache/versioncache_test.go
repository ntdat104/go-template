package versioncache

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

type profile struct {
	UserID string `json:"userId"`
	Detail bool   `json:"detail"`
}

type fakeTx struct{ hooks []func() }

func (t *fakeTx) AfterCommit(fn func()) { t.hooks = append(t.hooks, fn) }

func setup(t *testing.T) (*miniredis.Miniredis, *Cache) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	l := logrus.New()
	l.SetOutput(io.Discard)
	return mr, New(rdb, logrus.NewEntry(l))
}

func TestDataKey(t *testing.T) {
	k := Key{Entity: "user", Scope: "u1", Method: "getUserProfile", Extra: []any{"vi", true}}
	if got := k.DataKey(3); got != "user:data:u1:getUserProfile:vi_true:v3" {
		t.Fatal(got)
	}
	k = Key{Entity: "setting", Scope: "global"}
	if got := k.DataKey(0); got != "setting:data:global:default:v0" {
		t.Fatal(got)
	}
	if got := VersionKey("user", ""); got != "version:user:default" {
		t.Fatal(got)
	}
}

func TestLoadHitMissAndBump(t *testing.T) {
	mr, c := setup(t)
	ctx := context.Background()
	var calls atomic.Int32
	key := Key{Entity: "user", Scope: "u1", Method: "getUserProfile", Extra: []any{"vi", true}, TTL: time.Minute}
	loader := func(context.Context) (profile, error) {
		calls.Add(1)
		return profile{UserID: "u1", Detail: true}, nil
	}
	for range 3 {
		v, err := Load(ctx, c, key, loader)
		if err != nil || v.UserID != "u1" || !v.Detail {
			t.Fatalf("v=%+v err=%v", v, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("loader called %d times", calls.Load())
	}
	if !mr.Exists("user:data:u1:getUserProfile:vi_true:v0") {
		t.Fatal("data key not written")
	}

	tx := &fakeTx{}
	c.BumpAfterCommit(ctx, tx, "user", "u1")
	if mr.Exists("version:user:u1") {
		t.Fatal("bumped before commit")
	}
	for _, h := range tx.hooks {
		h()
	}
	if v, _ := mr.Get("version:user:u1"); v != "1" {
		t.Fatalf("version = %q", v)
	}
	if ttl := mr.TTL("version:user:u1"); ttl != VersionKeyTTL {
		t.Fatalf("ttl = %v", ttl)
	}
	if _, err := Load(ctx, c, key, loader); err != nil || calls.Load() != 2 {
		t.Fatalf("after bump: err=%v calls=%d", err, calls.Load())
	}
}

func TestLoadSingleFlight(t *testing.T) {
	_, c := setup(t)
	var calls atomic.Int32
	key := Key{Entity: "setting", Scope: "global", Method: "getGlobalSettings", TTL: time.Minute}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			v, err := Load(context.Background(), c, key, func(context.Context) (map[string]string, error) {
				calls.Add(1)
				time.Sleep(50 * time.Millisecond)
				return map[string]string{"defaultLanguage": "vi"}, nil
			})
			if err != nil || v["defaultLanguage"] != "vi" {
				t.Errorf("v=%v err=%v", v, err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("loader called %d times", calls.Load())
	}
}

func TestLoaderErrorPropagatesOnce(t *testing.T) {
	_, c := setup(t)
	business := errors.New("business")
	calls := 0
	_, err := Load(context.Background(), c, Key{Entity: "user", Scope: "u2", TTL: time.Minute}, func(context.Context) (string, error) {
		calls++
		return "", business
	})
	if !errors.Is(err, business) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestFallbackWhenRedisDown(t *testing.T) {
	mr, c := setup(t)
	mr.Close()
	business := errors.New("business")
	calls := 0
	_, err := Load(context.Background(), c, Key{Entity: "user", Scope: "u3", TTL: time.Minute}, func(context.Context) (string, error) {
		calls++
		return "", business
	})
	if !errors.Is(err, business) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
	v, err := Load(context.Background(), c, Key{Entity: "user", Scope: "u3", TTL: time.Minute}, func(context.Context) (string, error) {
		return "from-db", nil
	})
	if err != nil || v != "from-db" {
		t.Fatalf("v=%q err=%v", v, err)
	}
}

func TestFallbackOnCorruptData(t *testing.T) {
	mr, c := setup(t)
	key := Key{Entity: "user", Scope: "u4", TTL: time.Minute}
	_ = mr.Set(key.DataKey(0), "not-json")
	calls := 0
	v, err := Load(context.Background(), c, key, func(context.Context) (profile, error) {
		calls++
		return profile{UserID: "u4"}, nil
	})
	if err != nil || v.UserID != "u4" || calls != 1 {
		t.Fatalf("v=%+v err=%v calls=%d", v, err, calls)
	}
}
