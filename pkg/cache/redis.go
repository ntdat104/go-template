// Package cache provides cache-aside helpers on top of Redis (JSON encoded) with
// stampede protection, plus a typed namespace cache (the @Cacheable equivalent).
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// ErrMiss is returned by Get when the key does not exist.
var ErrMiss = errors.New("cache: miss")

// Get decodes the JSON value stored at key into T.
func Get[T any](ctx context.Context, rdb redis.UniversalClient, key string) (T, error) {
	var v T
	raw, err := rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return v, ErrMiss
	}
	if err != nil {
		return v, err
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, fmt.Errorf("cache: decode %s: %w", key, err)
	}
	return v, nil
}

// Set stores v as JSON. ttl <= 0 means no expiration.
func Set(ctx context.Context, rdb redis.UniversalClient, key string, v any, ttl time.Duration) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("cache: encode %s: %w", key, err)
	}
	if ttl < 0 {
		ttl = 0
	}
	return rdb.Set(ctx, key, raw, ttl).Err()
}

var group singleflight.Group

// GetOrLoad implements cache-aside: read from Redis, otherwise call loader once per key
// (concurrent callers in this process share the same load) and store the result.
// A Redis outage degrades to calling loader directly instead of failing the request.
func GetOrLoad[T any](
	ctx context.Context, rdb redis.UniversalClient, key string, ttl time.Duration,
	loader func(ctx context.Context) (T, error),
) (T, error) {
	if v, err := Get[T](ctx, rdb, key); err == nil {
		return v, nil
	}
	res, err, _ := group.Do(key, func() (any, error) {
		// Shared by every waiter: one caller cancelling must not fail the others.
		ctx := context.WithoutCancel(ctx)
		v, err := loader(ctx)
		if err != nil {
			return v, err
		}
		_ = Set(ctx, rdb, key, v, ttl) // best effort
		return v, nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return res.(T), nil
}

// DeleteByPattern removes keys matching pattern using SCAN + UNLINK (never KEYS, which blocks Redis).
func DeleteByPattern(ctx context.Context, rdb redis.UniversalClient, pattern string) (int64, error) {
	const batch = 500
	var deleted int64
	iter := rdb.Scan(ctx, 0, pattern, batch).Iterator()
	keys := make([]string, 0, batch)
	flush := func() error {
		if len(keys) == 0 {
			return nil
		}
		n, err := rdb.Unlink(ctx, keys...).Result()
		deleted += n
		keys = keys[:0]
		return err
	}
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
		if len(keys) == batch {
			if err := flush(); err != nil {
				return deleted, err
			}
		}
	}
	if err := iter.Err(); err != nil {
		return deleted, err
	}
	return deleted, flush()
}

// Typed is a namespaced cache of T values, keys are "<namespace>::<id>" like Spring's RedisCache.
type Typed[T any] struct {
	rdb       redis.UniversalClient
	namespace string
	ttl       time.Duration
}

func NewTyped[T any](rdb redis.UniversalClient, namespace string, ttl time.Duration) *Typed[T] {
	return &Typed[T]{rdb: rdb, namespace: namespace, ttl: ttl}
}

func (c *Typed[T]) key(id string) string { return c.namespace + "::" + id }

// GetOrLoad ≈ @Cacheable.
func (c *Typed[T]) GetOrLoad(ctx context.Context, id string, loader func(ctx context.Context) (T, error)) (T, error) {
	return GetOrLoad(ctx, c.rdb, c.key(id), c.ttl, loader)
}

// Evict ≈ @CacheEvict.
func (c *Typed[T]) Evict(ctx context.Context, id string) error {
	return c.rdb.Del(ctx, c.key(id)).Err()
}

// Put ≈ @CachePut.
func (c *Typed[T]) Put(ctx context.Context, id string, v T) error {
	return Set(ctx, c.rdb, c.key(id), v, c.ttl)
}
