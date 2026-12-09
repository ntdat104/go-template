package versioncache

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"
)

const (
	VersionKeyTTL = 72 * time.Hour
	defaultPart   = "default"
)

type Cache struct {
	rdb     redis.UniversalClient
	log     *logrus.Entry
	flights singleflight.Group
}

func New(rdb redis.UniversalClient, log *logrus.Entry) *Cache {
	return &Cache{rdb: rdb, log: log}
}

type Key struct {
	Entity string
	Scope  string
	Method string
	Extra  []any
	TTL    time.Duration
}

func VersionKey(entity, scope string) string {
	return "version:" + entity + ":" + orDefault(scope)
}

func (k Key) DataKey(version int64) string {
	extra := defaultPart
	if len(k.Extra) > 0 {
		parts := make([]string, len(k.Extra))
		for i, v := range k.Extra {
			if v == nil {
				parts[i] = "null"
				continue
			}
			parts[i] = fmt.Sprint(v)
		}
		extra = strings.Join(parts, "_")
	}
	if k.Method != "" {
		return fmt.Sprintf("%s:data:%s:%s:%s:v%d", k.Entity, orDefault(k.Scope), k.Method, extra, version)
	}
	return fmt.Sprintf("%s:data:%s:%s:v%d", k.Entity, orDefault(k.Scope), extra, version)
}

func orDefault(s string) string {
	if s == "" {
		return defaultPart
	}
	return s
}

func Load[T any](ctx context.Context, c *Cache, k Key, loader func(ctx context.Context) (T, error)) (T, error) {
	dataKey, cached, hit, err := lookup[T](ctx, c, k)
	if err != nil {
		c.fallback(ctx, err)
		return loader(ctx)
	}
	if hit {
		c.log.WithContext(ctx).Info("[CACHE_DATA_HIT] key=" + dataKey)
		return cached, nil
	}
	c.log.WithContext(ctx).Info("[CACHE_MISS] key=" + dataKey)

	res, err, _ := c.flights.Do(dataKey, func() (any, error) {
		flightCtx := context.WithoutCancel(ctx)
		if v, ok, rerr := read[T](flightCtx, c.rdb, dataKey); rerr != nil {
			c.fallback(flightCtx, rerr)
		} else if ok {
			c.log.WithContext(flightCtx).Info("[CACHE_SINGLE_FLIGHT_RECOVERY] key=" + dataKey)
			return v, nil
		}
		c.log.WithContext(flightCtx).Info("[SINGLE_FLIGHT] Only one thread fetching DB for: " + dataKey)
		v, lerr := loader(flightCtx)
		if lerr != nil {
			return v, lerr
		}
		c.write(flightCtx, dataKey, v, k.TTL)
		return v, nil
	})
	if err != nil {
		var zero T
		if v, ok := res.(T); ok {
			return v, err
		}
		return zero, err
	}
	return res.(T), nil
}

func lookup[T any](ctx context.Context, c *Cache, k Key) (string, T, bool, error) {
	var zero T
	version, err := c.version(ctx, VersionKey(k.Entity, k.Scope))
	if err != nil {
		return "", zero, false, err
	}
	dataKey := k.DataKey(version)
	v, ok, err := read[T](ctx, c.rdb, dataKey)
	return dataKey, v, ok, err
}

func (c *Cache) version(ctx context.Context, versionKey string) (int64, error) {
	raw, err := c.rdb.Get(ctx, versionKey).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(raw, 10, 64)
}

func read[T any](ctx context.Context, rdb redis.UniversalClient, dataKey string) (T, bool, error) {
	var v T
	raw, err := rdb.Get(ctx, dataKey).Bytes()
	if errors.Is(err, redis.Nil) {
		return v, false, nil
	}
	if err != nil {
		return v, false, err
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return v, false, errors.Wrapf(err, "versioncache: decode %s", dataKey)
	}
	return v, true, nil
}

func (c *Cache) write(ctx context.Context, dataKey string, v any, ttl time.Duration) {
	raw, err := json.Marshal(v)
	if err != nil {
		c.fallback(ctx, err)
		return
	}
	if bytes.Equal(raw, []byte("null")) {
		return
	}
	if err := c.rdb.Set(ctx, dataKey, raw, max(ttl, 0)).Err(); err != nil {
		c.fallback(ctx, err)
	}
}

func (c *Cache) Bump(ctx context.Context, entity, scope string) {
	versionKey := VersionKey(entity, scope)
	pipe := c.rdb.TxPipeline()
	incr := pipe.Incr(ctx, versionKey)
	pipe.Expire(ctx, versionKey, VersionKeyTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		c.fallback(ctx, err)
		return
	}
	c.log.WithContext(ctx).Infof("[CACHE_BUMP] key=%s, version=%d", versionKey, incr.Val())
}

type AfterCommitter interface {
	AfterCommit(fn func())
}

func (c *Cache) BumpAfterCommit(ctx context.Context, tx AfterCommitter, entity, scope string) {
	if tx == nil {
		c.Bump(ctx, entity, scope)
		return
	}
	bumpCtx := context.WithoutCancel(ctx)
	tx.AfterCommit(func() { c.Bump(bumpCtx, entity, scope) })
}

func (c *Cache) fallback(ctx context.Context, err error) {
	c.log.WithContext(ctx).WithError(err).Error("[CACHE_FALLBACK] Error occurred → fallback to DB")
}
