package redislock

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/pkg/idgen"
)

const (
	DefaultPrefix = "lock:"
	DefaultLease  = 30 * time.Second

	minBackoff   = 5 * time.Millisecond
	maxBackoff   = 50 * time.Millisecond
	casAttempts  = 5
	releaseLimit = 2 * time.Second
)

var ErrNotAcquired = errors.New("redislock: lock not acquired")

type TimeoutError struct {
	Key  string
	Wait time.Duration
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("redislock: %s not acquired within %v", e.Key, e.Wait)
}

func (e *TimeoutError) Is(target error) bool { return target == ErrNotAcquired }

type Client struct {
	rdb   redis.UniversalClient
	log   *logrus.Entry
	lease time.Duration
}

type Option func(*Client)

func WithLease(d time.Duration) Option { return func(c *Client) { c.lease = d } }

func New(rdb redis.UniversalClient, log *logrus.Entry, opts ...Option) *Client {
	c := &Client{rdb: rdb, log: log, lease: DefaultLease}
	for _, o := range opts {
		o(c)
	}
	return c
}

type Lock struct {
	c        *Client
	key      string
	redisKey string
	token    string
	lost     atomic.Bool
	stop     chan struct{}
	done     chan struct{}
	once     sync.Once
}

func (c *Client) Acquire(ctx context.Context, key string, wait time.Duration) (*Lock, error) {
	redisKey := DefaultPrefix + key
	token := idgen.New()
	deadline := time.Now().Add(wait)
	backoff := minBackoff
	for {
		ok, err := c.rdb.SetNX(ctx, redisKey, token, c.lease).Result()
		if err != nil {
			return nil, errors.Wrapf(err, "redislock: acquire %s", key)
		}
		if ok {
			l := &Lock{c: c, key: key, redisKey: redisKey, token: token, stop: make(chan struct{}), done: make(chan struct{})}
			go l.watchdog(context.WithoutCancel(ctx))
			c.log.WithContext(ctx).Info("[LOCK_ACQUIRED] key=" + key)
			return l, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			c.log.WithContext(ctx).Warnf("[LOCK_TIMEOUT] key=%s, waitTime=%d MILLISECONDS", key, wait.Milliseconds())
			return nil, &TimeoutError{Key: key, Wait: wait}
		}
		sleep := min(time.Duration(rand.Int64N(int64(backoff)))+minBackoff, remaining) //nolint:gosec
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (l *Lock) Key() string { return l.key }

func (l *Lock) watchdog(ctx context.Context) {
	defer close(l.done)
	interval := l.c.lease / 3
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-ticker.C:
			rctx, cancel := context.WithTimeout(ctx, interval)
			owned, err := l.compareAndDo(rctx, func(p redis.Pipeliner) { p.PExpire(rctx, l.redisKey, l.c.lease) })
			cancel()
			if err == nil && !owned {
				l.lost.Store(true)
				return
			}
		}
	}
}

func (l *Lock) compareAndDo(ctx context.Context, op func(p redis.Pipeliner)) (bool, error) {
	var owned bool
	var err error
	for range casAttempts {
		owned = false
		err = l.c.rdb.Watch(ctx, func(tx *redis.Tx) error {
			current, gerr := tx.Get(ctx, l.redisKey).Result()
			if errors.Is(gerr, redis.Nil) {
				return nil
			}
			if gerr != nil {
				return gerr
			}
			if current != l.token {
				return nil
			}
			_, perr := tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
				op(p)
				return nil
			})
			if perr == nil {
				owned = true
			}
			return perr
		}, l.redisKey)
		if !errors.Is(err, redis.TxFailedErr) {
			return owned, err
		}
	}
	return owned, err
}

func (l *Lock) Release(ctx context.Context) error {
	var err error
	l.once.Do(func() {
		close(l.stop)
		<-l.done
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseLimit)
		defer cancel()
		var owned bool
		owned, err = l.compareAndDo(rctx, func(p redis.Pipeliner) { p.Del(rctx, l.redisKey) })
		switch {
		case err != nil:
			l.c.log.WithContext(ctx).WithError(err).Error("[LOCK_RELEASE_FAILED] key=" + l.key)
		case owned && !l.lost.Load():
			l.c.log.WithContext(ctx).Info("[LOCK_RELEASED] key=" + l.key)
		default:
			l.c.log.WithContext(ctx).Warnf("[LOCK_LEASE_EXPIRED] key=%s expired before the action finished", l.key)
		}
	})
	return err
}

func Do[T any](ctx context.Context, c *Client, key string, wait time.Duration, fn func(ctx context.Context) (T, error)) (T, error) {
	l, err := c.Acquire(ctx, key, wait)
	if err != nil {
		var zero T
		return zero, err
	}
	defer func() { _ = l.Release(ctx) }()
	return fn(ctx)
}
