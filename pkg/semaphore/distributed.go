package semaphore

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/pkg/errors"

	"github.com/ntdat104/go-template/pkg/idgen"
)

type Distributed struct {
	rdb     redis.UniversalClient
	key     string
	permits int
	lease   time.Duration
}

type DistributedOption func(*Distributed)

func WithLease(d time.Duration) DistributedOption {
	return func(s *Distributed) { s.lease = d }
}

func NewDistributed(rdb redis.UniversalClient, key string, permits int, opts ...DistributedOption) *Distributed {
	s := &Distributed{rdb: rdb, key: key, permits: permits, lease: 30 * time.Second}
	for _, o := range opts {
		o(s)
	}
	return s
}

const (
	minBackoff = 10 * time.Millisecond
	maxBackoff = 200 * time.Millisecond
)

func (s *Distributed) Acquire(ctx context.Context) (func(), error) {
	token := idgen.New()
	backoff := minBackoff
	for {
		ok, err := s.tryAcquire(ctx, token)
		if err != nil {
			return nil, err
		}
		if ok {
			return s.startLease(ctx, token), nil
		}

		wait := time.Duration(rand.Int64N(int64(backoff))) + minBackoff //nolint:gosec
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, errors.Wrap(ErrNotAcquired, ctx.Err().Error())
			}
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (s *Distributed) tryAcquire(ctx context.Context, token string) (bool, error) {
	acquired := false
	err := s.rdb.Watch(ctx, func(tx *redis.Tx) error {
		now, err := tx.Time(ctx).Result()
		if err != nil {
			return err
		}
		nowMs := now.UnixMilli()
		holders, err := tx.ZCount(ctx, s.key, "("+strconv.FormatInt(nowMs, 10), "+inf").Result()
		if err != nil {
			return err
		}
		if holders >= int64(s.permits) {
			return nil
		}
		_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.ZRemRangeByScore(ctx, s.key, "-inf", strconv.FormatInt(nowMs, 10))
			p.ZAdd(ctx, s.key, &redis.Z{Score: float64(nowMs + s.lease.Milliseconds()), Member: token})
			p.PExpire(ctx, s.key, s.lease)
			return nil
		})
		acquired = err == nil
		return err
	}, s.key)
	if errors.Is(err, redis.TxFailedErr) {
		return false, nil
	}
	if err != nil {
		return false, errors.Wrapf(err, "semaphore %s: acquire", s.key)
	}
	return acquired, nil
}

func (s *Distributed) renew(ctx context.Context, token string) error {
	now, err := s.rdb.Time(ctx).Result()
	if err != nil {
		return err
	}
	_, err = s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.ZAddArgs(ctx, s.key, redis.ZAddArgs{XX: true, Ch: true, Members: []redis.Z{{Score: float64(now.UnixMilli() + s.lease.Milliseconds()), Member: token}}})
		p.PExpire(ctx, s.key, s.lease)
		return nil
	})
	return err
}

func (s *Distributed) startLease(ctx context.Context, token string) func() {
	ctx = context.WithoutCancel(ctx)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(s.lease / 3)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				rctx, cancel := context.WithTimeout(ctx, s.lease/3)
				_ = s.renew(rctx, token)
				cancel()
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			<-done
			rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			_ = s.rdb.ZRem(rctx, s.key, token).Err()
		})
	}
}
