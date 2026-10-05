package semaphore

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ntdat104/go-template/pkg/idgen"
)

// Distributed is a cluster-wide semaphore stored in a Redis sorted set.
//
// Each holder is a member whose score is its lease expiry (Redis server time, ms).
// Expired members are purged before every acquire, so a crashed instance can never
// leak permits (a known pitfall of counter-based semaphores such as Redisson RSemaphore).
// While fn runs, a watchdog renews the lease every lease/3.
type Distributed struct {
	rdb     redis.UniversalClient
	key     string
	permits int
	lease   time.Duration
}

// DistributedOption customises a Distributed semaphore.
type DistributedOption func(*Distributed)

// WithLease sets how long a permit survives without renewal (default 30s).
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

// KEYS[1]=zset; ARGV[1]=lease ms, ARGV[2]=permits, ARGV[3]=token
var acquireScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[2]) then
  redis.call('ZADD', KEYS[1], now + tonumber(ARGV[1]), ARGV[3])
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  return 1
end
return 0
`)

// KEYS[1]=zset; ARGV[1]=lease ms, ARGV[2]=token. Returns 0 when the lease was already lost.
var renewScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if redis.call('ZADD', KEYS[1], 'XX', 'CH', now + tonumber(ARGV[1]), ARGV[2]) == 1 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  return 1
end
return 0
`)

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
		// Full jitter avoids thundering herds when many waiters poll the same key.
		wait := time.Duration(rand.Int64N(int64(backoff))) + minBackoff //nolint:gosec // jitter, not security
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, errors.Join(ErrNotAcquired, ctx.Err())
			}
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (s *Distributed) tryAcquire(ctx context.Context, token string) (bool, error) {
	n, err := acquireScript.Run(ctx, s.rdb, []string{s.key}, s.lease.Milliseconds(), s.permits, token).Int()
	if err != nil {
		return false, fmt.Errorf("semaphore %s: acquire: %w", s.key, err)
	}
	return n == 1, nil
}

func (s *Distributed) startLease(ctx context.Context, token string) func() {
	// The lease outlives the acquire call: keep ctx values but not its cancellation.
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
				_ = renewScript.Run(rctx, s.rdb, []string{s.key}, s.lease.Milliseconds(), token).Err()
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
			_ = s.rdb.ZRem(rctx, s.key, token).Err() // best effort; lease expiry is the safety net
		})
	}
}
