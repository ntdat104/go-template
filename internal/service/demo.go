package service

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/cache"
	"github.com/ntdat104/go-template/pkg/semaphore"
)

// UserCacheService demonstrates the two caching styles of the Java template.
type UserCacheService struct {
	rdb   redis.UniversalClient
	users *cache.Typed[string] // ≈ @Cacheable("users")
	ttl   time.Duration
	slow  time.Duration
}

func NewUserCacheService(rdb redis.UniversalClient, ttl time.Duration) *UserCacheService {
	return &UserCacheService{rdb: rdb, users: cache.NewTyped[string](rdb, "users", ttl), ttl: ttl, slow: 3 * time.Second}
}

func (s *UserCacheService) loadUser(id string) func(ctx context.Context) (string, error) {
	return func(ctx context.Context) (string, error) {
		select { // simulate a slow DB / remote call
		case <-time.After(s.slow):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "User details for ID: " + id, nil
	}
}

// GetUser ≈ @Cacheable(value = "users", key = "#userId").
func (s *UserCacheService) GetUser(ctx context.Context, id string) (string, error) {
	return s.users.GetOrLoad(ctx, id, s.loadUser(id))
}

// UpdateUser ≈ @CacheEvict(value = "users", key = "#userId").
func (s *UserCacheService) UpdateUser(ctx context.Context, id, _ string) error {
	return s.users.Evict(ctx, id)
}

// GetUserManual uses explicit cache-aside with a custom key.
func (s *UserCacheService) GetUserManual(ctx context.Context, id string) (string, error) {
	return cache.GetOrLoad(ctx, s.rdb, "users:"+id, s.ttl, s.loadUser(id))
}

func (s *UserCacheService) EvictUserManual(ctx context.Context, id string) error {
	return s.rdb.Del(ctx, "users:"+id).Err()
}

// SemaphoreService demonstrates local and distributed concurrency limits.
type SemaphoreService struct {
	local      *semaphore.Local
	tradeLimit *semaphore.Distributed
	tradeBlock *semaphore.Distributed
	rdb        redis.UniversalClient
	log        *slog.Logger
}

func NewSemaphoreService(rdb redis.UniversalClient, log *slog.Logger) *SemaphoreService {
	return &SemaphoreService{
		local:      semaphore.NewLocal(3), // 3 permits, FIFO fair
		tradeLimit: semaphore.NewDistributed(rdb, "semaphore:trade-order-limit", 10),
		tradeBlock: semaphore.NewDistributed(rdb, "semaphore:trade-order-blocking", 5),
		rdb:        rdb,
		log:        log,
	}
}

func (s *SemaphoreService) Local() *semaphore.Local { return s.local }

// Distributed returns an ad-hoc distributed semaphore (used by the burst endpoints).
func (s *SemaphoreService) Distributed(key string, permits int) *semaphore.Distributed {
	return semaphore.NewDistributed(s.rdb, key, permits)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ProcessOrder waits as long as needed for a local permit.
func (s *SemaphoreService) ProcessOrder(ctx context.Context, orderID string) (string, error) {
	return semaphore.Do(ctx, s.local, func(ctx context.Context) (string, error) {
		if err := sleep(ctx, 2*time.Second); err != nil {
			return "", err
		}
		return "Đã xử lý xong đơn hàng: " + orderID, nil
	})
}

// ProcessOrderWithFallback waits at most 500ms, then falls back.
func (s *SemaphoreService) ProcessOrderWithFallback(ctx context.Context, orderID string) (string, error) {
	return semaphore.DoWithTimeout(ctx, s.local, 500*time.Millisecond,
		func(ctx context.Context) (string, error) {
			if err := sleep(ctx, time.Second); err != nil {
				return "", err
			}
			return "Xử lý thành công cho đơn: " + orderID, nil
		},
		func(context.Context) (string, error) {
			return fmt.Sprintf("Hệ thống quá tải, không thể xử lý đơn %s lúc này!", orderID), nil
		})
}

func (s *SemaphoreService) SendNotification(ctx context.Context, userID string) error {
	_, err := semaphore.Do(ctx, s.local, func(ctx context.Context) (struct{}, error) {
		s.log.InfoContext(ctx, "Đã gửi thông báo", "user_id", userID)
		return struct{}{}, nil
	})
	return err
}

// PlaceOrder: max 10 concurrent across ALL instances, wait at most 2s.
func (s *SemaphoreService) PlaceOrder(ctx context.Context, orderID string) (string, error) {
	return semaphore.DoWithTimeout(ctx, s.tradeLimit, 2*time.Second,
		func(context.Context) (string, error) { return "Đặt lệnh thành công cho order: " + orderID, nil },
		func(context.Context) (string, error) {
			return "Hệ thống giao dịch đang quá tải. Vui lòng thử lại sau!", nil
		})
}

// PlaceOrderBlocking: max 5 concurrent across all instances, waits until a permit is free.
func (s *SemaphoreService) PlaceOrderBlocking(ctx context.Context, orderID string) (string, error) {
	return semaphore.Do(ctx, s.tradeBlock, func(ctx context.Context) (string, error) {
		if err := sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return "Đặt lệnh (blocking) thành công cho order: " + orderID, nil
	})
}

// DemoInboxProcessor is the processor registered for SYSTEM_CONFIGURATION_CREATED.
func DemoInboxProcessor(log *slog.Logger) func(ctx context.Context, ev db.InboxEvent) error {
	return func(ctx context.Context, ev db.InboxEvent) error {
		log.InfoContext(ctx, "processing inbox event", "code", ev.Code, "aggregate_code", ev.AggregateCode)
		return sleep(ctx, 3*time.Second)
	}
}
