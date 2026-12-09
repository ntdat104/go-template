package service

import (
	"context"
	"fmt"
	"time"

	"github.com/go-redis/redis/v8"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/semaphore"
)

type SemaphoreService struct {
	local      *semaphore.Local
	tradeLimit *semaphore.Distributed
	tradeBlock *semaphore.Distributed
	rdb        redis.UniversalClient
	log        *logrus.Entry
}

func NewSemaphoreService(rdb redis.UniversalClient, log *logrus.Entry) *SemaphoreService {
	return &SemaphoreService{
		local:      semaphore.NewLocal(3),
		tradeLimit: semaphore.NewDistributed(rdb, "semaphore:trade-order-limit", 10),
		tradeBlock: semaphore.NewDistributed(rdb, "semaphore:trade-order-blocking", 5),
		rdb:        rdb,
		log:        log,
	}
}

func (s *SemaphoreService) Local() *semaphore.Local { return s.local }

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

func (s *SemaphoreService) ProcessOrder(ctx context.Context, orderID string) (string, error) {
	return semaphore.Do(ctx, s.local, func(ctx context.Context) (string, error) {
		if err := sleep(ctx, 2*time.Second); err != nil {
			return "", err
		}
		return "Đã xử lý xong đơn hàng: " + orderID, nil
	})
}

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
		s.log.WithContext(ctx).WithField("user_id", userID).Info("Đã gửi thông báo")
		return struct{}{}, nil
	})
	return err
}

func (s *SemaphoreService) PlaceOrder(ctx context.Context, orderID string) (string, error) {
	return semaphore.DoWithTimeout(ctx, s.tradeLimit, 2*time.Second,
		func(context.Context) (string, error) { return "Đặt lệnh thành công cho order: " + orderID, nil },
		func(context.Context) (string, error) {
			return "Hệ thống giao dịch đang quá tải. Vui lòng thử lại sau!", nil
		})
}

func (s *SemaphoreService) PlaceOrderBlocking(ctx context.Context, orderID string) (string, error) {
	return semaphore.Do(ctx, s.tradeBlock, func(ctx context.Context) (string, error) {
		if err := sleep(ctx, time.Second); err != nil {
			return "", err
		}
		return "Đặt lệnh (blocking) thành công cho order: " + orderID, nil
	})
}

func DemoInboxProcessor(log *logrus.Entry) func(ctx context.Context, ev db.InboxEvent) error {
	return func(ctx context.Context, ev db.InboxEvent) error {
		log.WithContext(ctx).WithFields(logrus.Fields{"code": ev.Code, "aggregate_code": ev.AggregateCode}).Info("processing inbox event")
		return sleep(ctx, 3*time.Second)
	}
}
