package service

import (
	"context"
	"encoding/json"
	"time"

	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/activitylog"
	"github.com/ntdat104/go-template/pkg/redislock"
	"github.com/ntdat104/go-template/pkg/retry"
)

type ProductService struct {
	store    *repository.Store
	locks    *redislock.Client
	activity *activitylog.Logger
	log      *logrus.Entry
}

func NewProductService(store *repository.Store, locks *redislock.Client, activity *activitylog.Logger, log *logrus.Entry) *ProductService {
	return &ProductService{store: store, locks: locks, activity: activity, log: log}
}

type CreateProductInput struct {
	Code  string      `json:"code"`
	Name  string      `json:"name"`
	Price json.Number `json:"price"`
	Stock int32       `json:"stock"`
}

type UpdateProductInput struct {
	Name    string      `json:"name"`
	Price   json.Number `json:"price"`
	Version int64       `json:"version"`
}

type PlaceOrderInput struct {
	CustomerID  string `json:"customerId"`
	ProductCode string `json:"productCode"`
	Quantity    int32  `json:"quantity"`
}

type purchaseArgs struct {
	Code     string `json:"code"`
	Quantity int32  `json:"quantity"`
}

func (s *ProductService) Create(ctx context.Context, in CreateProductInput) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.Create", in, func(ctx context.Context) (db.Product, error) {
		var created db.Product
		err := s.store.InTx(ctx, func(ctx context.Context, tx *repository.Tx) error {
			exists, err := tx.ExistsProductByCode(ctx, in.Code)
			if err != nil {
				return errors.Wrapf(err, "check product %s", in.Code)
			}
			if exists {
				return apperr.New(apperr.ProductAlreadyExists, in.Code)
			}
			created, err = tx.CreateProduct(ctx, db.CreateProductParams{
				Code: in.Code, Name: in.Name, Price: in.Price, Stock: in.Stock, Actor: domain.SystemActor,
			})
			if repository.IsUniqueViolation(err) {
				return apperr.Wrap(err, apperr.ProductAlreadyExists, in.Code)
			}
			if err != nil {
				return errors.Wrapf(err, "create product %s", in.Code)
			}
			return nil
		})
		return created, err
	})
}

func (s *ProductService) GetByCode(ctx context.Context, code string) (db.Product, error) {
	return findByCode(ctx, s.store.Queries, code)
}

func findByCode(ctx context.Context, q *db.Queries, code string) (db.Product, error) {
	p, err := q.GetProductByCode(ctx, code)
	if repository.IsNoRows(err) {
		return p, apperr.Wrap(err, apperr.ProductNotFound, code)
	}
	if err != nil {
		return p, errors.Wrapf(err, "get product %s", code)
	}
	return p, nil
}

func (s *ProductService) Update(ctx context.Context, code string, in UpdateProductInput) (db.Product, error) {
	args := struct {
		Code string `json:"code"`
		UpdateProductInput
	}{code, in}
	return activitylog.Call(ctx, s.activity, "ProductService.Update", args, func(ctx context.Context) (db.Product, error) {
		var updated db.Product
		err := s.store.InTx(ctx, func(ctx context.Context, tx *repository.Tx) error {
			current, err := findByCode(ctx, tx.Queries, code)
			if err != nil {
				return err
			}
			if current.Version != in.Version {
				return apperr.New(apperr.ConcurrentModification, code)
			}
			by := domain.SystemActor
			updated, err = tx.UpdateProductDetails(ctx, db.UpdateProductDetailsParams{
				Name: in.Name, Price: in.Price, Actor: &by, ID: current.ID, Version: current.Version,
			})
			if repository.IsNoRows(err) {
				return apperr.Wrap(err, apperr.ConcurrentModification, code)
			}
			return err
		})
		return updated, err
	})
}

func (s *ProductService) PurchaseWithOptimisticLock(ctx context.Context, code string, quantity int32) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.PurchaseWithOptimisticLock", purchaseArgs{code, quantity},
		func(ctx context.Context) (db.Product, error) {
			return retry.DoValue(ctx, domain.OptimisticLockRetry, isConcurrentModification, s.logRetry(ctx, code),
				func(ctx context.Context) (db.Product, error) { return s.purchase(ctx, code, quantity) })
		})
}

func (s *ProductService) PurchaseWithDistributedLock(ctx context.Context, code string, quantity int32) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.PurchaseWithDistributedLock", purchaseArgs{code, quantity},
		func(ctx context.Context) (db.Product, error) {
			return withLock(ctx, s.locks, productLockKey(code), func(ctx context.Context) (db.Product, error) {
				return s.purchase(ctx, code, quantity)
			})
		})
}

func (s *ProductService) PlaceOrder(ctx context.Context, in PlaceOrderInput) (db.Product, error) {
	return activitylog.Call(ctx, s.activity, "ProductService.PlaceOrder", in, func(ctx context.Context) (db.Product, error) {
		return withLock(ctx, s.locks, productLockKey(in.ProductCode), func(ctx context.Context) (db.Product, error) {
			return s.purchase(ctx, in.ProductCode, in.Quantity)
		})
	})
}

func (s *ProductService) purchase(ctx context.Context, code string, quantity int32) (db.Product, error) {
	var updated db.Product
	err := s.store.InTx(ctx, func(ctx context.Context, tx *repository.Tx) error {
		current, err := findByCode(ctx, tx.Queries, code)
		if err != nil {
			return err
		}
		if current.Stock < quantity {
			return apperr.New(apperr.ProductOutOfStock, code, current.Stock, quantity)
		}
		by := domain.SystemActor
		updated, err = tx.UpdateProductStock(ctx, db.UpdateProductStockParams{
			Stock: current.Stock - quantity, Actor: &by, ID: current.ID, Version: current.Version,
		})
		if repository.IsNoRows(err) {
			return apperr.Wrap(err, apperr.ConcurrentModification, code)
		}
		return err
	})
	return updated, err
}

func productLockKey(code string) string { return domain.LockResourceProduct + ":" + code }

func withLock[T any](ctx context.Context, locks *redislock.Client, key string, fn func(ctx context.Context) (T, error)) (T, error) {
	out, err := redislock.Do(ctx, locks, key, domain.LockProductWait, fn)
	var timeout *redislock.TimeoutError
	if errors.As(err, &timeout) {
		return out, apperr.Wrap(err, apperr.ResourceLocked, timeout.Key)
	}
	return out, err
}

func isConcurrentModification(err error) bool {
	e, ok := apperr.As(err)
	return ok && e.Code == apperr.ConcurrentModification
}

func (s *ProductService) logRetry(ctx context.Context, code string) retry.OnRetry {
	return func(attempt int, wait time.Duration, err error) {
		s.log.WithContext(ctx).WithFields(logrus.Fields{
			"code": code, "retry": attempt, "wait_ms": wait.Milliseconds(),
		}).WithError(err).Debug("[OPTIMISTIC_RETRY] version conflict, retrying")
	}
}
