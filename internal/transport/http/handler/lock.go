package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/ntdat104/go-template/internal/apperr"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/internal/service"
	"github.com/ntdat104/go-template/internal/transport/http/bind"
	"github.com/ntdat104/go-template/internal/transport/http/response"
)

const (
	outcomeSuccess      = "SUCCESS"
	maxBurstConcurrency = 1000
)

type Lock struct {
	rw       *response.Writer
	products *service.ProductService
}

func NewLock(rw *response.Writer, products *service.ProductService) *Lock {
	return &Lock{rw: rw, products: products}
}

func (h *Lock) Routes(r chi.Router) {
	r.Post("/api/v1/lock/products", h.rw.Handle(h.create))
	r.Get("/api/v1/lock/products/{code}", h.rw.Handle(h.get))
	r.Put("/api/v1/lock/products/{code}", h.rw.Handle(h.update))
	r.Post("/api/v1/lock/products/{code}/optimistic/purchase", h.rw.Handle(h.purchaseOptimistic))
	r.Post("/api/v1/lock/products/{code}/distributed/purchase", h.rw.Handle(h.purchaseDistributed))
	r.Post("/api/v1/lock/products/{code}/burst", h.rw.Handle(h.burst))
	r.Post("/api/v1/lock/orders", h.rw.Handle(h.placeOrder))
}

type CreateProductRequest struct {
	Code  string       `json:"code"  validate:"required,max=64"      errcode:"4000044"`
	Name  string       `json:"name"  validate:"required,max=255"     errcode:"4000045"`
	Price *json.Number `json:"price" validate:"required,decimal_gte0" errcode:"4000046"`
	Stock *int32       `json:"stock" validate:"required,gte=0"       errcode:"4000047"`
}

type UpdateProductRequest struct {
	Name    string       `json:"name"    validate:"required,max=255"     errcode:"4000045"`
	Price   *json.Number `json:"price"   validate:"required,decimal_gte0" errcode:"4000046"`
	Version *int64       `json:"version" validate:"required"              errcode:"4000049"`
}

type PurchaseProductRequest struct {
	Quantity *int32 `json:"quantity" validate:"required,gte=1" errcode:"4000048"`
}

type PlaceOrderItem struct {
	ProductCode string `json:"productCode" validate:"required"       errcode:"4000044"`
	Quantity    *int32 `json:"quantity"    validate:"required,gte=1" errcode:"4000048"`
}

type PlaceOrderRequest struct {
	CustomerID string          `json:"customerId" validate:"required" errcode:"4000009"`
	Item       *PlaceOrderItem `json:"item"       validate:"required" errcode:"4000010"`
}

type ProductResponse struct {
	ID      int64          `json:"id"`
	Code    string         `json:"code"`
	Name    string         `json:"name"`
	Price   pgtype.Numeric `json:"price"`
	Stock   int32          `json:"stock"`
	Version int64          `json:"version"`
	AuditResponse
}

type BurstResult struct {
	Strategy    domain.LockStrategy `json:"strategy"`
	Concurrency int                 `json:"concurrency"`
	Quantity    int                 `json:"quantity"`
	StockBefore int32               `json:"stockBefore"`
	StockAfter  int32               `json:"stockAfter"`
	Succeeded   int64               `json:"succeeded"`
	Consistent  bool                `json:"consistent"`
	Outcomes    map[string]int64    `json:"outcomes"`
	TotalMillis int64               `json:"totalMillis"`
}

func toProductResponse(r *http.Request, p db.Product) ProductResponse {
	return ProductResponse{
		ID: p.ID, Code: p.Code, Name: p.Name, Price: p.Price, Stock: p.Stock, Version: p.Version,
		AuditResponse: newAudit(r, p.CreatedDate, p.LastModifiedDate),
	}
}

func toNumeric(n *json.Number) (pgtype.Numeric, error) {
	var out pgtype.Numeric
	if err := out.Scan(n.String()); err != nil {
		return out, apperr.Wrap(err, apperr.ProductPriceInvalid)
	}
	return out, nil
}

func (h *Lock) respond(w http.ResponseWriter, r *http.Request, p db.Product, err error) error {
	if err != nil {
		return err
	}
	h.rw.OK(w, r, toProductResponse(r, p))
	return nil
}

func (h *Lock) create(w http.ResponseWriter, r *http.Request) error {
	var req CreateProductRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	price, err := toNumeric(req.Price)
	if err != nil {
		return err
	}
	p, err := h.products.Create(r.Context(), service.CreateProductInput{Code: req.Code, Name: req.Name, Price: price, Stock: *req.Stock})
	return h.respond(w, r, p, err)
}

func (h *Lock) get(w http.ResponseWriter, r *http.Request) error {
	p, err := h.products.GetByCode(r.Context(), chi.URLParam(r, "code"))
	return h.respond(w, r, p, err)
}

func (h *Lock) update(w http.ResponseWriter, r *http.Request) error {
	var req UpdateProductRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	price, err := toNumeric(req.Price)
	if err != nil {
		return err
	}
	p, err := h.products.Update(r.Context(), chi.URLParam(r, "code"), service.UpdateProductInput{Name: req.Name, Price: price, Version: *req.Version})
	return h.respond(w, r, p, err)
}

func (h *Lock) purchaseOptimistic(w http.ResponseWriter, r *http.Request) error {
	var req PurchaseProductRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	p, err := h.products.PurchaseWithOptimisticLock(r.Context(), chi.URLParam(r, "code"), *req.Quantity)
	return h.respond(w, r, p, err)
}

func (h *Lock) purchaseDistributed(w http.ResponseWriter, r *http.Request) error {
	var req PurchaseProductRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	p, err := h.products.PurchaseWithDistributedLock(r.Context(), chi.URLParam(r, "code"), *req.Quantity)
	return h.respond(w, r, p, err)
}

func (h *Lock) placeOrder(w http.ResponseWriter, r *http.Request) error {
	var req PlaceOrderRequest
	if err := bind.JSON(r, &req); err != nil {
		return err
	}
	p, err := h.products.PlaceOrder(r.Context(), service.PlaceOrderInput{
		CustomerID: req.CustomerID, ProductCode: req.Item.ProductCode, Quantity: *req.Item.Quantity,
	})
	return h.respond(w, r, p, err)
}

func (h *Lock) burst(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	code := chi.URLParam(r, "code")
	strategy := domain.LockStrategy(bind.QueryString(r, "strategy", string(domain.LockOptimistic)))
	if !strategy.IsValid() {
		return apperr.New(apperr.InvalidPathVariable, "strategy")
	}
	concurrency, err := bind.QueryInt(r, "concurrency", 20)
	if err != nil {
		return err
	}
	quantity, err := bind.QueryInt(r, "quantity", 1)
	if err != nil {
		return err
	}
	if concurrency < 0 || concurrency > maxBurstConcurrency {
		return apperr.New(apperr.InvalidParameters)
	}

	before, err := h.products.GetByCode(ctx, code)
	if err != nil {
		return err
	}
	start := time.Now()
	outcomes := make([]string, concurrency)
	var wg sync.WaitGroup
	for i := range concurrency {
		wg.Go(func() { outcomes[i] = h.purchaseOutcome(ctx, strategy, code, int32(quantity)) }) //nolint:gosec
	}
	wg.Wait()

	summary := map[string]int64{}
	for _, o := range outcomes {
		summary[o]++
	}
	after, err := h.products.GetByCode(ctx, code)
	if err != nil {
		return err
	}
	succeeded := summary[outcomeSuccess]
	h.rw.OK(w, r, BurstResult{
		Strategy:    strategy,
		Concurrency: concurrency,
		Quantity:    quantity,
		StockBefore: before.Stock,
		StockAfter:  after.Stock,
		Succeeded:   succeeded,
		Consistent:  int64(before.Stock-after.Stock) == succeeded*int64(quantity),
		Outcomes:    summary,
		TotalMillis: time.Since(start).Milliseconds(),
	})
	return nil
}

func (h *Lock) purchaseOutcome(ctx context.Context, strategy domain.LockStrategy, code string, quantity int32) string {
	var err error
	switch strategy {
	case domain.LockDistributed:
		_, err = h.products.PurchaseWithDistributedLock(ctx, code, quantity)
	default:
		_, err = h.products.PurchaseWithOptimisticLock(ctx, code, quantity)
	}
	if err == nil {
		return outcomeSuccess
	}
	if e, ok := apperr.As(err); ok {
		return e.Code.Name()
	}
	return fmt.Sprintf("%T", err)
}
