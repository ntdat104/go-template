package db

import (
	"context"
)

type Querier interface {
	ClaimInboxBatch(ctx context.Context, arg ClaimInboxBatchParams) ([]InboxEvent, error)
	ClaimInboxEvent(ctx context.Context, code string) (InboxEvent, error)
	ClaimOutboxBatch(ctx context.Context, arg ClaimOutboxBatchParams) ([]OutboxEvent, error)
	ClaimOutboxEvent(ctx context.Context, code string) (OutboxEvent, error)
	CreateProduct(ctx context.Context, arg CreateProductParams) (Product, error)
	CreateSystemConfiguration(ctx context.Context, arg CreateSystemConfigurationParams) (SystemConfiguration, error)
	ExistsProductByCode(ctx context.Context, code string) (bool, error)
	GetProductByCode(ctx context.Context, code string) (Product, error)
	InsertInboxEvent(ctx context.Context, arg InsertInboxEventParams) (InboxEvent, error)
	InsertOutboxEvent(ctx context.Context, arg InsertOutboxEventParams) (OutboxEvent, error)
	ListSystemConfigurations(ctx context.Context) ([]SystemConfiguration, error)
	MarkInboxFailed(ctx context.Context, arg MarkInboxFailedParams) error
	MarkInboxSucceeded(ctx context.Context, code string) error
	MarkOutboxFailed(ctx context.Context, arg MarkOutboxFailedParams) error
	MarkOutboxPublished(ctx context.Context, code string) error
	UpdateProductDetails(ctx context.Context, arg UpdateProductDetailsParams) (Product, error)
	UpdateProductStock(ctx context.Context, arg UpdateProductStockParams) (Product, error)
}

var _ Querier = (*Queries)(nil)
