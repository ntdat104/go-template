package db

import (
	"context"
	"encoding/json"

	"github.com/jmoiron/sqlx"

	"github.com/ntdat104/go-template/internal/domain"
)

const outboxColumns = `id, code, request_id, aggregate_code, aggregate_type, topic, event_type, payload, status, attempts,
last_error, published_at, created_by, created_date, last_modified_by, last_modified_date`

const claimOutboxBatch = `
UPDATE outbox_events
SET status = 'SENDING', attempts = attempts + 1, last_modified_date = now()
WHERE id IN (
    SELECT o.id FROM outbox_events o
    WHERE o.status IN ('PENDING', 'SENDING', 'FAILED')
      AND o.last_modified_date < now() - make_interval(secs => $1::float8)
      AND o.attempts < $2::int
    ORDER BY o.id
    LIMIT $3::int
    FOR UPDATE SKIP LOCKED
)
RETURNING ` + outboxColumns

type ClaimOutboxBatchParams struct {
	StaleSeconds float64 `json:"staleSeconds"`
	MaxAttempts  int32   `json:"maxAttempts"`
	BatchSize    int32   `json:"batchSize"`
}

func (q *Queries) ClaimOutboxBatch(ctx context.Context, arg ClaimOutboxBatchParams) ([]OutboxEvent, error) {
	items := []OutboxEvent{}
	if err := sqlx.SelectContext(ctx, q.db, &items, claimOutboxBatch, arg.StaleSeconds, arg.MaxAttempts, arg.BatchSize); err != nil {
		return nil, err
	}
	return items, nil
}

const claimOutboxEvent = `
UPDATE outbox_events
SET status = 'SENDING', attempts = attempts + 1, last_modified_date = now()
WHERE code = $1 AND status = 'PENDING'
RETURNING ` + outboxColumns

func (q *Queries) ClaimOutboxEvent(ctx context.Context, code string) (OutboxEvent, error) {
	var i OutboxEvent
	err := sqlx.GetContext(ctx, q.db, &i, claimOutboxEvent, code)
	return i, err
}

const insertOutboxEvent = `
INSERT INTO outbox_events (code, request_id, aggregate_code, aggregate_type, topic, event_type, payload, status,
                           created_by, last_modified_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING', $8, $8)
RETURNING ` + outboxColumns

type InsertOutboxEventParams struct {
	Code          string           `json:"code"`
	RequestID     string           `json:"requestId"`
	AggregateCode string           `json:"aggregateCode"`
	AggregateType string           `json:"aggregateType"`
	Topic         string           `json:"topic"`
	EventType     domain.EventType `json:"eventType"`
	Payload       json.RawMessage  `json:"payload"`
	Actor         string           `json:"actor"`
}

func (q *Queries) InsertOutboxEvent(ctx context.Context, arg InsertOutboxEventParams) (OutboxEvent, error) {
	var i OutboxEvent
	err := sqlx.GetContext(ctx, q.db, &i, insertOutboxEvent,
		arg.Code, arg.RequestID, arg.AggregateCode, arg.AggregateType, arg.Topic, string(arg.EventType), string(arg.Payload), arg.Actor)
	return i, err
}

const markOutboxFailed = `
UPDATE outbox_events
SET status = 'FAILED', last_error = $1, last_modified_date = now()
WHERE code = $2`

type MarkOutboxFailedParams struct {
	LastError *string `json:"lastError"`
	Code      string  `json:"code"`
}

func (q *Queries) MarkOutboxFailed(ctx context.Context, arg MarkOutboxFailedParams) error {
	_, err := q.db.ExecContext(ctx, markOutboxFailed, arg.LastError, arg.Code)
	return err
}

const markOutboxPublished = `
UPDATE outbox_events
SET status = 'PUBLISHED', published_at = now(), last_error = NULL, last_modified_date = now()
WHERE code = $1`

func (q *Queries) MarkOutboxPublished(ctx context.Context, code string) error {
	_, err := q.db.ExecContext(ctx, markOutboxPublished, code)
	return err
}
