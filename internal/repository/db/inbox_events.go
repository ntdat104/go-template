package db

import (
	"context"
	"encoding/json"

	"github.com/jmoiron/sqlx"

	"github.com/ntdat104/go-template/internal/domain"
)

const inboxColumns = `id, code, request_id, topic, kafka_partition, kafka_offset, kafka_key, kafka_timestamp, event_type,
aggregate_code, aggregate_type, payload, status, attempts, last_error, processed_at, created_by, created_date,
last_modified_by, last_modified_date`

const claimInboxBatch = `
UPDATE inbox_events
SET status = 'PROCESSING', attempts = attempts + 1, last_modified_date = now()
WHERE id IN (
    SELECT i.id FROM inbox_events i
    WHERE i.status IN ('PENDING', 'PROCESSING', 'FAILED')
      AND i.last_modified_date < now() - make_interval(secs => $1::float8)
      AND i.attempts < $2::int
    ORDER BY i.id
    LIMIT $3::int
    FOR UPDATE SKIP LOCKED
)
RETURNING ` + inboxColumns

type ClaimInboxBatchParams struct {
	StaleSeconds float64 `json:"staleSeconds"`
	MaxAttempts  int32   `json:"maxAttempts"`
	BatchSize    int32   `json:"batchSize"`
}

func (q *Queries) ClaimInboxBatch(ctx context.Context, arg ClaimInboxBatchParams) ([]InboxEvent, error) {
	items := []InboxEvent{}
	if err := sqlx.SelectContext(ctx, q.db, &items, claimInboxBatch, arg.StaleSeconds, arg.MaxAttempts, arg.BatchSize); err != nil {
		return nil, err
	}
	return items, nil
}

const claimInboxEvent = `
UPDATE inbox_events
SET status = 'PROCESSING', attempts = attempts + 1, last_modified_date = now()
WHERE code = $1 AND status = 'PENDING'
RETURNING ` + inboxColumns

func (q *Queries) ClaimInboxEvent(ctx context.Context, code string) (InboxEvent, error) {
	var i InboxEvent
	err := sqlx.GetContext(ctx, q.db, &i, claimInboxEvent, code)
	return i, err
}

const insertInboxEvent = `
INSERT INTO inbox_events (code, request_id, topic, kafka_partition, kafka_offset, kafka_key, kafka_timestamp, event_type,
                          aggregate_code, aggregate_type, payload, status, created_by, last_modified_by)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'PENDING', $12, $12)
ON CONFLICT (kafka_key) DO NOTHING
RETURNING ` + inboxColumns

type InsertInboxEventParams struct {
	Code           string           `json:"code"`
	RequestID      string           `json:"requestId"`
	Topic          string           `json:"topic"`
	KafkaPartition int32            `json:"kafkaPartition"`
	KafkaOffset    int64            `json:"kafkaOffset"`
	KafkaKey       string           `json:"kafkaKey"`
	KafkaTimestamp int64            `json:"kafkaTimestamp"`
	EventType      domain.EventType `json:"eventType"`
	AggregateCode  string           `json:"aggregateCode"`
	AggregateType  string           `json:"aggregateType"`
	Payload        json.RawMessage  `json:"payload"`
	Actor          string           `json:"actor"`
}

func (q *Queries) InsertInboxEvent(ctx context.Context, arg InsertInboxEventParams) (InboxEvent, error) {
	var i InboxEvent
	err := sqlx.GetContext(ctx, q.db, &i, insertInboxEvent,
		arg.Code, arg.RequestID, arg.Topic, arg.KafkaPartition, arg.KafkaOffset, arg.KafkaKey, arg.KafkaTimestamp,
		string(arg.EventType), arg.AggregateCode, arg.AggregateType, string(arg.Payload), arg.Actor)
	return i, err
}

const markInboxFailed = `
UPDATE inbox_events
SET status = 'FAILED', last_error = $1, last_modified_date = now()
WHERE code = $2`

type MarkInboxFailedParams struct {
	LastError *string `json:"lastError"`
	Code      string  `json:"code"`
}

func (q *Queries) MarkInboxFailed(ctx context.Context, arg MarkInboxFailedParams) error {
	_, err := q.db.ExecContext(ctx, markInboxFailed, arg.LastError, arg.Code)
	return err
}

const markInboxSucceeded = `
UPDATE inbox_events
SET status = 'SUCCESS', processed_at = now(), last_error = NULL, last_modified_date = now()
WHERE code = $1`

func (q *Queries) MarkInboxSucceeded(ctx context.Context, code string) error {
	_, err := q.db.ExecContext(ctx, markInboxSucceeded, code)
	return err
}
