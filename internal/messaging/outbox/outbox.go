// Package outbox implements the transactional outbox pattern.
//
//  1. Enqueue inserts the event in the SAME transaction as the business change.
//  2. After commit, the event is published right away in the background (low latency).
//  3. A relay periodically re-publishes events left behind (crash, Kafka down, ...),
//     using FOR UPDATE SKIP LOCKED so many instances can run it safely.
//
// Delivery is at-least-once: consumers must be idempotent (see package inbox).
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/async"
	"github.com/ntdat104/go-template/pkg/idgen"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

// Kafka header names shared with the inbox consumer.
const (
	HeaderRequestID     = "requestId"
	HeaderEventType     = "eventType"
	HeaderAggregateCode = "aggregateCode"
	HeaderAggregateType = "aggregateType"
)

// Event is what business code hands to the outbox.
type Event struct {
	AggregateCode string
	AggregateType string
	Topic         string
	Type          domain.EventType
	Payload       any // marshalled to JSON; json.RawMessage / []byte are stored as-is
}

type Service struct {
	store    *repository.Store
	producer *kgo.Client
	runner   *async.Runner
	kafka    config.Kafka
	relay    config.Relay
	log      *slog.Logger
}

func NewService(store *repository.Store, producer *kgo.Client, runner *async.Runner,
	kafkaCfg config.Kafka, relayCfg config.Relay, log *slog.Logger,
) *Service {
	return &Service{store: store, producer: producer, runner: runner, kafka: kafkaCfg, relay: relayCfg, log: log}
}

// Enqueue stores the event inside tx and schedules its publication after commit.
func (s *Service) Enqueue(ctx context.Context, tx *repository.Tx, e Event) (db.OutboxEvent, error) {
	payload, err := toJSON(e.Payload)
	if err != nil {
		return db.OutboxEvent{}, err
	}
	requestID := requestctx.RequestID(ctx)
	if requestID == "" {
		requestID = idgen.New()
	}
	row, err := tx.InsertOutboxEvent(ctx, db.InsertOutboxEventParams{
		Code:          idgen.New(),
		RequestID:     requestID,
		AggregateCode: e.AggregateCode,
		AggregateType: e.AggregateType,
		Topic:         e.Topic,
		EventType:     e.Type,
		Payload:       payload,
		Actor:         requestctx.Actor(ctx, domain.SystemActor),
	})
	if err != nil {
		return db.OutboxEvent{}, fmt.Errorf("outbox: insert: %w", err)
	}
	tx.AfterCommit(func() {
		s.runner.Go(ctx, "outbox.publish", func(ctx context.Context) { s.publishNow(ctx, row.Code) })
	})
	return row, nil
}

func (s *Service) publishNow(ctx context.Context, code string) {
	ev, err := s.store.ClaimOutboxEvent(ctx, code)
	if repository.IsNoRows(err) {
		return // already taken by the relay
	}
	if err != nil {
		s.log.ErrorContext(ctx, "outbox: claim failed", "code", code, "error", err)
		return
	}
	s.publish(ctx, ev)
}

// RunRelay re-publishes stale events until ctx is cancelled.
func (s *Service) RunRelay(ctx context.Context) {
	async.Every(ctx, s.relay.Interval, func(ctx context.Context) {
		events, err := s.store.ClaimOutboxBatch(ctx, db.ClaimOutboxBatchParams{
			StaleSeconds: s.relay.StaleAfter.Seconds(),
			MaxAttempts:  s.relay.MaxAttempts,
			BatchSize:    s.relay.BatchSize,
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.ErrorContext(ctx, "outbox relay: claim batch failed", "error", err)
			}
			return
		}
		for _, ev := range events {
			s.publish(requestctx.WithRequestID(ctx, ev.RequestID), ev)
		}
		if len(events) > 0 {
			s.log.InfoContext(ctx, "outbox relay: republished events", "count", len(events))
		}
	})
}

func (s *Service) publish(ctx context.Context, ev db.OutboxEvent) {
	record := &kgo.Record{
		Topic: ev.Topic,
		Key:   []byte(ev.Code),
		Value: ev.Payload,
		Headers: []kgo.RecordHeader{
			{Key: HeaderRequestID, Value: []byte(ev.RequestID)},
			{Key: HeaderEventType, Value: []byte(ev.EventType)},
			{Key: HeaderAggregateCode, Value: []byte(ev.AggregateCode)},
			{Key: HeaderAggregateType, Value: []byte(ev.AggregateType)},
		},
	}
	pctx, cancel := context.WithTimeout(ctx, s.kafka.ProduceTimeout)
	err := s.producer.ProduceSync(pctx, record).FirstErr()
	cancel()

	if err != nil {
		s.log.ErrorContext(ctx, "outbox: publish failed", "code", ev.Code, "attempt", ev.Attempts, "error", err)
		msg := err.Error()
		if mErr := s.store.MarkOutboxFailed(ctx, db.MarkOutboxFailedParams{Code: ev.Code, LastError: &msg}); mErr != nil {
			s.log.ErrorContext(ctx, "outbox: mark failed", "code", ev.Code, "error", mErr)
		}
		return
	}
	if err := s.store.MarkOutboxPublished(ctx, ev.Code); err != nil {
		s.log.ErrorContext(ctx, "outbox: mark published", "code", ev.Code, "error", err)
		return
	}
	s.log.DebugContext(ctx, "outbox: published", "code", ev.Code, "topic", ev.Topic)
}

func toJSON(v any) (json.RawMessage, error) {
	switch p := v.(type) {
	case nil:
		return json.RawMessage("null"), nil
	case json.RawMessage:
		return p, nil
	case []byte:
		return p, nil
	case string:
		if json.Valid([]byte(p)) {
			return json.RawMessage(p), nil
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("outbox: marshal payload: %w", err)
	}
	return b, nil
}
