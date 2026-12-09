package outbox

import (
	"context"
	"encoding/json"

	"github.com/Shopify/sarama"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/platform/kafka"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/async"
	"github.com/ntdat104/go-template/pkg/idgen"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

const (
	HeaderRequestID     = "requestId"
	HeaderEventType     = "eventType"
	HeaderAggregateCode = "aggregateCode"
	HeaderAggregateType = "aggregateType"
)

type Event struct {
	AggregateCode string
	AggregateType string
	Topic         string
	Type          domain.EventType
	Payload       any
}

type Service struct {
	store    *repository.Store
	producer *kafka.Producer
	runner   *async.Runner
	relayCfg config.Relay
	log      *logrus.Entry
}

func NewService(store *repository.Store, producer *kafka.Producer, runner *async.Runner,
	relayCfg config.Relay, log *logrus.Entry,
) *Service {
	return &Service{store: store, producer: producer, runner: runner, relayCfg: relayCfg, log: log}
}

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
		Actor:         domain.SystemActor,
	})
	if err != nil {
		return db.OutboxEvent{}, errors.Wrap(err, "outbox: insert")
	}
	tx.AfterCommit(func() {
		s.runner.Go(ctx, "outbox.publish", func(ctx context.Context) { s.publishNow(ctx, row.Code) })
	})
	return row, nil
}

func (s *Service) publishNow(ctx context.Context, code string) {
	ev, err := s.store.ClaimOutboxEvent(ctx, code)
	if repository.IsNoRows(err) {
		return
	}
	if err != nil {
		s.log.WithContext(ctx).WithField("code", code).WithError(err).Error("outbox: claim failed")
		return
	}
	s.publish(ctx, ev)
}

func (s *Service) RunRelay(ctx context.Context) {
	async.Every(ctx, s.relayCfg.Interval, func(ctx context.Context) {
		events, err := s.store.ClaimOutboxBatch(ctx, db.ClaimOutboxBatchParams{
			StaleSeconds: s.relayCfg.StaleAfter.Seconds(),
			MaxAttempts:  s.relayCfg.MaxAttempts,
			BatchSize:    s.relayCfg.BatchSize,
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.WithContext(ctx).WithError(err).Error("outbox relay: claim batch failed")
			}
			return
		}
		for _, ev := range events {
			s.publish(requestctx.WithRequestID(ctx, ev.RequestID), ev)
		}
		if len(events) > 0 {
			s.log.WithContext(ctx).WithField("count", len(events)).Info("outbox relay: republished events")
		}
	})
}

func (s *Service) publish(ctx context.Context, ev db.OutboxEvent) {
	msg := &sarama.ProducerMessage{
		Topic: ev.Topic,
		Key:   sarama.StringEncoder(ev.Code),
		Value: sarama.ByteEncoder(ev.Payload),
		Headers: []sarama.RecordHeader{
			{Key: []byte(HeaderRequestID), Value: []byte(ev.RequestID)},
			{Key: []byte(HeaderEventType), Value: []byte(ev.EventType)},
			{Key: []byte(HeaderAggregateCode), Value: []byte(ev.AggregateCode)},
			{Key: []byte(HeaderAggregateType), Value: []byte(ev.AggregateType)},
		},
	}
	err := s.producer.Send(ctx, msg)

	if err != nil {
		s.log.WithContext(ctx).WithFields(logrus.Fields{"code": ev.Code, "attempt": ev.Attempts}).WithError(err).Error("outbox: publish failed")
		msg := err.Error()
		if mErr := s.store.MarkOutboxFailed(ctx, db.MarkOutboxFailedParams{Code: ev.Code, LastError: &msg}); mErr != nil {
			s.log.WithContext(ctx).WithField("code", ev.Code).WithError(mErr).Error("outbox: mark failed")
		}
		return
	}
	if err := s.store.MarkOutboxPublished(ctx, ev.Code); err != nil {
		s.log.WithContext(ctx).WithField("code", ev.Code).WithError(err).Error("outbox: mark published")
		return
	}
	s.log.WithContext(ctx).WithFields(logrus.Fields{"code": ev.Code, "topic": ev.Topic}).Debug("outbox: published")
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
		return nil, errors.Wrap(err, "outbox: marshal payload")
	}
	return b, nil
}
