// Package inbox implements the idempotent-consumer (inbox) pattern.
//
// The Kafka handler only persists the message (deduplicated by its key through a UNIQUE
// constraint) and commits the offset; business processing happens asynchronously and is
// retried by a sweeper, so a slow or failing handler never blocks the partition.
package inbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/domain"
	"github.com/ntdat104/go-template/internal/messaging/outbox"
	"github.com/ntdat104/go-template/internal/platform/kafka"
	"github.com/ntdat104/go-template/internal/repository"
	"github.com/ntdat104/go-template/internal/repository/db"
	"github.com/ntdat104/go-template/pkg/async"
	"github.com/ntdat104/go-template/pkg/idgen"
	"github.com/ntdat104/go-template/pkg/requestctx"
)

// Processor handles one event type. It must be idempotent (it can run more than once).
type Processor func(ctx context.Context, ev db.InboxEvent) error

type Service struct {
	store      *repository.Store
	runner     *async.Runner
	relay      config.Relay
	processors map[domain.EventType]Processor
	log        *slog.Logger
}

func NewService(store *repository.Store, runner *async.Runner, relay config.Relay, log *slog.Logger) *Service {
	return &Service{store: store, runner: runner, relay: relay, log: log, processors: map[domain.EventType]Processor{}}
}

// Register binds a processor to an event type. Call before starting the consumer.
func (s *Service) Register(t domain.EventType, p Processor) { s.processors[t] = p }

// HandleRecord is the kafka.Handler: store the message once, then process it in background.
func (s *Service) HandleRecord(ctx context.Context, r *kgo.Record) error {
	requestID := kafka.Header(r, outbox.HeaderRequestID)
	if requestID == "" {
		requestID = "N/A"
	}
	ctx = requestctx.WithRequestID(ctx, requestID)
	eventType := domain.EventType(kafka.Header(r, outbox.HeaderEventType))

	s.log.InfoContext(ctx, "inbox: received event", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset,
		"key", string(r.Key), "event_type", eventType)

	row, err := s.store.InsertInboxEvent(ctx, db.InsertInboxEventParams{
		Code:           idgen.New(),
		RequestID:      requestID,
		Topic:          r.Topic,
		KafkaPartition: r.Partition,
		KafkaOffset:    r.Offset,
		KafkaKey:       string(r.Key),
		KafkaTimestamp: r.Timestamp.UnixMilli(),
		EventType:      eventType,
		AggregateCode:  kafka.Header(r, outbox.HeaderAggregateCode),
		AggregateType:  kafka.Header(r, outbox.HeaderAggregateType),
		Payload:        r.Value,
		Actor:          domain.SystemActor,
	})
	if repository.IsNoRows(err) {
		s.log.InfoContext(ctx, "inbox: duplicate event ignored", "key", string(r.Key))
		return nil
	}
	if err != nil {
		return fmt.Errorf("inbox: insert: %w", err)
	}
	s.runner.Go(ctx, "inbox.process", func(ctx context.Context) { s.processNow(ctx, row.Code) })
	return nil
}

func (s *Service) processNow(ctx context.Context, code string) {
	ev, err := s.store.ClaimInboxEvent(ctx, code)
	if repository.IsNoRows(err) {
		return
	}
	if err != nil {
		s.log.ErrorContext(ctx, "inbox: claim failed", "code", code, "error", err)
		return
	}
	s.process(ctx, ev)
}

// RunSweeper retries events stuck in PENDING/PROCESSING/FAILED until ctx is cancelled.
func (s *Service) RunSweeper(ctx context.Context) {
	async.Every(ctx, s.relay.Interval, func(ctx context.Context) {
		events, err := s.store.ClaimInboxBatch(ctx, db.ClaimInboxBatchParams{
			StaleSeconds: s.relay.StaleAfter.Seconds(),
			MaxAttempts:  s.relay.MaxAttempts,
			BatchSize:    s.relay.BatchSize,
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.ErrorContext(ctx, "inbox sweeper: claim batch failed", "error", err)
			}
			return
		}
		for _, ev := range events {
			s.process(requestctx.WithRequestID(ctx, ev.RequestID), ev)
		}
	})
}

func (s *Service) process(ctx context.Context, ev db.InboxEvent) {
	start := time.Now()
	err := s.run(ctx, ev)
	if err != nil {
		s.log.ErrorContext(ctx, "inbox: processing failed", "code", ev.Code, "attempt", ev.Attempts, "error", err)
		msg := err.Error()
		if mErr := s.store.MarkInboxFailed(ctx, db.MarkInboxFailedParams{Code: ev.Code, LastError: &msg}); mErr != nil {
			s.log.ErrorContext(ctx, "inbox: mark failed", "code", ev.Code, "error", mErr)
		}
		return
	}
	if err := s.store.MarkInboxSucceeded(ctx, ev.Code); err != nil {
		s.log.ErrorContext(ctx, "inbox: mark succeeded", "code", ev.Code, "error", err)
		return
	}
	s.log.InfoContext(ctx, "inbox: processed", "code", ev.Code, "event_type", ev.EventType, "duration", time.Since(start))
}

func (s *Service) run(ctx context.Context, ev db.InboxEvent) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("processor panic: %v", rec)
		}
	}()
	p, ok := s.processors[ev.EventType]
	if !ok {
		s.log.WarnContext(ctx, "inbox: no processor registered, marking as done", "event_type", ev.EventType)
		return nil
	}
	return p(ctx, ev)
}
