package inbox

import (
	"context"
	"time"

	"github.com/Shopify/sarama"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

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

type Processor func(ctx context.Context, ev db.InboxEvent) error

type Service struct {
	store      *repository.Store
	runner     *async.Runner
	relay      config.Relay
	processors map[domain.EventType]Processor
	log        *logrus.Entry
}

func NewService(store *repository.Store, runner *async.Runner, relay config.Relay, log *logrus.Entry) *Service {
	return &Service{store: store, runner: runner, relay: relay, log: log, processors: map[domain.EventType]Processor{}}
}

func (s *Service) Register(t domain.EventType, p Processor) { s.processors[t] = p }

func (s *Service) HandleRecord(ctx context.Context, r *sarama.ConsumerMessage) error {
	requestID := kafka.Header(r, outbox.HeaderRequestID)
	if requestID == "" {
		requestID = "N/A"
	}
	ctx = requestctx.WithRequestID(ctx, requestID)
	eventType := domain.EventType(kafka.Header(r, outbox.HeaderEventType))

	s.log.WithContext(ctx).WithFields(logrus.Fields{
		"topic": r.Topic, "partition": r.Partition, "offset": r.Offset, "key": string(r.Key), "event_type": eventType,
	}).Info("inbox: received event")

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
		s.log.WithContext(ctx).WithField("key", string(r.Key)).Info("inbox: duplicate event ignored")
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "inbox: insert")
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
		s.log.WithContext(ctx).WithField("code", code).WithError(err).Error("inbox: claim failed")
		return
	}
	s.process(ctx, ev)
}

func (s *Service) RunSweeper(ctx context.Context) {
	async.Every(ctx, s.relay.Interval, func(ctx context.Context) {
		events, err := s.store.ClaimInboxBatch(ctx, db.ClaimInboxBatchParams{
			StaleSeconds: s.relay.StaleAfter.Seconds(),
			MaxAttempts:  s.relay.MaxAttempts,
			BatchSize:    s.relay.BatchSize,
		})
		if err != nil {
			if ctx.Err() == nil {
				s.log.WithContext(ctx).WithError(err).Error("inbox sweeper: claim batch failed")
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
		s.log.WithContext(ctx).WithFields(logrus.Fields{"code": ev.Code, "attempt": ev.Attempts}).WithError(err).Error("inbox: processing failed")
		msg := err.Error()
		if mErr := s.store.MarkInboxFailed(ctx, db.MarkInboxFailedParams{Code: ev.Code, LastError: &msg}); mErr != nil {
			s.log.WithContext(ctx).WithField("code", ev.Code).WithError(mErr).Error("inbox: mark failed")
		}
		return
	}
	if err := s.store.MarkInboxSucceeded(ctx, ev.Code); err != nil {
		s.log.WithContext(ctx).WithField("code", ev.Code).WithError(err).Error("inbox: mark succeeded")
		return
	}
	s.log.WithContext(ctx).WithFields(logrus.Fields{
		"code": ev.Code, "event_type": ev.EventType, "duration": time.Since(start).String(),
	}).Info("inbox: processed")
}

func (s *Service) run(ctx context.Context, ev db.InboxEvent) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = errors.Errorf("processor panic: %v", rec)
		}
	}()
	p, ok := s.processors[ev.EventType]
	if !ok {
		s.log.WithContext(ctx).WithField("event_type", ev.EventType).Warn("inbox: no processor registered, marking as done")
		return nil
	}
	return p(ctx, ev)
}
