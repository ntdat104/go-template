package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ntdat104/go-template/internal/config"
)

const DLTSuffix = ".DLT"

func NewProducer(cfg config.Kafka) (*kgo.Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.ProducerLinger(10*time.Millisecond),
		kgo.RecordDeliveryTimeout(2*time.Minute),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new producer: %w", err)
	}
	return cl, nil
}

func EnsureTopics(ctx context.Context, cl *kgo.Client, cfg config.Kafka, topics ...string) error {
	adm := kadm.NewClient(cl)
	all := make([]string, 0, len(topics)*2)
	for _, t := range topics {
		all = append(all, t)
		if cfg.DeadLetterEnabled {
			all = append(all, t+DLTSuffix)
		}
	}
	res, err := adm.CreateTopics(ctx, cfg.TopicPartitions, cfg.TopicReplicas, nil, all...)
	if err != nil {
		return fmt.Errorf("kafka: create topics: %w", err)
	}
	for _, r := range res.Sorted() {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("kafka: create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

func Header(r *kgo.Record, key string) string {
	for i := len(r.Headers) - 1; i >= 0; i-- {
		if r.Headers[i].Key == key {
			return string(r.Headers[i].Value)
		}
	}
	return ""
}

type Handler func(ctx context.Context, r *kgo.Record) error

type Consumer struct {
	cl       *kgo.Client
	producer *kgo.Client
	handler  Handler
	cfg      config.Kafka
	log      *slog.Logger
	started  atomic.Bool
	done     chan struct{}
}

func NewConsumer(cfg config.Kafka, producer *kgo.Client, handler Handler, log *slog.Logger, topics ...string) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),

		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka: new consumer: %w", err)
	}
	return &Consumer{cl: cl, producer: producer, handler: handler, cfg: cfg, log: log, done: make(chan struct{})}, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	c.started.Store(true)
	defer close(c.done)
	for {
		fetches := c.cl.PollRecords(ctx, c.cfg.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.ErrorContext(ctx, "kafka fetch error", "topic", topic, "partition", partition, "error", err)
		})

		done := make(chan []*kgo.Record)
		n := 0
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			n++
			go func() { done <- c.handlePartition(ctx, p.Records) }()
		})
		var handled []*kgo.Record
		for range n {
			handled = append(handled, <-done...)
		}

		if len(handled) > 0 {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			if err := c.cl.CommitRecords(commitCtx, handled...); err != nil {
				c.log.ErrorContext(ctx, "kafka commit failed", "error", err)
			}
			cancel()
		}
		c.cl.AllowRebalance()
	}
}

func (c *Consumer) handlePartition(ctx context.Context, records []*kgo.Record) []*kgo.Record {
	for i, r := range records {
		if err := c.handleWithRetry(ctx, r); err != nil {
			if ctx.Err() != nil || !c.deadLetter(ctx, r, err) {
				return records[:i]
			}
		}
	}
	return records
}

func (c *Consumer) handleWithRetry(ctx context.Context, r *kgo.Record) error {
	backoff := c.cfg.RetryInitial
	deadline := time.Now().Add(c.cfg.RetryMaxElapsed)
	for attempt := 1; ; attempt++ {
		err := c.safeHandle(ctx, r)
		if err == nil {
			return nil
		}
		if time.Now().Add(backoff).After(deadline) || ctx.Err() != nil {
			return err
		}
		c.log.WarnContext(ctx, "kafka retry", "attempt", attempt, "topic", r.Topic, "partition", r.Partition,
			"offset", r.Offset, "key", string(r.Key), "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.RetryMax)
	}
}

func (c *Consumer) safeHandle(ctx context.Context, r *kgo.Record) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("handler panic: %v", rec)
		}
	}()
	return c.handler(ctx, r)
}

func (c *Consumer) deadLetter(ctx context.Context, r *kgo.Record, cause error) bool {
	c.log.ErrorContext(ctx, "kafka record exhausted retries", "topic", r.Topic, "partition", r.Partition,
		"offset", r.Offset, "key", string(r.Key), "error", cause, "dlt", c.cfg.DeadLetterEnabled)
	if !c.cfg.DeadLetterEnabled {
		return true
	}
	headers := append([]kgo.RecordHeader{}, r.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlt-original-topic", Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: "dlt-original-partition", Value: fmt.Appendf(nil, "%d", r.Partition)},
		kgo.RecordHeader{Key: "dlt-original-offset", Value: fmt.Appendf(nil, "%d", r.Offset)},
		kgo.RecordHeader{Key: "dlt-exception-message", Value: []byte(cause.Error())},
	)
	dlt := &kgo.Record{Topic: r.Topic + DLTSuffix, Key: r.Key, Value: r.Value, Headers: headers}

	backoff := c.cfg.RetryInitial
	for {
		pctx, cancel := context.WithTimeout(ctx, c.cfg.ProduceTimeout)
		err := c.producer.ProduceSync(pctx, dlt).FirstErr()
		cancel()
		if err == nil {
			return true
		}
		c.log.ErrorContext(ctx, "kafka publish to DLT failed", "error", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.RetryMax)
	}
}

func (c *Consumer) Close(ctx context.Context) {
	if c.started.Load() {
		select {
		case <-c.done:
		case <-ctx.Done():
			c.log.Warn("kafka consumer did not stop in time")
		}
	}

	closed := make(chan struct{})
	go func() { c.cl.CloseAllowingRebalance(); close(closed) }()
	select {
	case <-closed:
	case <-ctx.Done():
		c.log.Warn("kafka consumer close timed out")
	}
}
