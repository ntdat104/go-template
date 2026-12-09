package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/Shopify/sarama"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/config"
)

const DLTSuffix = ".DLT"

func baseConfig(cfg config.Kafka) (*sarama.Config, error) {
	sc := sarama.NewConfig()
	version, err := sarama.ParseKafkaVersion(cfg.Version)
	if err != nil {
		return nil, errors.Wrap(err, "kafka: version")
	}
	sc.Version = version
	sc.ClientID = cfg.ConsumerGroup
	return sc, nil
}

type Producer struct {
	client   sarama.Client
	producer sarama.SyncProducer
	timeout  time.Duration
}

func NewProducer(cfg config.Kafka) (*Producer, error) {
	sc, err := baseConfig(cfg)
	if err != nil {
		return nil, err
	}
	sc.Producer.RequiredAcks = sarama.WaitForAll
	sc.Producer.Idempotent = true
	sc.Producer.Retry.Max = 5
	sc.Net.MaxOpenRequests = 1
	sc.Producer.Compression = sarama.CompressionLZ4
	sc.Producer.Flush.Frequency = 10 * time.Millisecond
	sc.Producer.Return.Successes = true
	sc.Producer.Return.Errors = true

	client, err := sarama.NewClient(cfg.Brokers, sc)
	if err != nil {
		return nil, errors.Wrap(err, "kafka: new client")
	}
	producer, err := sarama.NewSyncProducerFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, errors.Wrap(err, "kafka: new producer")
	}
	return &Producer{client: client, producer: producer, timeout: cfg.ProduceTimeout}, nil
}

func (p *Producer) Send(ctx context.Context, msg *sarama.ProducerMessage) error {
	if p.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.timeout)
		defer cancel()
	}
	return withContext(ctx, func() error {
		_, _, err := p.producer.SendMessage(msg)
		return err
	})
}

func (p *Producer) Ping(ctx context.Context) error {
	return withContext(ctx, func() error { return p.client.RefreshMetadata() })
}

func (p *Producer) Close() error {
	perr := p.producer.Close()
	if cerr := p.client.Close(); cerr != nil && !errors.Is(cerr, sarama.ErrClosedClient) && perr == nil {
		return cerr
	}
	return perr
}

func withContext(ctx context.Context, fn func() error) error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func EnsureTopics(cfg config.Kafka, topics ...string) error {
	sc, err := baseConfig(cfg)
	if err != nil {
		return err
	}
	admin, err := sarama.NewClusterAdmin(cfg.Brokers, sc)
	if err != nil {
		return errors.Wrap(err, "kafka: new admin")
	}
	defer admin.Close()

	for _, t := range topics {
		names := []string{t}
		if cfg.DeadLetterEnabled {
			names = append(names, t+DLTSuffix)
		}
		for _, name := range names {
			err := admin.CreateTopic(name, &sarama.TopicDetail{
				NumPartitions: cfg.TopicPartitions, ReplicationFactor: cfg.TopicReplicas,
			}, false)
			if err != nil && !errors.Is(err, sarama.ErrTopicAlreadyExists) {
				return errors.Wrapf(err, "kafka: create topic %s", name)
			}
		}
	}
	return nil
}

func Header(m *sarama.ConsumerMessage, key string) string {
	for i := len(m.Headers) - 1; i >= 0; i-- {
		if string(m.Headers[i].Key) == key {
			return string(m.Headers[i].Value)
		}
	}
	return ""
}

type Handler func(ctx context.Context, m *sarama.ConsumerMessage) error

type Consumer struct {
	group    sarama.ConsumerGroup
	producer *Producer
	handler  Handler
	topics   []string
	cfg      config.Kafka
	log      *logrus.Entry
	done     chan struct{}
}

func NewConsumer(cfg config.Kafka, producer *Producer, handler Handler, log *logrus.Entry, topics ...string) (*Consumer, error) {
	sc, err := baseConfig(cfg)
	if err != nil {
		return nil, err
	}
	sc.Consumer.Offsets.Initial = sarama.OffsetOldest
	sc.Consumer.Offsets.AutoCommit.Enable = true
	sc.Consumer.Offsets.Retention = 7 * 24 * time.Hour
	sc.Consumer.Return.Errors = true

	group, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.ConsumerGroup, sc)
	if err != nil {
		return nil, errors.Wrap(err, "kafka: new consumer group")
	}
	return &Consumer{
		group: group, producer: producer, handler: handler, topics: topics, cfg: cfg, log: log, done: make(chan struct{}),
	}, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	defer close(c.done)
	go func() {
		for err := range c.group.Errors() {
			c.log.WithContext(ctx).WithError(err).Error("kafka consumer error")
		}
	}()
	for {
		if err := c.group.Consume(ctx, c.topics, c); err != nil {
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				return nil
			}
			c.log.WithContext(ctx).WithError(err).Error("kafka consume failed")
			select {
			case <-ctx.Done():
			case <-time.After(c.cfg.RetryInitial):
			}
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (c *Consumer) Setup(sarama.ConsumerGroupSession) error { return nil }

func (c *Consumer) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	for {
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			if err := c.handleWithRetry(ctx, m); err != nil {
				if ctx.Err() != nil || !c.deadLetter(ctx, m, err) {
					return nil
				}
			}
			session.MarkMessage(m, "")
		}
	}
}

func (c *Consumer) handleWithRetry(ctx context.Context, m *sarama.ConsumerMessage) error {
	backoff := c.cfg.RetryInitial
	deadline := time.Now().Add(c.cfg.RetryMaxElapsed)
	for attempt := 1; ; attempt++ {
		err := c.safeHandle(ctx, m)
		if err == nil {
			return nil
		}
		if time.Now().Add(backoff).After(deadline) || ctx.Err() != nil {
			return err
		}
		c.log.WithContext(ctx).WithFields(logrus.Fields{
			"attempt": attempt, "topic": m.Topic, "partition": m.Partition, "offset": m.Offset, "key": string(m.Key),
		}).WithError(err).Warn("kafka retry")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.RetryMax)
	}
}

func (c *Consumer) safeHandle(ctx context.Context, m *sarama.ConsumerMessage) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = errors.Errorf("handler panic: %v", rec)
		}
	}()
	return c.handler(ctx, m)
}

func (c *Consumer) deadLetter(ctx context.Context, m *sarama.ConsumerMessage, cause error) bool {
	c.log.WithContext(ctx).WithFields(logrus.Fields{
		"topic": m.Topic, "partition": m.Partition, "offset": m.Offset, "key": string(m.Key), "dlt": c.cfg.DeadLetterEnabled,
	}).WithError(cause).Error("kafka record exhausted retries")
	if !c.cfg.DeadLetterEnabled {
		return true
	}
	headers := make([]sarama.RecordHeader, 0, len(m.Headers)+4)
	for _, h := range m.Headers {
		headers = append(headers, *h)
	}
	headers = append(headers,
		sarama.RecordHeader{Key: []byte("dlt-original-topic"), Value: []byte(m.Topic)},
		sarama.RecordHeader{Key: []byte("dlt-original-partition"), Value: fmt.Appendf(nil, "%d", m.Partition)},
		sarama.RecordHeader{Key: []byte("dlt-original-offset"), Value: fmt.Appendf(nil, "%d", m.Offset)},
		sarama.RecordHeader{Key: []byte("dlt-exception-message"), Value: []byte(cause.Error())},
	)
	dlt := &sarama.ProducerMessage{
		Topic: m.Topic + DLTSuffix, Key: sarama.ByteEncoder(m.Key), Value: sarama.ByteEncoder(m.Value), Headers: headers,
	}

	backoff := c.cfg.RetryInitial
	for {
		err := c.producer.Send(ctx, dlt)
		if err == nil {
			return true
		}
		c.log.WithContext(ctx).WithError(err).Error("kafka publish to DLT failed")
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.RetryMax)
	}
}

func (c *Consumer) Close(ctx context.Context) {
	closed := make(chan error, 1)
	go func() { closed <- c.group.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			c.log.WithContext(ctx).WithError(err).Warn("kafka consumer close failed")
		}
	case <-ctx.Done():
		c.log.WithContext(ctx).Warn("kafka consumer close timed out")
		return
	}
	select {
	case <-c.done:
	case <-ctx.Done():
		c.log.WithContext(ctx).Warn("kafka consumer did not stop in time")
	}
}
