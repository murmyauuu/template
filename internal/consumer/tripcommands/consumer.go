package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const (
	maxPollRecords = 4
	commitTimeout  = 2 * time.Second
)

type partitionClient interface {
	CommitRecords(context.Context, ...*kgo.Record) error
	PauseFetchPartitions(map[string][]int32) map[string][]int32
}

type Consumer struct {
	client                 *kgo.Client
	create                 tripCreator
	logger                 *slog.Logger
	consumed               metric.Int64Counter
	topic, group, dlqTopic string
	publishDLQ             func(context.Context, *kgo.Record) error
	lag                    atomic.Int64
	lagRegistration        metric.Registration
}

func New(brokers []string, topic, group, dlqTopic string, create tripCreator, logger *slog.Logger, meter metric.Meter) (*Consumer, error) {
	if dlqTopic == "" || dlqTopic == topic {
		return nil, errors.New("топик DLQ должен отличаться от топика команд")
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("создать счётчик обработанных команд: %w", err)
	}
	dlqDuration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("создать гистограмму отправки в DLQ: %w", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.DisableIdempotentWrite(), kgo.RecordRetries(0), kgo.RecordDeliveryTimeout(dlqTimeout), kgo.ProduceRequestTimeout(dlqTimeout),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsRevoked(func(_ context.Context, client *kgo.Client, revoked map[string][]int32) {
			client.ResumeFetchPartitions(revoked)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, client *kgo.Client, lost map[string][]int32) {
			client.ResumeFetchPartitions(lost)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("создать клиент Kafka consumer: %w", err)
	}
	destination := metric.WithAttributes(attribute.String("messaging.destination.name", dlqTopic))
	c := &Consumer{
		client: client, create: create, logger: logger, consumed: consumed, topic: topic, group: group, dlqTopic: dlqTopic,
		publishDLQ: func(ctx context.Context, record *kgo.Record) error {
			start := time.Now()
			err := sendDLQ(ctx, client, record)
			dlqDuration.Record(ctx, time.Since(start).Seconds(), destination)
			return err
		},
	}
	c.lagRegistration, err = c.registerLag(meter)
	if err != nil {
		client.CloseAllowingRebalance()
		return nil, fmt.Errorf("зарегистрировать измерение лага: %w", err)
	}
	return c, nil
}

func (c *Consumer) Run(ctx, work context.Context) {
	defer c.Close()
	samplerCtx, stopSampler := context.WithCancel(ctx)
	var sampler sync.WaitGroup
	sampler.Go(func() { c.sampleLag(samplerCtx) })
	defer func() {
		stopSampler()
		sampler.Wait()
	}()
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, maxPollRecords)
		if fetches.IsClientClosed() {
			return
		}
		if ctx.Err() == nil {
			for _, failure := range fetches.Errors() {
				c.logger.ErrorContext(ctx, "ошибка чтения Kafka", "topic", failure.Topic, "partition", failure.Partition, "error", failure.Err)
			}
		}
		c.processFetches(ctx, work, c.client, fetches)
		c.client.AllowRebalance()
	}
}

func (c *Consumer) Close() {
	if err := c.lagRegistration.Unregister(); err != nil {
		c.logger.Warn("ошибка отключения метрики лага Kafka", "error", err)
	}
	c.client.CloseAllowingRebalance()
}

func (c *Consumer) processFetches(ctx, work context.Context, client partitionClient, fetches kgo.Fetches) {
	// Клиент подписан на один топик, поэтому номера партиций уникальны.
	partitions := make(map[int32]kgo.FetchTopicPartition)
	fetches.EachPartition(func(part kgo.FetchTopicPartition) {
		if len(part.Records) == 0 {
			return
		}
		if previous, ok := partitions[part.Partition]; ok {
			part.Records = append(previous.Records, part.Records...)
		}
		partitions[part.Partition] = part
	})
	var workers sync.WaitGroup
	for _, part := range partitions {
		workers.Go(func() { c.processPartition(ctx, work, client, part) })
	}
	workers.Wait()
}

func (c *Consumer) processPartition(ctx, work context.Context, client partitionClient, part kgo.FetchTopicPartition) {
	for _, record := range part.Records {
		if ctx.Err() != nil {
			return
		}
		if err := c.processRecord(work, client, record); err != nil {
			c.logger.ErrorContext(work, "ошибка обработки команды Kafka", "topic", part.Topic, "partition", part.Partition, "offset", record.Offset, "error", err)
			client.PauseFetchPartitions(map[string][]int32{part.Topic: {part.Partition}})
			return
		}
	}
}

func (c *Consumer) processRecord(ctx context.Context, client partitionClient, record *kgo.Record) (err error) {
	ctx, span := startConsumeSpan(ctx, otel.Tracer("trip-service/kafka"), record)
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "ошибка обработки команды")
		}
		span.End()
	}()
	result, err := c.handle(ctx, record)
	if err != nil {
		return err
	}
	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, record); err != nil {
		return fmt.Errorf("подтвердить offset: %w", err)
	}
	return nil
}

func (c *Consumer) handle(ctx context.Context, record *kgo.Record) (string, error) {
	cmd, err := decode(record)
	if err != nil {
		return c.deadLetter(ctx, record, "invalid_message", err)
	}
	out, err := c.create.Execute(ctx, cmd.ID, cmd.input())
	if err != nil {
		return c.deadLetter(ctx, record, "processing_error", err)
	}
	if out.Fresh {
		return "ok", nil
	}
	return "duplicate", nil
}

func (c *Consumer) deadLetter(ctx context.Context, record *kgo.Record, reason string, cause error) (string, error) {
	if ctx.Err() != nil {
		return "", errors.Join(cause, ctx.Err())
	}
	if err := c.publishDLQ(ctx, dlqRecord(c.dlqTopic, record, reason, cause)); err != nil {
		return "", errors.Join(cause, fmt.Errorf("отправить в DLQ: %w", err))
	}
	c.logger.ErrorContext(ctx, "команда отправлена в DLQ", "topic", record.Topic, "partition", record.Partition,
		"offset", record.Offset, "dlq_topic", c.dlqTopic, "reason", reason, "error", cause)
	trace.SpanFromContext(ctx).AddEvent("команда отправлена в DLQ", trace.WithAttributes(attribute.String("dlq.reason", reason)))
	return "dlq", nil
}
