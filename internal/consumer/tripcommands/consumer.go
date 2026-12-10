package tripcommands

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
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
	client   *kgo.Client
	create   tripCreator
	logger   *slog.Logger
	consumed metric.Int64Counter
}

func New(brokers []string, topic, group string, create tripCreator, logger *slog.Logger, meter metric.Meter) (*Consumer, error) {
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("создать счётчик обработанных команд: %w", err)
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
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
	return &Consumer{client: client, create: create, logger: logger, consumed: consumed}, nil
}

func (c *Consumer) Run(ctx, work context.Context) {
	defer c.Close()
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

func (c *Consumer) processRecord(ctx context.Context, client partitionClient, record *kgo.Record) error {
	cmd, err := decode(record)
	if err != nil {
		return err
	}
	out, err := c.create.Execute(ctx, cmd.ID, cmd.input())
	if err != nil {
		return err
	}
	result := "duplicate"
	if out.Fresh {
		result = "ok"
	}
	c.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	commitCtx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	if err := client.CommitRecords(commitCtx, record); err != nil {
		return fmt.Errorf("подтвердить offset: %w", err)
	}
	return nil
}
