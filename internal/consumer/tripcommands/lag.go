package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/metric"
)

const lagInterval = 5 * time.Second

func (c *Consumer) registerLag(meter metric.Meter) (metric.Registration, error) {
	c.lag.Store(-1)
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		if lag := c.lag.Load(); lag >= 0 {
			observer.ObserveInt64(gauge, lag)
		}
		return nil
	}, gauge)
}

func (c *Consumer) sampleLag(ctx context.Context) {
	ticker := time.NewTicker(lagInterval)
	defer ticker.Stop()
	admin := kadm.NewClient(c.client)
	for {
		readCtx, cancel := context.WithTimeout(ctx, commitTimeout)
		lag, err := groupLag(readCtx, admin, c.topic, c.group)
		cancel()
		if err == nil {
			c.lag.Store(lag)
		} else if ctx.Err() == nil {
			c.lag.Store(-1)
			c.logger.WarnContext(ctx, "не удалось измерить лаг Kafka", "group", c.group, "topic", c.topic, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func groupLag(ctx context.Context, admin *kadm.Client, topic, group string) (int64, error) {
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	committed, err := admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, err
	}
	if len(ends[topic]) == 0 {
		return 0, fmt.Errorf("нет offset для топика %s", topic)
	}
	var total int64
	for partition, end := range ends[topic] {
		start, ok := starts.Lookup(topic, partition)
		if !ok || start.Offset < 0 || end.Offset < 0 || start.Err != nil || end.Err != nil {
			return 0, fmt.Errorf("нет начального или конечного offset партиции %d", partition)
		}
		offset := int64(-1)
		if got, ok := committed.Lookup(topic, partition); ok {
			if got.Err != nil {
				return 0, got.Err
			}
			offset = got.At
		}
		total += partitionLag(start.Offset, end.Offset, offset)
	}
	return total, nil
}

func partitionLag(start, end, committed int64) int64 {
	return max(0, end-max(start, committed))
}
