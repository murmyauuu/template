package tripcommands

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordOutcome struct {
	result string
	reason string
	cause  error
}

type pendingRecord struct {
	epoch   int32
	offset  int64
	outcome recordOutcome
}

func (c *Consumer) takeOutcome(record *kgo.Record) (recordOutcome, bool) {
	pending, exists := c.pending.LoadAndDelete(record.Partition)
	if !exists {
		return recordOutcome{}, false
	}
	saved := pending.(pendingRecord)
	if saved.epoch != record.LeaderEpoch || saved.offset != record.Offset {
		return recordOutcome{}, false
	}
	return saved.outcome, true
}

func (c *Consumer) releasePartitions(_ context.Context, client *kgo.Client, partitions map[string][]int32) {
	for _, id := range partitions[c.topic] {
		c.pending.Delete(id)
	}
	client.ResumeFetchPartitions(partitions)
}

func rewindFailedPartitions(client partitionClient, failures <-chan *kgo.Record) []int32 {
	if len(failures) == 0 {
		return nil
	}
	offsets := make(map[string]map[int32]kgo.EpochOffset)
	partitions := make([]int32, 0, len(failures))
	for record := range failures {
		if offsets[record.Topic] == nil {
			offsets[record.Topic] = make(map[int32]kgo.EpochOffset)
		}
		offsets[record.Topic][record.Partition] = kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
		partitions = append(partitions, record.Partition)
	}
	// Poll уже выдал следующие записи. Перематываем курсор в goroutine
	// чтения до AllowRebalance, пока подтверждено владение партициями.
	client.SetOffsets(offsets)
	return partitions
}

func (c *Consumer) pollContext(ctx context.Context, parked map[int32]time.Time) (context.Context, context.CancelFunc) {
	due, next := readyPartitions(parked, time.Now())
	if len(due) != 0 {
		c.client.ResumeFetchPartitions(map[string][]int32{c.topic: due})
	}
	if next.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, next)
}

func readyPartitions(parked map[int32]time.Time, now time.Time) ([]int32, time.Time) {
	var due []int32
	var next time.Time
	for partition, retryAt := range parked {
		if !retryAt.After(now) {
			due = append(due, partition)
			delete(parked, partition)
		} else if next.IsZero() || retryAt.Before(next) {
			next = retryAt
		}
	}
	return due, next
}
