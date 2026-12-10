package tripcommands

import (
	"context"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const dlqTimeout = 2 * time.Second

func dlqRecord(topic string, original *kgo.Record, reason string, cause error) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(original.Headers)+6)
	headers = append(headers, original.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(original.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: strconv.AppendInt(nil, int64(original.Partition), 10)},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: strconv.AppendInt(nil, original.Offset, 10)},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: time.Now().UTC().AppendFormat(nil, time.RFC3339Nano)},
	)
	return &kgo.Record{Topic: topic, Key: original.Key, Value: original.Value, Headers: headers}
}

func sendDLQ(ctx context.Context, client *kgo.Client, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, dlqTimeout)
	defer cancel()
	ack := make(chan error, 1)
	client.TryProduce(ctx, record, func(_ *kgo.Record, err error) { ack <- err })
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
