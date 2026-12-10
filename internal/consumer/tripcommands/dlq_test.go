package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
)

const testCommandsTopic = "commands"

func TestMalformedCommandCommitsAfterDLQ(t *testing.T) {
	counter, err := noop.NewMeterProvider().Meter("test").Int64Counter("test")
	if err != nil {
		t.Fatal(err)
	}
	source := &kgo.Record{
		Topic: testCommandsTopic, Partition: 2, Offset: 7, Key: []byte("driver"), Value: []byte("{broken"),
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
	client := &partitionStub{}
	c := &Consumer{logger: slog.New(slog.DiscardHandler), consumed: counter, dlqTopic: "commands.dlq"}
	failure := errors.New("брокер не принял DLQ")
	c.publishDLQ = func(context.Context, *kgo.Record) error { return failure }
	if err := c.processRecord(context.Background(), client, source); !errors.Is(err, failure) || len(client.committed) != 0 {
		t.Fatalf("ошибка = %v, подтверждения = %v", err, client.committed)
	}
	c.publishDLQ = func(_ context.Context, dlq *kgo.Record) error {
		if len(client.committed) != 0 {
			t.Fatal("offset подтверждён до записи в DLQ")
		}
		if dlq.Topic != "commands.dlq" || string(dlq.Key) != string(source.Key) || string(dlq.Value) != string(source.Value) ||
			!reflect.DeepEqual(dlq.Headers[:len(source.Headers)], source.Headers) {
			t.Fatalf("получена изменённая запись DLQ: %v", dlq)
		}
		if !slices.ContainsFunc(dlq.Headers, func(h kgo.RecordHeader) bool {
			return h.Key == "dlq.reason" && string(h.Value) == "invalid_message"
		}) {
			t.Fatalf("ожидалась ошибка формата: %v", dlq.Headers)
		}
		return nil
	}
	if err := c.processRecord(context.Background(), client, source); err != nil {
		t.Fatal(err)
	}
	if len(client.committed) != 1 || client.committed[0] != source {
		t.Fatalf("подтверждения = %v, ожидался исходный offset", client.committed)
	}
}

func TestPartitionLag(t *testing.T) {
	for _, tt := range []struct {
		start, end, committed, want int64
	}{
		{10, 20, -1, 10},
		{10, 20, 2, 10},
		{10, 20, 15, 5},
		{10, 20, 22, 0},
	} {
		if got := partitionLag(tt.start, tt.end, tt.committed); got != tt.want {
			t.Errorf("lag(%d, %d, %d) = %d, ожидалось %d", tt.start, tt.end, tt.committed, got, tt.want)
		}
	}
}

func TestDLQRecordMetadata(t *testing.T) {
	driver := uuid.NewString()
	source := &kgo.Record{Topic: testCommandsTopic, Partition: 2, Offset: 7, Key: []byte(driver)}
	got := dlqRecord("commands.dlq", source, "processing_error", errors.New("ошибка БД"))
	want := map[string]string{
		"dlq.reason": "processing_error", "dlq.error": "ошибка БД", "dlq.original_topic": testCommandsTopic,
		"dlq.original_partition": "2", "dlq.original_offset": "7",
	}
	for _, h := range got.Headers {
		if text, ok := want[h.Key]; ok && string(h.Value) == text {
			delete(want, h.Key)
		}
	}
	if len(want) != 0 {
		t.Fatalf("не хватает заголовков %v", want)
	}
}
