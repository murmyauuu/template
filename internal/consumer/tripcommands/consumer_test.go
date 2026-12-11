package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

type creatorFunc func(context.Context, uuid.UUID, create.Input) (create.Output, error)

func (f creatorFunc) Execute(ctx context.Context, id uuid.UUID, in create.Input) (create.Output, error) {
	return f(ctx, id, in)
}

type partitionStub struct {
	mu        sync.Mutex
	committed []*kgo.Record
	paused    []int32
	offsets   map[string]map[int32]kgo.EpochOffset
}

func (s *partitionStub) CommitRecords(_ context.Context, records ...*kgo.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = append(s.committed, records...)
	return nil
}

func (s *partitionStub) PauseFetchPartitions(partitions map[string][]int32) map[string][]int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ids := range partitions {
		s.paused = append(s.paused, ids...)
	}
	return partitions
}

func (s *partitionStub) SetOffsets(offsets map[string]map[int32]kgo.EpochOffset) {
	s.offsets = offsets
}

func TestProcessFetchesCommitsSuccessAndDuplicateWithFailedPartitionPaused(t *testing.T) {
	consumed, err := noop.NewMeterProvider().Meter("test").Int64Counter("test")
	if err != nil {
		t.Fatal(err)
	}
	driver := uuid.New()
	first, failed, later, duplicate := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	client := &partitionStub{}
	c := Consumer{logger: slog.New(slog.DiscardHandler), consumed: consumed}
	c.publishDLQ = func(context.Context, *kgo.Record) error { return errors.New("DLQ недоступен") }
	c.create = creatorFunc(func(_ context.Context, id uuid.UUID, in create.Input) (create.Output, error) {
		if in.DriverId != driver || in.Price != 150 {
			t.Errorf("неверный вход сценария: %+v", in)
		}
		switch id {
		case first:
			return create.Output{Fresh: true}, nil
		case failed:
			return create.Output{}, errors.New("ошибка БД")
		case duplicate:
			return create.Output{Fresh: false}, nil
		default:
			t.Errorf("обработана запись после ошибки в той же партиции: %s", id)
			return create.Output{}, errors.New("неожиданная команда")
		}
	})
	topic := "trip.commands.v1"
	c.processFetches(context.Background(), context.Background(), client, kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic: topic, Partitions: []kgo.FetchPartition{
			{Partition: 0, Records: []*kgo.Record{
				commandRecord(topic, 0, 0, driver, first), commandRecord(topic, 0, 1, driver, failed),
				commandRecord(topic, 0, 2, driver, later),
			}},
			{Partition: 1, Records: []*kgo.Record{commandRecord(topic, 1, 0, driver, duplicate)}},
		},
	}}}})
	if len(client.paused) != 1 || client.paused[0] != 0 {
		t.Fatalf("приостановлены партиции %v, ожидалась только 0", client.paused)
	}
	if offsets := client.offsets[topic]; len(offsets) != 1 || offsets[0].Offset != 1 {
		t.Fatalf("курсор должен вернуться к первой неподтверждённой команде: %v", offsets)
	}
	committed := map[int32]int64{}
	for _, record := range client.committed {
		committed[record.Partition] = record.Offset
	}
	if len(client.committed) != 2 || len(committed) != 2 || committed[0] != 0 || committed[1] != 0 {
		t.Fatalf("подтверждены %v", client.committed)
	}
}

func commandRecord(topic string, partition int32, offset int64, driver, commandID uuid.UUID) *kgo.Record {
	body := fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,
		"start_point":{"latitude":55,"longitude":37},"end_point":{"latitude":56,"longitude":38},
		"price":150,"issued_at":"2026-12-10T09:00:00Z","future_field":true}`, commandID, uuid.New(), driver)
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(driver.String()),
		Value:     []byte(body),
		Headers:   []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
}

func TestDecodeRejectsInvalidCommand(t *testing.T) {
	record := commandRecord("trip.commands.v1", 0, 0, uuid.New(), uuid.New())
	record.Key = []byte(uuid.NewString())
	if _, err := decode(record); err == nil {
		t.Fatal("принята команда с неверным ключом")
	}
	record.Value = []byte(`{"command_id":null`)
	if _, err := decode(record); err == nil {
		t.Fatal("принят некорректный JSON")
	}
}
