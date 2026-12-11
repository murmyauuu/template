//go:build integration

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

func TestKafkaRecoversWhenDLQBecomesAvailable(t *testing.T) {
	brokers, topic := os.Getenv("TRIPGO_TEST_KAFKA_BROKERS"), os.Getenv("TRIPGO_TEST_KAFKA_DLQ_INPUT_TOPIC")
	databaseURL := os.Getenv("DATABASE_URL")
	if brokers == "" || topic == "" || databaseURL == "" {
		t.Skip("нужны тестовый топик команд, адрес брокера и DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	addresses := strings.Split(brokers, ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(addresses...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	group := testGroupAtEnd(t, ctx, client, topic)
	dlqTopic := "tripgo-recovery-dlq-" + uuid.NewString()
	dlqCreated := false
	t.Cleanup(func() {
		if dlqCreated {
			cleanup, finish := context.WithTimeout(context.Background(), 5*time.Second)
			defer finish()
			if _, err := admin.DeleteTopic(cleanup, dlqTopic); err != nil {
				t.Error(err)
			}
		}
	})
	driver, command, failed := uuid.New(), uuid.New(), uuid.New()
	pool, usecase := integrationUsecase(t, ctx, databaseURL, driver)
	valid := commandRecord(topic, 0, 0, driver, command)
	bad := commandRecord(topic, 0, 0, driver, failed)
	if err := client.ProduceSync(ctx, bad, valid).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var failedCalls atomic.Int32
	handler := creatorFunc(func(ctx context.Context, id uuid.UUID, in create.Input) (create.Output, error) {
		if id == failed && failedCalls.Add(1) == 1 {
			return create.Output{}, errors.New("временная ошибка БД")
		}
		return usecase.Execute(ctx, id, in)
	})
	consumer, err := New(addresses, topic, group, dlqTopic, handler,
		slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	attemptFailed := make(chan error, 1)
	publish := consumer.publishDLQ
	consumer.publishDLQ = func(ctx context.Context, record *kgo.Record) error {
		err := publish(ctx, record)
		if err != nil {
			select {
			case attemptFailed <- err:
			default:
			}
		}
		return err
	}
	startIntegrationConsumer(t, ctx, consumer)
	select {
	case err := <-attemptFailed:
		t.Logf("первая публикация в отсутствующий DLQ отклонена: %v", err)
	case <-ctx.Done():
		t.Fatal("Kafka не подтвердила ожидаемый сбой DLQ")
	}
	offsets, err := admin.FetchOffsets(ctx, group)
	offset, ok := offsets.Lookup(topic, 0)
	if err != nil || !ok || offset.Err != nil || offset.At != bad.Offset {
		t.Fatalf("offset сместился после ошибки DLQ: %v, ошибка %v", offset, err)
	}
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, dlqTopic); err != nil {
		t.Fatal(err)
	}
	dlqCreated = true
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{dlqTopic: {0: kgo.NewOffset().AtStart()}})
	checkDeadLetter(t, ctx, client, bad, "processing_error")
	awaitRecoveredOffset(t, ctx, admin, group, valid)
	if calls := failedCalls.Load(); calls != 1 {
		t.Fatalf("бизнес-операция для команды в DLQ вызвана %d раз", calls)
	}
	var stored bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", command).Scan(&stored); err != nil || !stored {
		t.Fatalf("следующая команда не сохранилась после появления DLQ: %v", err)
	}
}

func awaitRecoveredOffset(t *testing.T, ctx context.Context, admin *kadm.Client, group string, last *kgo.Record) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		offsets, err := admin.FetchOffsets(ctx, group)
		if offset, ok := offsets.Lookup(last.Topic, last.Partition); err == nil && ok && offset.Err == nil && offset.At == last.Offset+1 {
			t.Logf("тот же consumer подтвердил offset %d", offset.At)
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("offset %d не подтверждён: %v", last.Offset+1, err)
		case <-ticker.C:
		}
	}
}
