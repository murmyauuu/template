//go:build integration

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
	repository "github.com/murmyauuu/template/internal/repository/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

type integrationMetrics struct{}

func (integrationMetrics) TripCreated(context.Context)   {}
func (integrationMetrics) TripActivated(context.Context) {}

func TestKafkaCommandCreatesExactlyOneTrip(t *testing.T) {
	brokers, topic := os.Getenv("TRIPGO_TEST_KAFKA_BROKERS"), os.Getenv("TRIPGO_TEST_KAFKA_TOPIC")
	databaseURL := os.Getenv("DATABASE_URL")
	if brokers == "" || topic == "" || databaseURL == "" {
		t.Skip("нужны тестовые Kafka broker/topic и DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	driverID, commandID := uuid.New(), uuid.New()
	pool, usecase := integrationUsecase(t, ctx, databaseURL, driverID)
	replies := make(chan create.Output, 2)
	handler := creatorFunc(func(ctx context.Context, id uuid.UUID, in create.Input) (create.Output, error) {
		if id != commandID {
			return create.Output{}, errors.New("в тестовом топике есть посторонняя команда")
		}
		out, err := usecase.Execute(ctx, id, in)
		if err == nil {
			replies <- out
		}
		return out, err
	})
	addresses := strings.Split(brokers, ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(addresses...), kgo.RecordDeliveryTimeout(5*time.Second), kgo.DisableIdempotentWrite())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	group := testGroupAtEnd(t, ctx, client, topic)
	consumer, err := New(addresses, topic, group, topic+".dlq", handler,
		slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(runCtx, ctx)
	}()
	defer func() {
		stop()
		select {
		case <-done:
		case <-time.After(8 * time.Second):
			t.Error("consumer не остановился")
		}
	}()
	record := commandRecord(topic, 0, 0, driverID, commandID)
	for range 2 {
		copy := *record
		if err := client.ProduceSync(ctx, &copy).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for _, fresh := range []bool{true, false} {
		select {
		case out := <-replies:
			if out.Fresh != fresh {
				t.Fatalf("Fresh = %t, ожидалось %t", out.Fresh, fresh)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("поездок = %d, ошибка = %v", count, err)
	}
}

func integrationUsecase(t *testing.T, ctx context.Context, databaseURL string, driverID uuid.UUID) (*pgxpool.Pool, *create.CommandUsecase) {
	t.Helper()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id = $1", driverID); err != nil {
			t.Error(err)
		}
	})
	tx := transaction.NewTxManager(pool, 5*time.Second)
	repo := repository.NewRepository(pool, 5*time.Second)
	history := repository.NewHistoryRepository(pool, 5*time.Second)
	return pool, create.NewCommandUsecase(create.New(repo, tx, history, nil, 0, integrationMetrics{}, nil), repo)
}
