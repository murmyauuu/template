//go:build integration

package tripcommands

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestKafkaDLQThenCreatesTrip(t *testing.T) {
	brokers, topic := os.Getenv("TRIPGO_TEST_KAFKA_BROKERS"), os.Getenv("TRIPGO_TEST_KAFKA_DLQ_INPUT_TOPIC")
	dlqTopic, databaseURL := os.Getenv("TRIPGO_TEST_KAFKA_DLQ_TOPIC"), os.Getenv("DATABASE_URL")
	if brokers == "" || topic == "" || dlqTopic == "" || databaseURL == "" {
		t.Skip("нужны два тестовых топика Kafka, адрес брокера и DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	addresses := strings.Split(brokers, ",")
	client, err := kgo.NewClient(kgo.SeedBrokers(addresses...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	readNewTestRecords(t, ctx, client, dlqTopic)
	group := testGroupAtEnd(t, ctx, client, topic)
	driverID := uuid.New()
	valid := commandRecord(topic, 0, 0, driverID, uuid.New())
	bad := &kgo.Record{Topic: topic, Partition: 0, Key: valid.Key, Value: []byte("{broken"), Headers: valid.Headers}
	duplicate := commandRecord(topic, 0, 0, driverID, uuid.Nil)
	duplicate.Value = valid.Value
	if err := client.ProduceSync(ctx, bad, valid, duplicate).FirstErr(); err != nil {
		t.Fatal(err)
	}
	admin := kadm.NewClient(client)
	if lag, err := groupLag(ctx, admin, topic, group); err != nil || lag != 3 {
		t.Fatalf("лаг до обработки = %d, ошибка = %v", lag, err)
	}
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	}()
	pool, usecase := integrationUsecase(t, ctx, databaseURL, driverID)
	consumer, err := New(addresses, topic, group, dlqTopic, usecase, slog.New(slog.DiscardHandler), provider.Meter("test"))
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

	checkDeadLetter(t, ctx, client, bad, "invalid_message")
	waitForConsumerMetrics(t, ctx, reader, admin, topic, group, bad.Offset+3)
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("поездок после битой команды и дубля = %d, ошибка = %v", count, err)
	}
}

func checkDeadLetter(t *testing.T, ctx context.Context, client *kgo.Client, original *kgo.Record, reason string) {
	t.Helper()
	fetch := client.PollRecords(ctx, 1)
	if err := fetch.Err(); err != nil {
		t.Fatal(err)
	}
	records := fetch.Records()
	if len(records) != 1 {
		t.Fatalf("ожидалась одна запись из DLQ, получено %d", len(records))
	}
	got := records[0]
	if string(got.Value) != string(original.Value) || string(got.Key) != string(original.Key) {
		t.Fatalf("DLQ изменил исходные данные: %v", got)
	}
	headers := make(map[string]string, len(got.Headers))
	for _, header := range got.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["dlq.original_topic"] != original.Topic || headers["dlq.original_partition"] != "0" ||
		headers["dlq.original_offset"] != strconv.FormatInt(original.Offset, 10) || headers["dlq.reason"] != reason ||
		headers["content-type"] != "application/json" || headers["dlq.error"] == "" {
		t.Fatalf("неверные заголовки DLQ: %v", headers)
	}
	if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
		t.Fatal(err)
	}
}

func waitForConsumerMetrics(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader, admin *kadm.Client, topic, group string, wantOffset int64) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		committed, err := admin.FetchOffsets(ctx, group)
		offset, ok := committed.Lookup(topic, 0)
		if err == nil && ok && offset.Err == nil && offset.At == wantOffset && consumerMetricsReady(ctx, reader) {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("группа не подтвердила offset %d или метрики не обновились: offset = %v, ошибка = %v", wantOffset, offset, err)
		}
	}
}

func consumerMetricsReady(ctx context.Context, reader *sdkmetric.ManualReader) bool {
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		return false
	}
	var zeroLag, publishDuration bool
	results := make(map[string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			switch points := instrument.Data.(type) {
			case metricdata.Histogram[float64]:
				if instrument.Name == "messaging.publish.duration" && instrument.Unit == "s" && len(points.DataPoints) == 1 {
					destination, _ := points.DataPoints[0].Attributes.Value("messaging.destination.name")
					publishDuration = points.DataPoints[0].Count == 1 && destination.AsString() == os.Getenv("TRIPGO_TEST_KAFKA_DLQ_TOPIC")
				}
			case metricdata.Gauge[int64]:
				if instrument.Name == "tripgo.consumer.lag" && len(points.DataPoints) == 1 {
					zeroLag = points.DataPoints[0].Value == 0
				}
			case metricdata.Sum[int64]:
				if instrument.Name == "tripgo.commands.consumed" {
					for _, point := range points.DataPoints {
						value, _ := point.Attributes.Value("result")
						results[value.AsString()] += point.Value
					}
				}
			}
		}
	}
	return zeroLag && publishDuration && results["ok"] == 1 && results["duplicate"] == 1 && results["dlq"] == 1
}
