package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type recordWriterFunc func(context.Context, *kgo.Record) error

func (f recordWriterFunc) TryProduce(ctx context.Context, record *kgo.Record, ack func(*kgo.Record, error)) {
	ack(record, f(ctx, record))
}

func (recordWriterFunc) Close() {}

func TestPublishTripCompletedRecord(t *testing.T) {
	const topic = "trip.events.v1"
	zone := time.FixedZone("UTC+3", 3*60*60)
	now := time.Date(2026, time.December, 10, 12, 0, 0, 0, zone)
	value := domaintrip.Trip{
		Id: uuid.New(), UserId: uuid.New(), DriverId: uuid.New(), Price: 125,
		StartedAt: now.Add(-time.Hour), FinishedAt: &now, Status: domaintrip.StatusCompleted,
	}
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() {
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	tracer := provider.Tracer("test")
	ctx, request := tracer.Start(context.Background(), "finish")
	defer request.End()
	stub := recordWriterFunc(func(ctx context.Context, record *kgo.Record) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("у публикации нет дедлайна")
		}
		if record.Topic != topic || string(record.Key) != value.Id.String() {
			t.Fatalf("топик = %q, ключ = %q", record.Topic, record.Key)
		}
		var event map[string]json.RawMessage
		if err := json.Unmarshal(record.Value, &event); err != nil {
			t.Fatal(err)
		}
		var eventID uuid.UUID
		if err := json.Unmarshal(event["event_id"], &eventID); err != nil || eventID == uuid.Nil {
			t.Fatalf("event_id = %s, ошибка = %v", eventID, err)
		}
		headers := make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			headers[header.Key] = string(header.Value)
		}
		if headers["event_id"] != eventID.String() || headers["event_type"] != "trip.completed" ||
			headers["content-type"] != "application/json" {
			t.Fatalf("заголовки = %v", headers)
		}
		fromHeader := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier(headers))
		published := trace.SpanContextFromContext(fromHeader)
		if !published.IsRemote() || published.TraceID() != request.SpanContext().TraceID() ||
			published.SpanID() != trace.SpanContextFromContext(ctx).SpanID() || published.SpanID() == request.SpanContext().SpanID() {
			t.Fatalf("traceparent не указывает на спан публикации: %s", headers["traceparent"])
		}
		checkBody(t, event, value)
		return nil
	})
	p, err := newProducer(stub, topic, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	p.tracer = tracer
	if err := p.PublishTripCompleted(ctx, value); err != nil {
		t.Fatal(err)
	}
	ended := spans.Ended()
	if len(ended) != 1 || ended[0].SpanKind() != trace.SpanKindProducer ||
		ended[0].Parent().SpanID() != request.SpanContext().SpanID() {
		t.Fatalf("не записан дочерний спан публикации: %v", ended)
	}
}

func TestProducerReportsUnavailableBroker(t *testing.T) {
	p, err := NewProducer([]string{"127.0.0.1:1"}, "trip.events.v1", noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	now := time.Now()
	err = p.PublishTripCompleted(ctx, domaintrip.Trip{Id: uuid.New(), StartedAt: now, FinishedAt: &now})
	if err == nil {
		t.Fatal("публикация без доступного брокера вернула успех")
	}
}

func checkBody(t *testing.T, body map[string]json.RawMessage, value domaintrip.Trip) {
	t.Helper()
	want := map[string]string{
		"event_type": `"trip.completed"`, "trip_id": `"` + value.Id.String() + `"`,
		"user_id": `"` + value.UserId.String() + `"`, "driver_id": `"` + value.DriverId.String() + `"`,
		"price": "125", "started_at": `"2026-12-10T08:00:00Z"`, "finished_at": `"2026-12-10T09:00:00Z"`,
	}
	for key, expected := range want {
		if string(body[key]) != expected {
			t.Errorf("%s = %s, ожидалось %s", key, body[key], expected)
		}
	}
	var occurredAt time.Time
	if err := json.Unmarshal(body["occurred_at"], &occurredAt); err != nil || occurredAt.IsZero() || occurredAt.Location() != time.UTC {
		t.Errorf("occurred_at = %s, ошибка = %v", body["occurred_at"], err)
	}
	if len(body) != len(want)+2 {
		t.Errorf("неожиданные поля: %v", body)
	}
}

func TestPublishTripCompletedPropagatesError(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		if err := mp.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	p, err := newProducer(recordWriterFunc(func(context.Context, *kgo.Record) error {
		return brokerErr
	}), "trip.events.v1", mp.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	err = p.PublishTripCompleted(ctx, domaintrip.Trip{Id: uuid.New(), StartedAt: now, FinishedAt: &now})
	if !errors.Is(err, brokerErr) {
		t.Fatalf("ошибка = %v, ожидалась %v", err, brokerErr)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	var counted bool
	for _, scope := range data.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			if instrument.Name != "tripgo.events.published" {
				continue
			}
			sum, ok := instrument.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) != 1 {
				t.Fatalf("счётчик = %v", instrument.Data)
			}
			point := sum.DataPoints[0]
			result, _ := point.Attributes.Value("result")
			eventType, _ := point.Attributes.Value("event_type")
			counted = point.Value == 1 && result.AsString() == "error" && eventType.AsString() == "trip.completed"
		}
	}
	if !counted {
		t.Fatalf("ошибка публикации не учтена: %v", data)
	}
}
