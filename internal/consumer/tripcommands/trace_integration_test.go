//go:build integration

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/murmyauuu/template/internal/config"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	rpcserver "github.com/murmyauuu/template/internal/grpc/server"
	"github.com/murmyauuu/template/internal/infra/postgres"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
	repository "github.com/murmyauuu/template/internal/repository/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

func TestKafkaTraceAcrossGRPCAndPostgres(t *testing.T) {
	brokers, topic := os.Getenv("TRIPGO_TEST_KAFKA_BROKERS"), os.Getenv("TRIPGO_TEST_KAFKA_TRACE_TOPIC")
	databaseURL := os.Getenv("DATABASE_URL")
	if brokers == "" || topic == "" || databaseURL == "" {
		t.Skip("нужны тестовый Kafka-топик, адрес брокера и DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	tp, recorder := setupTraceTest(t, ctx, os.Getenv("TRIPGO_TEST_JAEGER_OTLP"))
	pool, err := postgres.Open(ctx, config.Database{URL: databaseURL, MaxConns: 4, ConnectTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	driver, command := uuid.New(), uuid.New()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id = $1", driver); err != nil {
			t.Error(err)
		}
	})
	tx := transaction.NewTxManager(pool, 5*time.Second)
	repo := repository.NewRepository(pool, 5*time.Second)
	history := repository.NewHistoryRepository(pool, 5*time.Second)
	handler := create.NewCommandUsecase(create.New(repo, tx, history, nil, 0, integrationMetrics{}, nil), repo)
	addresses := strings.Split(brokers, ",")
	producer, err := kgo.NewClient(kgo.SeedBrokers(addresses...), kgo.DisableIdempotentWrite(), kgo.RecordDeliveryTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	group := testGroupAtEnd(t, ctx, producer, topic)
	consumer, err := New(addresses, topic, group, topic+".dlq",
		handler, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	startIntegrationConsumer(t, ctx, consumer)
	client := traceClient(t, publishRPC{client: producer, record: commandRecord(topic, 0, 0, driver, command)})
	traceID := requestTrace(t, ctx, client)
	checkTraceChain(t, ctx, recorder, traceID, topic)
	var stored bool
	err = pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM processed_commands
			JOIN trips ON trips.id = processed_commands.trip_id
			WHERE command_id = $1 AND driver_id = $2
		)`, command, driver).Scan(&stored)
	if err != nil || !stored {
		t.Fatalf("поездка для команды %s не сохранилась: %v", command, err)
	}
	if err := tp.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("TRACE_ID=%s", traceID)
}

func setupTraceTest(t *testing.T, ctx context.Context, endpoint string) (*sdktrace.TracerProvider, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSpanProcessor(recorder),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", "tripgo-trace-test"))),
	}
	if endpoint != "" {
		exporter, err := otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint))
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, sdktrace.WithBatcher(exporter))
	}
	previous, previousPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		otel.SetTextMapPropagator(previousPropagator)
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tp.Shutdown(shutdown); err != nil {
			t.Error(err)
		}
	})
	return tp, recorder
}

func startIntegrationConsumer(t *testing.T, ctx context.Context, consumer *Consumer) {
	t.Helper()
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(run, ctx)
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
		case <-time.After(8 * time.Second):
			t.Error("consumer не остановился")
		}
	})
}

// Тестовый gRPC-отправитель моделирует сервис, который публикует команду поездки.
type publishRPC struct {
	tripv1.UnimplementedTripServiceServer
	client *kgo.Client
	record *kgo.Record
}

func (s publishRPC) GetTrip(ctx context.Context, _ *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	ctx, span := otel.Tracer("trace-fixture").Start(ctx, "publish "+s.record.Topic,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", s.record.Topic)))
	defer span.End()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	for key, value := range carrier {
		s.record.Headers = append(s.record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	if err := s.client.ProduceSync(ctx, s.record).FirstErr(); err != nil {
		return nil, err
	}
	return &tripv1.Trip{}, nil
}

func traceClient(t *testing.T, service tripv1.TripServiceServer) tripv1.TripServiceClient {
	t.Helper()
	srv, err := rpcserver.New(service, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///trace-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn)
}

func requestTrace(t *testing.T, ctx context.Context, client tripv1.TripServiceClient) trace.TraceID {
	t.Helper()
	ctx, span := otel.Tracer("trace-fixture").Start(ctx, "клиентский запрос")
	defer span.End()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	ctx = metadata.NewOutgoingContext(ctx, metadata.New(carrier))
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{}); err != nil {
		t.Fatal(err)
	}
	return span.SpanContext().TraceID()
}

func checkTraceChain(t *testing.T, ctx context.Context, recorder *tracetest.SpanRecorder, id trace.TraceID, topic string) {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		spans := recorder.Ended()
		rpc := findTraceSpan(spans, id, tripv1.TripService_GetTrip_FullMethodName)
		publish := findTraceSpan(spans, id, "publish "+topic)
		consume := findTraceSpan(spans, id, "consume "+topic)
		if rpc != nil && publish != nil && consume != nil &&
			publish.Parent().SpanID() == rpc.SpanContext().SpanID() && consume.Parent().SpanID() == publish.SpanContext().SpanID() &&
			containsTripInsert(spans, id, consume.SpanContext().SpanID()) {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("не найдена цепочка gRPC → publish → consume → PostgreSQL в трассе %s", id)
		}
	}
}

func findTraceSpan(spans []sdktrace.ReadOnlySpan, id trace.TraceID, name string) sdktrace.ReadOnlySpan {
	for _, span := range spans {
		if span.SpanContext().TraceID() == id && span.Name() == name {
			return span
		}
	}
	return nil
}

func containsTripInsert(spans []sdktrace.ReadOnlySpan, id trace.TraceID, parent trace.SpanID) bool {
	for _, span := range spans {
		if span.SpanContext().TraceID() != id || span.Parent().SpanID() != parent {
			continue
		}
		var insertsTrip, inserts bool
		for _, attr := range span.Attributes() {
			insertsTrip = insertsTrip || (attr.Key == "db.collection.name" && attr.Value.AsString() == "trips")
			inserts = inserts || (attr.Key == "db.operation.name" && strings.EqualFold(attr.Value.AsString(), "INSERT"))
		}
		if insertsTrip && inserts {
			return true
		}
	}
	return false
}
