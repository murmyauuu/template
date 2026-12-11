package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestRPCError(t *testing.T) {
	tests := []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{domaintrip.ValidationError{Field: "limit", Reason: "отрицательное значение"}, codes.InvalidArgument},
		{domaintrip.ErrTripNotFound, codes.NotFound},
		{domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{errors.New("детали ошибки БД"), codes.Internal},
		{context.Canceled, codes.Internal},
		{context.DeadlineExceeded, codes.Internal},
		{status.Error(codes.Unavailable, "детали ошибки зависимости"), codes.Internal},
	}
	for _, tt := range tests {
		err := tt.err
		if err != nil {
			err = fmt.Errorf("операция: %w", err)
		}
		got := rpcError(context.Background(), tripv1.TripService_GetTrip_FullMethodName, err)
		if status.Code(got) != tt.code {
			t.Errorf("rpcError(%v) = %v, ожидался %s", err, got, tt.code)
		}
		if tt.code == codes.Internal && status.Convert(got).Message() != "internal server error" {
			t.Errorf("клиент получил детали внутренней ошибки: %v", got)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := rpcError(ctx, tripv1.TripService_GetTrip_FullMethodName, ctx.Err()); status.Code(got) != codes.Canceled {
		t.Errorf("отмена RPC: %v", got)
	}
	unimplemented := status.Error(codes.Unimplemented, "method not implemented")
	if got := rpcError(context.Background(), tripv1.TripService_WatchTripPositions_FullMethodName, unimplemented); got != unimplemented {
		t.Errorf("код Watch: %v", got)
	}
}

func TestObserveRecordsRecoveredRPC(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	t.Cleanup(func() {
		if err := errors.Join(mp.Shutdown(ctx), tp.Shutdown(ctx)); err != nil {
			t.Error(err)
		}
	})
	const method = "/tripgo.trip.v1.TripService/GetTrip"
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	duration, err := mp.Meter("test").Float64Histogram("rpc.server.duration")
	if err != nil {
		t.Fatal(err)
	}
	i := instrumentation{
		logger: slog.New(slog.DiscardHandler), duration: duration, tracer: tp.Tracer("test"),
		propagator: propagation.TraceContext{},
	}
	incoming := metadata.NewIncomingContext(ctx, metadata.Pairs("traceparent", "00-"+traceID+"-00f067aa0ba902b7-01"))
	err = i.observe(incoming, method, func(context.Context) error { panic("проверка recover") })
	if status.Code(err) != codes.Internal {
		t.Fatalf("ожидался INTERNAL, получен %v", err)
	}
	got := spans.Ended()
	if len(got) != 1 || !got[0].Parent().IsRemote() || got[0].SpanContext().TraceID().String() != traceID {
		t.Fatalf("ожидался серверный спан в переданной трассе: %v", got)
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("метрики: %+v", data.ScopeMetrics)
	}
	histogram, ok := data.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
	if !ok || len(histogram.DataPoints) != 1 || histogram.DataPoints[0].Count != 1 {
		t.Fatalf("гистограмма: %+v", data.ScopeMetrics)
	}
	attrs := histogram.DataPoints[0].Attributes
	name, _ := attrs.Value("rpc.method")
	code, _ := attrs.Value("rpc.grpc.status_code")
	if name.AsString() != method || code.AsInt64() != int64(codes.Internal) {
		t.Fatalf("атрибуты гистограммы: %v", attrs)
	}
}
