package telemetry

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func activeValue(t *testing.T, reader sdkmetric.Reader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.trips.active" {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || len(gauge.DataPoints) == 0 {
				t.Fatalf("unexpected metric data: %T", m.Data)
			}
			return gauge.DataPoints[0].Value
		}
	}
	t.Fatal("metric tripgo.trips.active not registered")
	return 0
}

func TestTripActiveGauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics := NewTripMetrics(meter)
	ctx := context.Background()

	metrics.TripActivated(ctx)
	if got := activeValue(t, reader); got != 1 {
		t.Fatalf("after activation = %d, want 1", got)
	}

	metrics.TripDeactivated(ctx)
	if got := activeValue(t, reader); got != 0 {
		t.Fatalf("after deactivation = %d, want 0", got)
	}
}

func counterValue(t *testing.T, reader sdkmetric.Reader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) == 0 {
				t.Fatalf("unexpected metric data: %T", m.Data)
			}
			return sum.DataPoints[0].Value
		}
	}
	t.Fatalf("metric %s not registered", name)
	return 0
}

func TestQueueMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics := NewTripMetrics(meter)
	ctx := context.Background()

	metrics.StaleCheck(ctx, "queued")
	metrics.QueueSizeAdd(ctx, 1)
	if got := queueSizeValue(t, reader); got != 1 {
		t.Fatalf("queue size = %d, want 1", got)
	}
	metrics.QueueSizeAdd(ctx, -1)
	if got := queueSizeValue(t, reader); got != 0 {
		t.Fatalf("queue size = %d, want 0", got)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.stale_checks" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) != 1 {
				t.Fatalf("unexpected stale_checks data: %T", m.Data)
			}
			want := attribute.String("result", "queued")
			value, ok := sum.DataPoints[0].Attributes.Value(want.Key)
			if !ok || value != want.Value {
				t.Fatalf("attributes = %+v", sum.DataPoints[0].Attributes)
			}
			if sum.DataPoints[0].Value != 1 {
				t.Fatalf("stale_checks = %d, want 1", sum.DataPoints[0].Value)
			}
			return
		}
	}
	t.Fatal("metric tripgo.stale_checks not registered")
}

func queueSizeValue(t *testing.T, reader sdkmetric.Reader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.position_requests.queue.size" {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || len(gauge.DataPoints) == 0 {
				t.Fatalf("unexpected metric data: %T", m.Data)
			}
			return gauge.DataPoints[0].Value
		}
	}
	t.Fatal("metric tripgo.position_requests.queue.size not registered")
	return 0
}

func TestPushMetricsRegistered(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics := NewTripMetrics(meter)
	ctx := context.Background()

	metrics.PushRequest(ctx, "success")
	metrics.PushDuration(ctx, 10*time.Millisecond, "success")
	metrics.WorkersActiveAdd(ctx, 1)
	metrics.WorkersActiveAdd(ctx, -1)

	if got := counterValue(t, reader, "tripgo.position_requests"); got != 1 {
		t.Fatalf("push requests = %d, want 1", got)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	names := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names[m.Name] = true
		}
	}
	for _, name := range []string{"tripgo.position_requests.duration", "tripgo.position_requests.workers.active"} {
		if !names[name] {
			t.Fatalf("metric %s not registered", name)
		}
	}
}

func TestPositionSavedCounter(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics := NewTripMetrics(meter)

	metrics.PositionSaved(context.Background())
	if got := counterValue(t, reader, "tripgo.positions.saved"); got != 1 {
		t.Fatalf("positions.saved = %d, want 1", got)
	}
}
