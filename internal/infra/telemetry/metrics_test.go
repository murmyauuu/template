package telemetry

import (
	"context"
	"testing"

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
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) == 0 {
				t.Fatalf("unexpected metric data: %T", m.Data)
			}
			return sum.DataPoints[0].Value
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

func TestPositionSavedCounter(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	metrics := NewTripMetrics(meter)

	metrics.PositionSaved(context.Background())
	if got := counterValue(t, reader, "tripgo.positions.saved"); got != 1 {
		t.Fatalf("positions.saved = %d, want 1", got)
	}
}
