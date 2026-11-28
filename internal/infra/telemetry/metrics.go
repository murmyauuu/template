package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/metric"
)

// TripMetrics — адаптер OTel-счётчиков к узким интерфейсам метрик usecase.
// Знания об именах инструментов и SDK остаются в инфраструктуре, а бизнес-логика
// зависит только от двух методов, которые легко подменить в тесте.
type TripMetrics struct {
	created   metric.Int64Counter
	completed metric.Int64Counter
}

func NewTripMetrics(meter metric.Meter) *TripMetrics {
	created, _ := meter.Int64Counter("tripgo.trips.created")
	completed, _ := meter.Int64Counter("tripgo.trips.completed")
	return &TripMetrics{created: created, completed: completed}
}

func (m *TripMetrics) TripCreated(ctx context.Context) {
	m.created.Add(ctx, 1)
}

func (m *TripMetrics) TripCompleted(ctx context.Context) {
	m.completed.Add(ctx, 1)
}
