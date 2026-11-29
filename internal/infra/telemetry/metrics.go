package telemetry

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// TripMetrics — адаптер OTel-счётчиков к узким интерфейсам метрик usecase.
// Знания об именах инструментов и SDK остаются в инфраструктуре, а бизнес-логика
// зависит только от двух методов, которые легко подменить в тесте.
type TripMetrics struct {
	created       metric.Int64Counter
	completed     metric.Int64Counter
	active        metric.Int64UpDownCounter
	positions     metric.Int64Counter
	staleChecks   metric.Int64Counter
	queueSize     metric.Int64UpDownCounter
	pushRequests  metric.Int64Counter
	pushDuration  metric.Float64Histogram
	workersActive metric.Int64UpDownCounter
}

func NewTripMetrics(meter metric.Meter) *TripMetrics {
	created, _ := meter.Int64Counter("tripgo.trips.created")
	completed, _ := meter.Int64Counter("tripgo.trips.completed")
	active, _ := meter.Int64UpDownCounter("tripgo.trips.active",
		metric.WithDescription("Number of trips currently in the active status."),
	)
	positions, _ := meter.Int64Counter("tripgo.positions.saved")
	staleChecks, _ := meter.Int64Counter("tripgo.stale_checks",
		metric.WithDescription("What the scanner did with a stale trip on this tick."),
	)
	queueSize, _ := meter.Int64UpDownCounter("tripgo.position_requests.queue.size",
		metric.WithDescription("Number of tasks waiting in the position queue."),
	)
	pushRequests, _ := meter.Int64Counter("tripgo.position_requests",
		metric.WithDescription("Result of a position request sent to push service."),
	)
	pushDuration, _ := meter.Float64Histogram("tripgo.position_requests.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of a position request."),
	)
	workersActive, _ := meter.Int64UpDownCounter("tripgo.position_requests.workers.active",
		metric.WithDescription("Number of workers currently processing tasks."),
	)
	return &TripMetrics{
		created: created, completed: completed, active: active,
		positions: positions, staleChecks: staleChecks, queueSize: queueSize,
		pushRequests: pushRequests, pushDuration: pushDuration, workersActive: workersActive,
	}
}

func (m *TripMetrics) TripCreated(ctx context.Context) {
	m.created.Add(ctx, 1)
}

func (m *TripMetrics) TripCompleted(ctx context.Context) {
	m.completed.Add(ctx, 1)
}

func (m *TripMetrics) TripActivated(ctx context.Context) {
	m.active.Add(ctx, 1)
}

func (m *TripMetrics) TripDeactivated(ctx context.Context) {
	m.active.Add(ctx, -1)
}

func (m *TripMetrics) PositionSaved(ctx context.Context) {
	m.positions.Add(ctx, 1)
}

func (m *TripMetrics) StaleCheck(ctx context.Context, result string) {
	m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) QueueSizeAdd(ctx context.Context, delta int64) {
	m.queueSize.Add(ctx, delta)
}

func (m *TripMetrics) PushRequest(ctx context.Context, result string) {
	m.pushRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) PushDuration(ctx context.Context, duration time.Duration, result string) {
	m.pushDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) WorkersActiveAdd(ctx context.Context, delta int64) {
	m.workersActive.Add(ctx, delta)
}
