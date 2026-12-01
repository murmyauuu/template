package telemetry

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type gaugeState struct {
	active        atomic.Int64
	queueSize     atomic.Int64
	workersActive atomic.Int64
}

// TripMetrics — адаптер инструментов телеметрии к узким интерфейсам сценариев.
// Имена инструментов и SDK остаются в инфраструктуре.
type TripMetrics struct {
	created      metric.Int64Counter
	completed    metric.Int64Counter
	positions    metric.Int64Counter
	staleChecks  metric.Int64Counter
	pushRequests metric.Int64Counter
	pushDuration metric.Float64Histogram
	state        *gaugeState
}

func NewTripMetrics(meter metric.Meter) *TripMetrics {
	created, _ := meter.Int64Counter("tripgo.trips.created")
	completed, _ := meter.Int64Counter("tripgo.trips.completed")
	positions, _ := meter.Int64Counter("tripgo.positions.saved")
	staleChecks, _ := meter.Int64Counter("tripgo.stale_checks",
		metric.WithDescription("What the scanner did with a stale trip on this tick."),
	)
	pushRequests, _ := meter.Int64Counter("tripgo.position_requests",
		metric.WithDescription("Result of a position request sent to push service."),
	)
	pushDuration, _ := meter.Float64Histogram("tripgo.position_requests.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of a position request."),
	)

	state := &gaugeState{}
	_, _ = meter.Int64ObservableGauge("tripgo.trips.active",
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(state.active.Load())
			return nil
		}),
	)
	_, _ = meter.Int64ObservableGauge("tripgo.position_requests.queue.size",
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(state.queueSize.Load())
			return nil
		}),
	)
	_, _ = meter.Int64ObservableGauge("tripgo.position_requests.workers.active",
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			observer.Observe(state.workersActive.Load())
			return nil
		}),
	)

	return &TripMetrics{
		created: created, completed: completed, positions: positions,
		staleChecks: staleChecks, pushRequests: pushRequests,
		pushDuration: pushDuration, state: state,
	}
}

func (m *TripMetrics) TripCreated(ctx context.Context) {
	m.created.Add(ctx, 1)
}

func (m *TripMetrics) TripCompleted(ctx context.Context) {
	m.completed.Add(ctx, 1)
}

func (m *TripMetrics) TripActivated(context.Context) {
	m.state.active.Add(1)
}

func (m *TripMetrics) TripDeactivated(context.Context) {
	m.state.active.Add(-1)
}

func (m *TripMetrics) PositionSaved(ctx context.Context) {
	m.positions.Add(ctx, 1)
}

func (m *TripMetrics) StaleCheck(ctx context.Context, result string) {
	m.staleChecks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) QueueSizeAdd(_ context.Context, delta int64) {
	m.state.queueSize.Add(delta)
}

func (m *TripMetrics) PushRequest(ctx context.Context, result string) {
	m.pushRequests.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) PushDuration(ctx context.Context, duration time.Duration, result string) {
	m.pushDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(attribute.String("result", result)))
}

func (m *TripMetrics) WorkersActiveAdd(_ context.Context, delta int64) {
	m.state.workersActive.Add(delta)
}
