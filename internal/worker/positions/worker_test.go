package positions

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

type fakeGateway struct {
	mu       sync.Mutex
	calls    int
	err      error
	driverID uuid.UUID
	tripID   uuid.UUID
}

func (f *fakeGateway) RequestPosition(_ context.Context, driverID, tripID uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.driverID, f.tripID = driverID, tripID
	return f.err
}

func (f *fakeGateway) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fakeTracer struct {
	mu     sync.Mutex
	link   Link
	result string
}

func (f *fakeTracer) Start(ctx context.Context, traceID, spanID string, flags byte, remote bool) (context.Context, func(string)) {
	f.mu.Lock()
	f.link = Link{TraceID: traceID, SpanID: spanID, TraceFlags: flags, IsRemote: remote}
	f.mu.Unlock()
	return ctx, func(result string) {
		f.mu.Lock()
		f.result = result
		f.mu.Unlock()
	}
}

func runPool(t *testing.T, ctx context.Context, queue *Queue, gateway PushGateway, metrics Metrics, tracer Tracer, count int) {
	t.Helper()
	pool := NewPool(queue, gateway, metrics, tracer, nil, count, time.Second)
	pool.Start(ctx)
	queue.Close()
	if err := pool.Stop(ctx); err != nil {
		t.Fatalf("stop pool: %v", err)
	}
}

func TestWorkerPoolSendsRequestWithSpanLink(t *testing.T) {
	metrics := newFakeMetrics()
	gateway := &fakeGateway{}
	tracer := &fakeTracer{}
	queue := NewQueue(2, metrics, nil)
	job := Job{
		TripID: uuid.New(), DriverID: uuid.New(),
		Link: Link{TraceID: "trace", SpanID: "span", TraceFlags: 1, IsRemote: true},
	}
	queue.TryAdd(context.Background(), job)

	runPool(t, context.Background(), queue, gateway, metrics, tracer, 1)

	if gateway.callCount() != 1 || gateway.driverID != job.DriverID || gateway.tripID != job.TripID {
		t.Fatalf("gateway calls = %d, ids = %s %s", gateway.callCount(), gateway.driverID, gateway.tripID)
	}
	if metrics.count(ResultSuccess) != 1 {
		t.Fatalf("metrics = %+v", metrics.results)
	}
	if _, recorded := metrics.durations[ResultSuccess]; !recorded {
		t.Fatalf("duration was not recorded: %+v", metrics.durations)
	}
	if tracer.link != job.Link || tracer.result != ResultSuccess {
		t.Fatalf("tracer = %+v, result = %s", tracer.link, tracer.result)
	}
	if metrics.deltas["workers"] != 0 {
		t.Fatalf("active workers delta = %d", metrics.deltas["workers"])
	}
}

func TestWorkerPoolDropsCancelledJob(t *testing.T) {
	metrics := newFakeMetrics()
	gateway := &fakeGateway{}
	queue := NewQueue(2, metrics, nil)
	job := Job{TripID: uuid.New(), DriverID: uuid.New()}
	queue.TryAdd(context.Background(), job)
	queue.Remove(job.TripID)

	runPool(t, context.Background(), queue, gateway, metrics, nil, 1)

	if gateway.callCount() != 0 || metrics.count(ResultCancelled) != 1 {
		t.Fatalf("calls = %d, metrics = %+v", gateway.callCount(), metrics.results)
	}
}

func TestWorkerPoolSurvivesGatewayError(t *testing.T) {
	metrics := newFakeMetrics()
	gateway := &fakeGateway{err: errors.New("push is down")}
	queue := NewQueue(2, metrics, nil)
	queue.TryAdd(context.Background(), Job{TripID: uuid.New(), DriverID: uuid.New()})

	runPool(t, context.Background(), queue, gateway, metrics, nil, 1)

	if metrics.count(ResultError) != 1 {
		t.Fatalf("metrics = %+v", metrics.results)
	}
	if _, recorded := metrics.durations[ResultError]; !recorded {
		t.Fatalf("duration was not recorded: %+v", metrics.durations)
	}
}

func TestWorkerPoolStopsOnCanceledContext(t *testing.T) {
	metrics := newFakeMetrics()
	queue := NewQueue(2, metrics, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	pool := NewPool(queue, &fakeGateway{}, metrics, nil, nil, 2, time.Second)
	pool.Start(ctx)
	if err := pool.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if metrics.deltas["workers"] != 0 {
		t.Fatalf("active workers delta = %d", metrics.deltas["workers"])
	}
}
