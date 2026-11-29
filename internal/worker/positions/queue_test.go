package positions

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

type fakeMetrics struct {
	mu        sync.Mutex
	results   map[string]int
	deltas    map[string]int64
	durations map[string]time.Duration
	notify    chan string
}

func newFakeMetrics() *fakeMetrics {
	return &fakeMetrics{
		results: make(map[string]int), deltas: make(map[string]int64),
		durations: make(map[string]time.Duration), notify: make(chan string, 128),
	}
}

func (f *fakeMetrics) StaleCheck(_ context.Context, result string) {
	f.mu.Lock()
	f.results[result]++
	f.mu.Unlock()
	select {
	case f.notify <- result:
	default:
	}
}

func (f *fakeMetrics) QueueSizeAdd(_ context.Context, delta int64) {
	f.addDelta("queue", delta)
}

func (f *fakeMetrics) WorkersActiveAdd(_ context.Context, delta int64) {
	f.addDelta("workers", delta)
}

func (f *fakeMetrics) PushRequest(_ context.Context, result string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.results[result]++
}

func (f *fakeMetrics) PushDuration(_ context.Context, duration time.Duration, result string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.durations[result] = duration
}

func (f *fakeMetrics) addDelta(name string, delta int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deltas[name] += delta
}

func (f *fakeMetrics) count(result string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.results[result]
}

func TestQueueDeduplicatesUntilRemoved(t *testing.T) {
	metrics := newFakeMetrics()
	queue := NewQueue(2, metrics, nil)
	job := Job{TripID: uuid.New(), DriverID: uuid.New()}

	if got := queue.TryAdd(context.Background(), job); got != ResultQueued {
		t.Fatalf("first add = %s", got)
	}
	if got := queue.TryAdd(context.Background(), job); got != ResultDuplicate {
		t.Fatalf("duplicate add = %s", got)
	}
	if _, ok := queue.Take(context.Background()); !ok {
		t.Fatal("expected queued job")
	}
	if got := queue.TryAdd(context.Background(), job); got != ResultDuplicate {
		t.Fatalf("add while active = %s", got)
	}
	queue.Remove(job.TripID)
	if got := queue.TryAdd(context.Background(), job); got != ResultQueued {
		t.Fatalf("add after remove = %s", got)
	}
	if metrics.count(ResultQueued) != 2 || metrics.count(ResultDuplicate) != 2 {
		t.Fatalf("metrics = %+v", metrics.results)
	}
	if metrics.deltas["queue"] != 1 {
		t.Fatalf("queue size delta = %d, want 1", metrics.deltas["queue"])
	}
}

func TestQueueCancelMakesJobStale(t *testing.T) {
	queue := NewQueue(1, newFakeMetrics(), nil)
	job := Job{TripID: uuid.New(), DriverID: uuid.New()}

	queue.TryAdd(context.Background(), job)
	if !queue.Active(job.TripID) {
		t.Fatal("trip must be active before cancellation")
	}
	queue.Remove(job.TripID)
	if queue.Active(job.TripID) {
		t.Fatal("trip must be inactive after cancellation")
	}
	got, ok := queue.Take(context.Background())
	if !ok || got.TripID != job.TripID {
		t.Fatalf("take = %+v, %v", got, ok)
	}
}

func TestQueueDropWhenFull(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := newFakeMetrics()
	queue := NewQueue(1, metrics, logger)

	queue.TryAdd(context.Background(), Job{TripID: uuid.New()})
	if got := queue.TryAdd(context.Background(), Job{TripID: uuid.New()}); got != ResultDropped {
		t.Fatalf("second add = %s", got)
	}
	if metrics.count(ResultDropped) != 1 {
		t.Fatalf("dropped = %d", metrics.count(ResultDropped))
	}
	if !bytes.Contains(logs.Bytes(), []byte("position queue is full")) {
		t.Fatalf("warning was not logged: %s", logs.String())
	}
}

func TestQueueCloseStopsTake(t *testing.T) {
	queue := NewQueue(1, newFakeMetrics(), nil)
	job := Job{TripID: uuid.New()}
	queue.TryAdd(context.Background(), job)
	queue.Close()

	if got, ok := queue.Take(context.Background()); !ok || got.TripID != job.TripID {
		t.Fatalf("buffered job = %+v, %v", got, ok)
	}
	if _, ok := queue.Take(context.Background()); ok {
		t.Fatal("closed queue must not return jobs")
	}
}

func TestQueueConcurrentAdd(t *testing.T) {
	metrics := newFakeMetrics()
	queue := NewQueue(64, metrics, nil)
	const total = 50
	var wg sync.WaitGroup
	for range total {
		wg.Add(1)
		go func() {
			defer wg.Done()
			queue.TryAdd(context.Background(), Job{TripID: uuid.New()})
		}()
	}
	wg.Wait()

	if metrics.count(ResultQueued) != total || metrics.count(ResultDuplicate) != 0 {
		t.Fatalf("metrics = %+v", metrics.results)
	}
}
