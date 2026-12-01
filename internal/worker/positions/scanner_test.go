package positions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type fakeTicker struct {
	ch      chan time.Time
	stopped chan struct{}
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time, 1), stopped: make(chan struct{})}
}

func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               { close(t.stopped) }

type fakeStaleRepo struct {
	trips      []domaintrip.StaleTrip
	err        error
	staleAfter time.Duration
	called     chan struct{}
}

func (r *fakeStaleRepo) StaleTrips(_ context.Context, staleAfter time.Duration) ([]domaintrip.StaleTrip, error) {
	r.staleAfter = staleAfter
	select {
	case r.called <- struct{}{}:
	default:
	}
	return r.trips, r.err
}

type fakeCheckTracer struct {
	link    Link
	results chan string
}

func (t *fakeCheckTracer) Start(ctx context.Context) (context.Context, func(string)) {
	return ctx, func(result string) {
		select {
		case t.results <- result:
		default:
		}
	}
}

func (t *fakeCheckTracer) Link(context.Context) Link { return t.link }

func waitForSignal(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for {
		select {
		case got := <-ch:
			if got == want {
				return
			}
		case <-ctx.Done():
			t.Fatalf("no %s signal", want)
		}
	}
}

func TestScannerEnqueuesTripsWithSpanLink(t *testing.T) {
	metrics := newFakeMetrics()
	queue := NewQueue(4, metrics, nil)
	link := Link{TraceID: "trace", SpanID: "span", TraceFlags: 1, IsRemote: true}
	trips := []domaintrip.StaleTrip{
		{Id: uuid.New(), DriverId: uuid.New(), LastActivity: time.Now().UTC()},
		{Id: uuid.New(), DriverId: uuid.New(), LastActivity: time.Now().UTC()},
	}
	repo := &fakeStaleRepo{trips: trips, called: make(chan struct{}, 1)}
	ticker := newFakeTicker()
	tracer := &fakeCheckTracer{link: link, results: make(chan string, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scanner := NewScanner(repo, queue, 75*time.Second, ticker, tracer, nil)
	scanner.Start(ctx)
	ticker.ch <- time.Now()

	waitForSignal(t, metrics.notify, ResultQueued)
	waitForSignal(t, metrics.notify, ResultQueued)

	if repo.staleAfter != 75*time.Second {
		t.Fatalf("staleAfter = %v", repo.staleAfter)
	}
	for _, want := range trips {
		job, ok := queue.Take(context.Background())
		if !ok || job.TripID != want.Id || job.DriverID != want.DriverId || job.Link != link {
			t.Fatalf("job = %+v, %v", job, ok)
		}
	}

	cancel()
	if err := scanner.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	select {
	case <-ticker.stopped:
	default:
		t.Fatal("ticker was not stopped")
	}
}

func TestScannerStopsOnContext(t *testing.T) {
	queue := NewQueue(1, newFakeMetrics(), nil)
	ticker := newFakeTicker()
	repo := &fakeStaleRepo{called: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())

	scanner := NewScanner(repo, queue, time.Minute, ticker, nil, nil)
	scanner.Start(ctx)
	cancel()
	if err := scanner.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	select {
	case <-ticker.stopped:
	default:
		t.Fatal("ticker was not stopped")
	}
}

func TestScannerHandlesRepositoryError(t *testing.T) {
	queue := NewQueue(1, newFakeMetrics(), nil)
	repo := &fakeStaleRepo{err: errors.New("db down"), called: make(chan struct{}, 1)}
	tracer := &fakeCheckTracer{results: make(chan string, 1)}
	ticker := newFakeTicker()
	ctx, cancel := context.WithCancel(context.Background())

	scanner := NewScanner(repo, queue, time.Minute, ticker, tracer, nil)
	scanner.Start(ctx)
	ticker.ch <- time.Now()

	select {
	case <-repo.called:
	case <-time.After(time.Second):
		t.Fatal("repository was not called")
	}
	waitForSignal(t, tracer.results, ResultError)

	cancel()
	if err := scanner.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
}
