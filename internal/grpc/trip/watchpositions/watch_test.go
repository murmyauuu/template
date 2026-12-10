package watchpositions

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestSlowSubscriberDoesNotBlockAnother(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	blocked, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	slow := &testStream{ctx: ctx, ready: make(chan struct{}), send: func(*tripv1.Position) error {
		close(blocked)
		<-release
		return nil
	}}
	delivered := make(chan int64, 1)
	fast := &testStream{ctx: ctx, ready: make(chan struct{}), send: func(p *tripv1.Position) error {
		delivered <- p.GetId()
		return nil
	}}
	slowDone := startWatch(t, hub, id, slow)
	fastDone := startWatch(t, hub, id, fast)
	publishAndReceive(t, hub, ctx, id, 1, delivered)
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal("медленный поток не начал отправку")
	}
	for i := int64(2); i <= int64(bufferSize)+2; i++ {
		publishAndReceive(t, hub, ctx, id, i, delivered)
	}
	if err := watchResult(t, ctx, slowDone); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("медленный поток завершился с ошибкой %v", err)
	}
	publishAndReceive(t, hub, ctx, id, 100, delivered)
	hub.Finish(id)
	if err := watchResult(t, ctx, fastDone); err != nil {
		t.Fatalf("завершение поездки: %v", err)
	}
}

func TestWatchEndsOnCancellationAndShutdown(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	client, disconnect := context.WithCancel(ctx)
	defer disconnect()
	canceled := startWatch(t, hub, id, &testStream{ctx: client, ready: make(chan struct{})})
	active := startWatch(t, hub, uuid.New(), &testStream{ctx: ctx, ready: make(chan struct{})})
	disconnect()
	if err := watchResult(t, ctx, canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("отмена клиента: %v", err)
	}
	hub.mu.Lock()
	remaining := len(hub.byTrip[id])
	hub.mu.Unlock()
	if remaining != 0 {
		t.Fatal("отменённая подписка осталась в списке")
	}
	hub.Close()
	if err := watchResult(t, ctx, active); err != nil {
		t.Fatalf("остановка сервиса: %v", err)
	}
	err := hub.Handle(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, &testStream{ctx: ctx}, activeTrip{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("остановленный сервис принял новую подписку: %v", err)
	}
}

func TestWatchDrainsSavedPositionsOnFinish(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	started, release := make(chan struct{}), make(chan struct{})
	delivered := make(chan int64, 2)
	stream := &testStream{ctx: ctx, ready: make(chan struct{}), send: func(p *tripv1.Position) error {
		if p.GetId() == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		delivered <- p.GetId()
		return nil
	}}
	done := startWatch(t, hub, id, stream)
	hub.Publish(domaintrip.Position{TripId: id, Id: 1})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("первая координата не начала отправляться")
	}
	hub.Publish(domaintrip.Position{TripId: id, Id: 2})
	hub.Finish(id)
	close(release)
	if err := watchResult(t, ctx, done); err != nil {
		t.Fatalf("поток завершился с ошибкой %v", err)
	}
	if len(delivered) != 2 || <-delivered != 1 || <-delivered != 2 {
		t.Fatal("сохранённые координаты не доставлены перед завершением потока")
	}
}

func TestAcquireUpdateIsScopedToTrip(t *testing.T) {
	hub := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	release, err := hub.AcquireUpdate(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	other, err := hub.AcquireUpdate(ctx, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	other()
	waiting, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if _, err := hub.AcquireUpdate(waiting, id); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("вторая операция той же поездки: %v", err)
	}
	release()
	next, err := hub.AcquireUpdate(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	next()
	if len(hub.updates) != 0 {
		t.Fatal("завершённые операции остались в карте")
	}
}

type testStream struct {
	grpc.ServerStream
	ctx   context.Context
	ready chan struct{}
	send  func(*tripv1.Position) error
}

func (s *testStream) Context() context.Context { return s.ctx }

func (s *testStream) SendHeader(metadata.MD) error {
	close(s.ready)
	return nil
}

func (s *testStream) Send(p *tripv1.Position) error { return s.send(p) }

type activeTrip struct{}

func (activeTrip) Execute(_ context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	return domaintrip.Trip{Id: id, Status: domaintrip.StatusActive}, nil
}

func startWatch(t *testing.T, hub *Hub, id uuid.UUID, stream *testStream) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- hub.Handle(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream, activeTrip{})
	}()
	select {
	case <-stream.ready:
	case err := <-done:
		t.Fatalf("подписка завершилась до открытия: %v", err)
	case <-stream.ctx.Done():
		t.Fatal("подписка не открылась")
	}
	return done
}

func publishAndReceive(t *testing.T, hub *Hub, ctx context.Context, id uuid.UUID, seq int64, received <-chan int64) {
	t.Helper()
	hub.Publish(domaintrip.Position{TripId: id, Id: seq})
	select {
	case got := <-received:
		if got != seq {
			t.Fatalf("получена позиция %d, ожидалась %d", got, seq)
		}
	case <-ctx.Done():
		t.Fatalf("быстрый поток не получил позицию %d", seq)
	}
}

func watchResult(t *testing.T, ctx context.Context, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		t.Fatal("поток не закрылся")
		return nil
	}
}
