package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

type blockedTripServer struct {
	tripv1.UnimplementedTripServiceServer
	entered chan struct{}
	release chan struct{}
}

func TestHealthWatchDoesNotHoldGracefulShutdown(t *testing.T) {
	srv, err := New(&tripv1.UnimplementedTripServiceServer{}, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()
	defer func() {
		srv.grpc.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///health-shutdown", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	watch, err := healthv1.NewHealthClient(conn).Watch(ctx, &healthv1.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if serving, err := watch.Recv(); err != nil || serving.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health Watch = %v, ошибка %v", serving, err)
	}
	budget, finish := context.WithTimeout(ctx, time.Second)
	defer finish()
	if err := srv.Shutdown(budget); err != nil {
		t.Fatalf("открытый health Watch удержал GracefulStop: %v", err)
	}
}

func (s *blockedTripServer) GetTrip(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	close(s.entered)
	<-s.release
	return &tripv1.Trip{}, nil
}

func TestShutdownHonorsDeadlineWithActiveRPC(t *testing.T) {
	handler := &blockedTripServer{entered: make(chan struct{}), release: make(chan struct{})}
	srv, err := New(handler, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()
	defer func() {
		close(handler.release)
		srv.grpc.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///shutdown-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _, _ = tripv1.NewTripServiceClient(conn).GetTrip(ctx, &tripv1.GetTripRequest{}) }()
	select {
	case <-handler.entered:
	case <-ctx.Done():
		t.Fatal("RPC не дошёл до обработчика")
	}
	budget, finish := context.WithTimeout(ctx, 10*time.Millisecond)
	defer finish()
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Shutdown(budget) }()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("остановка = %v, ожидался DeadlineExceeded", err)
		}
	case <-ctx.Done():
		t.Fatal("остановка ждёт обработчик после истечения бюджета")
	}
}
