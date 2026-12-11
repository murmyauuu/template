package server

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

type Server struct {
	grpc       *grpc.Server
	stopHealth func()
}

func New(service tripv1.TripServiceServer, logger *slog.Logger, meter metric.Meter) (*Server, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("создать гистограмму входящих RPC: %w", err)
	}
	interceptors := instrumentation{
		logger: logger, duration: duration, tracer: otel.Tracer("trip-service/grpc"),
		propagator: otel.GetTextMapPropagator(),
	}
	s := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors.unary), grpc.ChainStreamInterceptor(interceptors.stream))
	tripv1.RegisterTripServiceServer(s, service)
	h := health.NewServer()
	h.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	stopping := make(chan struct{})
	healthv1.RegisterHealthServer(s, healthService{Server: h, stopping: stopping})
	reflection.Register(s)
	return &Server{grpc: s, stopHealth: sync.OnceFunc(func() {
		h.Shutdown()
		close(stopping)
	})}, nil
}

func (s *Server) Serve(listener net.Listener) error {
	return s.grpc.Serve(listener)
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.stopHealth()
	done := make(chan struct{})
	go func() {
		s.grpc.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		// Истечение бюджета запускает принудительную остановку. Stop может
		// ждать блокировку GracefulStop, пока обработчик завершает работу.
		go s.grpc.Stop()
		return ctx.Err()
	}
}
