package server

import (
	"context"

	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
)

type healthService struct {
	*health.Server
	stopping <-chan struct{}
}

func (h healthService) Watch(req *healthv1.HealthCheckRequest, stream healthv1.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	go func() {
		select {
		case <-h.stopping:
			cancel()
		case <-ctx.Done():
		}
	}()
	err := h.Server.Watch(req, healthStream{Health_WatchServer: stream, ctx: ctx})
	select {
	case <-h.stopping:
		return nil
	default:
		return err
	}
}

type healthStream struct {
	healthv1.Health_WatchServer
	ctx context.Context
}

func (s healthStream) Context() context.Context { return s.ctx }
