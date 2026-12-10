package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"

	"github.com/murmyauuu/template/internal/config"
	"github.com/murmyauuu/template/internal/container"
	"github.com/murmyauuu/template/internal/infra/telemetry"
)

func main() {
	logger := telemetry.NewLogger(os.Stdout, slog.LevelInfo, "trip-service")
	if err := run(); err != nil {
		logger.Error("service stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var listenerConfig net.ListenConfig
	httpListener, err := listenerConfig.Listen(ctx, "tcp", cfg.HTTP.Addr)
	if err != nil {
		return fmt.Errorf("listen HTTP: %w", err)
	}
	defer func() { _ = httpListener.Close() }()
	grpcListener, err := listenerConfig.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer func() { _ = grpcListener.Close() }()

	return serve(ctx, cfg, httpListener, grpcListener)
}

func serve(ctx context.Context, cfg config.Config, httpListener, grpcListener net.Listener) error {
	c, err := container.New(ctx, cfg)
	if err != nil {
		return fmt.Errorf("failed to build container: %w", err)
	}
	logger := c.Logger

	serverErrors := make(chan error, 2)
	go func() {
		err := c.Server.Serve(httpListener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		} else if err != nil {
			err = fmt.Errorf("serve HTTP: %w", err)
		}
		serverErrors <- err
	}()
	go func() {
		err := c.GRPC.Serve(grpcListener)
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		} else if err != nil {
			err = fmt.Errorf("serve gRPC: %w", err)
		}
		serverErrors <- err
	}()
	logger.Info("HTTP server starting", "addr", httpListener.Addr().String())
	logger.Info("gRPC server starting", "addr", grpcListener.Addr().String())

	var serveErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case serveErr = <-serverErrors:
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	if err := c.Shutdown(shutdownCtx); err != nil {
		return errors.Join(serveErr, fmt.Errorf("shutdown: %w", err))
	}
	if serveErr != nil {
		return serveErr
	}
	logger.Info("service stopped")
	return nil
}
