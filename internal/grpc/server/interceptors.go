package server

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type instrumentation struct {
	logger     *slog.Logger
	duration   metric.Float64Histogram
	tracer     trace.Tracer
	propagator propagation.TextMapPropagator
}

func (i instrumentation) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	var response any
	err := i.observe(ctx, info.FullMethod, func(ctx context.Context) error {
		var err error
		response, err = handler(ctx, req)
		return err
	})
	return response, err
}

func (i instrumentation) stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return i.observe(stream.Context(), info.FullMethod, func(ctx context.Context) error {
		return handler(srv, requestStream{ServerStream: stream, ctx: ctx})
	})
}

func (i instrumentation) observe(ctx context.Context, method string, next func(context.Context) error) error {
	start := time.Now()
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = i.propagator.Extract(ctx, metadataCarrier(md))
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := i.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(methodAttr))
	defer span.End()

	cause := i.recover(ctx, method, next)
	err := rpcError(ctx, method, cause)
	code := status.Code(err)
	codeAttr := attribute.Int("rpc.grpc.status_code", int(code))
	span.SetAttributes(codeAttr)
	elapsed := time.Since(start)
	i.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(methodAttr, codeAttr))
	if code == codes.Internal {
		span.SetStatus(otelcodes.Error, code.String())
		i.logger.ErrorContext(ctx, "gRPC request failed", "method", method, "code", code.String(), "duration", elapsed, "error", cause)
	} else {
		i.logger.InfoContext(ctx, "gRPC request completed", "method", method, "code", code.String(), "duration", elapsed)
	}
	return err
}

func (i instrumentation) recover(ctx context.Context, method string, next func(context.Context) error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			i.logger.ErrorContext(ctx, "gRPC handler panic", "method", method, "panic", recovered, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	return next(ctx)
}

type requestStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s requestStream) Context() context.Context { return s.ctx }

type metadataCarrier metadata.MD

func (m metadataCarrier) Get(key string) string {
	values := metadata.MD(m).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (m metadataCarrier) Set(key, value string) { metadata.MD(m).Set(key, value) }

func (m metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}
