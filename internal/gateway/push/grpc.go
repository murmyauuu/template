package push

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/murmyauuu/template/internal/generated/push/v1"
	"github.com/murmyauuu/template/internal/worker/positions"
)

type GRPCGateway struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	logger   *slog.Logger
	duration metric.Float64Histogram
	tracer   trace.Tracer
}

func NewGRPC(endpoint string, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*GRPCGateway, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("создать гистограмму исходящих RPC: %w", err)
	}
	target := url.URL{Scheme: "passthrough", Path: "/" + endpoint}
	conn, err := grpc.NewClient(target.String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("создать клиент Push Service: %w", err)
	}
	return &GRPCGateway{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout,
		logger: logger, duration: duration, tracer: otel.Tracer("trip-service/push"),
	}, nil
}

func (g *GRPCGateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	const method = pushv1.PushService_SendPush_FullMethodName
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := g.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(methodAttr))
	defer span.End()

	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	md, _ := metadata.FromOutgoingContext(ctx)
	if md == nil {
		md = metadata.MD{}
	}
	for key, value := range carrier {
		md.Set(key, value)
	}
	ctx = metadata.NewOutgoingContext(ctx, md)

	start := time.Now()
	_, err := g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	code := status.Code(err)
	codeAttr := attribute.Int("rpc.grpc.status_code", int(code))
	span.SetAttributes(codeAttr)
	g.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(methodAttr, codeAttr))
	if err == nil {
		return nil
	}
	span.SetStatus(otelcodes.Error, code.String())
	g.logger.WarnContext(ctx, "исходящий RPC Push Service завершился ошибкой", "method", method, "grpc_code", code.String())
	return fmt.Errorf("%w: %w", failureKind(code), err)
}

func failureKind(code codes.Code) error {
	switch code {
	case codes.Canceled, codes.DeadlineExceeded:
		return positions.ErrPushTransport
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied,
		codes.FailedPrecondition, codes.OutOfRange, codes.Unauthenticated:
		return positions.ErrPushClient
	default:
		return positions.ErrPushServer
	}
}

func (g *GRPCGateway) Close() {
	if err := g.conn.Close(); err != nil {
		g.logger.Warn("закрытие соединения с Push Service", "error", err)
	}
}
