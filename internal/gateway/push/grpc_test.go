package push

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	pushv1 "github.com/murmyauuu/template/internal/generated/push/v1"
	"github.com/murmyauuu/template/internal/worker/positions"
)

type pushStub struct {
	pushv1.UnimplementedPushServiceServer
	call func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushStub) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.call(ctx, req)
}

func TestGRPCGateway(t *testing.T) {
	driver, trip := uuid.New(), uuid.New()
	type received struct {
		request     *pushv1.SendPushRequest
		addr        string
		traceparent []string
	}
	calls := make(chan received, 2)
	addr := servePush(t, pushStub{call: func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		p, _ := peer.FromContext(ctx)
		calls <- received{request: req, addr: p.Addr.String(), traceparent: metadata.ValueFromIncomingContext(ctx, "traceparent")}
		return &pushv1.SendPushResponse{}, nil
	}})
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	gateway, err := NewGRPC(addr, 3*time.Second, slog.New(slog.DiscardHandler), mp.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()

	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent})
	for range 2 {
		if err := gateway.RequestPosition(ctx, driver, trip); err != nil {
			t.Fatal(err)
		}
	}
	first, second := <-calls, <-calls
	for _, call := range []received{first, second} {
		req := call.request
		if _, err := uuid.Parse(req.GetRequestId()); err != nil || req.GetRecipientId() != driver.String() ||
			req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.GetData()["trip_id"] != trip.String() {
			t.Fatalf("SendPushRequest = %v", req)
		}
		if len(call.traceparent) != 1 || !strings.Contains(call.traceparent[0], "4bf92f3577b34da6a3ce929d0e0e4736") {
			t.Fatalf("traceparent = %v", call.traceparent)
		}
	}
	if first.addr != second.addr || first.request.GetRequestId() == second.request.GetRequestId() {
		t.Fatal("ожидались одно соединение и разные request_id")
	}
}

func TestGRPCGatewayCodes(t *testing.T) {
	expected := []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted}
	results := make(chan codes.Code, len(expected))
	addr := servePush(t, pushStub{call: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		return nil, status.Error(<-results, "тестовый отказ")
	}})
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	var logs bytes.Buffer
	gateway, err := NewGRPC(addr, 3*time.Second, slog.New(slog.NewJSONHandler(&logs, nil)), mp.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	for _, code := range expected {
		results <- code
		err := gateway.RequestPosition(context.Background(), uuid.New(), uuid.New())
		if status.Code(err) != code || !strings.Contains(logs.String(), code.String()) {
			t.Fatalf("код = %s, ошибка = %v, лог = %s", code, err, logs.String())
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("метрики: %+v", data.ScopeMetrics)
	}
	histogram := data.ScopeMetrics[0].Metrics[0]
	if histogram.Name != "rpc.client.duration" || histogram.Unit != "s" {
		t.Fatalf("метрика = %s, единица = %s", histogram.Name, histogram.Unit)
	}
	points := histogram.Data.(metricdata.Histogram[float64]).DataPoints
	if len(points) != len(expected) {
		t.Fatalf("точек гистограммы = %d, ожидалось %d", len(points), len(expected))
	}
	for _, point := range points {
		attr, _ := point.Attributes.Value("rpc.grpc.status_code")
		method, _ := point.Attributes.Value("rpc.method")
		wantCode := slices.ContainsFunc(expected, func(code codes.Code) bool { return int64(code) == attr.AsInt64() })
		if point.Count != 1 || !wantCode ||
			method.AsString() != pushv1.PushService_SendPush_FullMethodName {
			t.Fatalf("атрибуты метрики = %v", point.Attributes)
		}
	}
}

func TestGRPCGatewayDeadline(t *testing.T) {
	addr := servePush(t, pushStub{call: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	mp := sdkmetric.NewMeterProvider()
	gateway, err := NewGRPC(addr, 80*time.Millisecond, slog.New(slog.DiscardHandler), mp.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = gateway.RequestPosition(ctx, uuid.New(), uuid.New())
	if status.Code(err) != codes.DeadlineExceeded || !errors.Is(err, positions.ErrPushTransport) || ctx.Err() != nil {
		t.Fatalf("ошибка = %v, ошибка родительского контекста = %v", err, ctx.Err())
	}
}

func servePush(t *testing.T, handler pushv1.PushServiceServer) string {
	t.Helper()
	var config net.ListenConfig
	listener, err := config.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, handler)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	return listener.Addr().String()
}
