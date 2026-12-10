package watchpositions

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	rpcserver "github.com/murmyauuu/template/internal/grpc/server"
)

func TestWatchOverflowInterruptsGRPCSend(t *testing.T) {
	hub := New()
	t.Cleanup(hub.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	server := &flowService{
		hub: hub, secondSend: make(chan struct{}), senderDone: make(chan struct{}), handlerDone: make(chan struct{}),
	}
	client := flowClient(t, server)
	id := uuid.New()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	hub.Publish(domaintrip.Position{TripId: id, Id: 1})
	hub.Publish(domaintrip.Position{TripId: id, Id: 2})
	waitSignal(t, ctx, server.secondSend, "второй Send не начался")
	for i := int64(3); i <= int64(bufferSize)+3; i++ {
		hub.Publish(domaintrip.Position{TripId: id, Id: i})
	}
	// Клиент всё ещё не читает поток. Переполнение должно завершить
	// обработчик и заблокированный в grpc-go вызов Send.
	waitSignal(t, ctx, server.handlerDone, "обработчик не завершился")
	waitSignal(t, ctx, server.senderDone, "Send остался заблокирован")
	first, err := stream.Recv()
	if err != nil || first.GetId() != 1 {
		t.Fatalf("первое сообщение: %v, ошибка %v", first.GetId(), err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("поток завершился с ошибкой %v", err)
	}
}

type flowService struct {
	tripv1.UnimplementedTripServiceServer
	hub         *Hub
	secondSend  chan struct{}
	senderDone  chan struct{}
	handlerDone chan struct{}
}

func (s *flowService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	defer close(s.handlerDone)
	return s.hub.Handle(req, flowStream{TripService_WatchTripPositionsServer: stream, secondSend: s.secondSend, senderDone: s.senderDone}, activeTrip{})
}

type flowStream struct {
	tripv1.TripService_WatchTripPositionsServer
	secondSend chan struct{}
	senderDone chan struct{}
}

func (s flowStream) Send(position *tripv1.Position) error {
	// Одно сообщение превышает и статическое окно клиента, и квоту Send.
	padding := protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), make([]byte, 128*1024))
	position.ProtoReflect().SetUnknown(padding)
	if position.GetId() == 2 {
		close(s.secondSend)
		defer close(s.senderDone)
	}
	return s.TripService_WatchTripPositionsServer.Send(position)
}

func flowClient(t *testing.T, service *flowService) tripv1.TripServiceClient {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server, err := rpcserver.New(service, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///watch-flow", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithStaticStreamWindowSize(64*1024))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn)
}

func waitSignal(t *testing.T, ctx context.Context, done <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(failure)
	}
}
