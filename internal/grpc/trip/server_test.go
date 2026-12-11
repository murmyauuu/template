package trip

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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	rpcserver "github.com/murmyauuu/template/internal/grpc/server"
	"github.com/murmyauuu/template/internal/grpc/trip/watchpositions"
	createuc "github.com/murmyauuu/template/internal/usecase/trip/create"
	addpositionuc "github.com/murmyauuu/template/internal/usecase/trip/position/create"
	listpositionsuc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

type getStub func(context.Context, uuid.UUID) (domaintrip.Trip, error)

func (f getStub) Execute(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	return f(ctx, id)
}

func TestGetTripRPC(t *testing.T) {
	id := uuid.New()
	timeoutID := uuid.New()
	now := time.Date(2026, time.December, 10, 9, 0, 0, 0, time.UTC)
	client := testClient(t, &Service{Get: getStub(func(_ context.Context, got uuid.UUID) (domaintrip.Trip, error) {
		if got == timeoutID {
			return domaintrip.Trip{}, context.DeadlineExceeded
		}
		if got != id {
			return domaintrip.Trip{}, domaintrip.ErrTripNotFound
		}
		return domaintrip.Trip{Id: id, Status: domaintrip.StatusActive, StartedAt: now, LastPositionAt: &now}, nil
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetId() != id.String() || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE || got.GetFinishedAt() != nil ||
		got.GetLastPositionAt() == nil || !got.GetLastPositionAt().AsTime().Equal(now) {
		t.Fatalf("поездка = %v", got)
	}
	for _, tc := range []struct {
		id   string
		code codes.Code
	}{
		{id: "bad", code: codes.InvalidArgument},
		{id: uuid.NewString(), code: codes.NotFound},
		{id: timeoutID.String(), code: codes.Internal},
	} {
		_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: tc.id})
		if status.Code(err) != tc.code {
			t.Fatalf("код = %v, ожидался %v", status.Code(err), tc.code)
		}
	}
}

func TestWatchRejectsUnavailableTrips(t *testing.T) {
	completed := uuid.New()
	hub := watchpositions.New()
	t.Cleanup(hub.Close)
	client := testClient(t, &Service{Watch: hub, Get: getStub(func(_ context.Context, id uuid.UUID) (domaintrip.Trip, error) {
		if id == completed {
			return domaintrip.Trip{Id: id, Status: domaintrip.StatusCompleted}, nil
		}
		return domaintrip.Trip{}, domaintrip.ErrTripNotFound
	})})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, test := range []struct {
		id   string
		code codes.Code
	}{
		{id: "bad", code: codes.InvalidArgument},
		{id: uuid.NewString(), code: codes.NotFound},
		{id: completed.String(), code: codes.FailedPrecondition},
	} {
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: test.id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); status.Code(err) != test.code {
			t.Fatalf("код = %s, ожидался %s", status.Code(err), test.code)
		}
	}
}

func TestTripRPCValidationAndInternalErrors(t *testing.T) {
	failure := errors.New("ошибка тестового хранилища")
	conn := testConn(t, &Service{
		Create: createFailure{err: failure},
		Finish: getStub(func(context.Context, uuid.UUID) (domaintrip.Trip, error) { return domaintrip.Trip{}, failure }),
		Add:    addPositionFailure{err: failure},
		List:   listPositionsFailure{err: failure},
	})
	id := uuid.NewString()
	point := &tripv1.Coordinates{Latitude: 54, Longitude: 40}
	for _, test := range []struct {
		name, method string
		request      proto.Message
		want         codes.Code
	}{
		{"Create без user_id", tripv1.TripService_CreateTrip_FullMethodName, &tripv1.CreateTripRequest{}, codes.InvalidArgument},
		{"Finish без trip_id", tripv1.TripService_FinishTrip_FullMethodName, &tripv1.FinishTripRequest{}, codes.InvalidArgument},
		{"Add без recorded_at", tripv1.TripService_AddPosition_FullMethodName, &tripv1.AddPositionRequest{TripId: id, Coordinates: point}, codes.InvalidArgument},
		{"ошибка Create", tripv1.TripService_CreateTrip_FullMethodName, &tripv1.CreateTripRequest{UserId: id, DriverId: id, StartPoint: point, EndPoint: point}, codes.Internal},
		{"ошибка Finish", tripv1.TripService_FinishTrip_FullMethodName, &tripv1.FinishTripRequest{TripId: id}, codes.Internal},
		{"ошибка Add", tripv1.TripService_AddPosition_FullMethodName, &tripv1.AddPositionRequest{TripId: id, Coordinates: point, RecordedAt: timestamppb.Now()}, codes.Internal},
		{"ошибка List", tripv1.TripService_ListPositions_FullMethodName, &tripv1.ListPositionsRequest{TripId: id}, codes.Internal},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := conn.Invoke(ctx, test.method, test.request, &emptypb.Empty{})
			got := status.Convert(err)
			if got.Code() != test.want {
				t.Fatalf("код = %s, ожидался %s, ошибка = %v", got.Code(), test.want, err)
			}
			if test.want == codes.Internal && got.Message() != "internal server error" {
				t.Fatalf("внутреннее сообщение раскрыто клиенту: %v", err)
			}
		})
	}
}

type createFailure struct{ err error }

func (s createFailure) Execute(context.Context, createuc.Input, *uuid.UUID) (createuc.Output, error) {
	return createuc.Output{}, s.err
}

type addPositionFailure struct{ err error }

func (s addPositionFailure) Execute(context.Context, addpositionuc.Input) (addpositionuc.Output, error) {
	return addpositionuc.Output{}, s.err
}

type listPositionsFailure struct{ err error }

func (s listPositionsFailure) Execute(context.Context, listpositionsuc.Input) (listpositionsuc.Output, error) {
	return listpositionsuc.Output{}, s.err
}

func testClient(t *testing.T, svc tripv1.TripServiceServer) tripv1.TripServiceClient {
	t.Helper()
	return tripv1.NewTripServiceClient(testConn(t, svc))
}

func testConn(t *testing.T, svc tripv1.TripServiceServer) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	srv, err := rpcserver.New(svc, slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///trip-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return conn
}
