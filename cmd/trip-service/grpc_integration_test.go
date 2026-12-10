//go:build integration

package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/murmyauuu/template/api"
	"github.com/murmyauuu/template/internal/config"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestTripTransports(t *testing.T) {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL not set")
	}
	driverID := uuid.NewString()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, databaseURL)
		if err != nil {
			t.Errorf("подключение для очистки: %v", err)
			return
		}
		defer func() { _ = conn.Close(ctx) }()
		if _, err := conn.Exec(ctx, "DELETE FROM trips WHERE driver_id = $1", driverID); err != nil {
			t.Errorf("удаление тестовой поездки: %v", err)
		}
	})
	httpListener := testListener(t)
	grpcListener := testListener(t)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	cfg := config.Config{
		Database: config.Database{
			URL: databaseURL, MaxConns: 4, ConnectTimeout: 5 * time.Second, QueryTimeout: 5 * time.Second,
		},
		Positions: config.Positions{
			CheckInterval: time.Hour, StaleAfter: time.Hour, Workers: 1, QueueSize: 1,
			PushURL: collector.URL, PushTimeout: time.Second,
		},
		Telemetry: config.Telemetry{
			ServiceName: "trip-service-test", Endpoint: collector.URL, Protocol: "http/protobuf", Sampler: "always_on",
		},
		ShutdownTimeout: 5 * time.Second, IdempotencyTTL: time.Hour, LogLevel: slog.LevelError,
	}
	runCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- serve(runCtx, cfg, httpListener, grpcListener) }()
	defer func() {
		stop()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(7 * time.Second):
			t.Error("серверы не завершились")
		}
	}()

	conn, err := grpc.NewClient("passthrough:///"+grpcListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	assertDiscovery(t, ctx, conn)
	checkTripLifecycle(t, ctx, tripv1.NewTripServiceClient(conn), "http://"+httpListener.Addr().String(), driverID)
}

func testListener(t *testing.T) net.Listener {
	t.Helper()
	var cfg net.ListenConfig
	listener, err := cfg.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func assertDiscovery(t *testing.T, ctx context.Context, conn *grpc.ClientConn) {
	t.Helper()
	service := tripv1.TripService_ServiceDesc.ServiceName
	health, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: service}, grpc.WaitForReady(true))
	if err != nil || health.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, ошибка = %v", health, err)
	}
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{}}); err != nil {
		t.Fatal(err)
	}
	reply, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(reply.GetListServicesResponse().GetService(), func(item *reflectionv1.ServiceResponse) bool {
		return item.GetName() == service
	}) {
		t.Fatalf("reflection не вернул %s: %v", service, reply)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("завершение reflection = %v", err)
	}
}

func checkTripLifecycle(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, httpAddr, driverID string) {
	t.Helper()
	point := &tripv1.Coordinates{Latitude: 55, Longitude: 37}
	create := &tripv1.CreateTripRequest{UserId: uuid.NewString(), DriverId: driverID, StartPoint: point, EndPoint: point, Price: 125}
	value, err := client.CreateTrip(ctx, create)
	if err != nil || value.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE || value.GetPrice() != 125 || value.GetLastPositionAt() != nil {
		t.Fatalf("CreateTrip = %v, ошибка = %v", value, err)
	}
	_, err = client.CreateTrip(ctx, create)
	assertCode(t, err, codes.AlreadyExists)
	id := value.GetId()
	at := timestamppb.New(time.Now().UTC().Truncate(time.Microsecond))
	pos, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: point, RecordedAt: at})
	if err != nil || pos.GetTripId() != id || !pos.GetRecordedAt().AsTime().Equal(at.AsTime()) {
		t.Fatalf("AddPosition = %v, ошибка = %v", pos, err)
	}
	positions, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, From: at, To: at, Limit: 1})
	if err != nil || len(positions.GetPositions()) != 1 || positions.GetPositions()[0].GetId() != pos.GetId() {
		t.Fatalf("ListPositions = %v, ошибка = %v", positions, err)
	}
	_, err = client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, Limit: -1})
	assertCode(t, err, codes.InvalidArgument)
	fetched, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id})
	if err != nil || fetched.GetId() != id || !fetched.GetLastPositionAt().AsTime().Equal(at.AsTime()) {
		t.Fatalf("GetTrip = %v, ошибка = %v", fetched, err)
	}
	assertHTTPPositionTime(t, ctx, httpAddr, id, at.AsTime())
	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
	if err != nil || finished.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED ||
		finished.GetFinishedAt() == nil || !finished.GetLastPositionAt().AsTime().Equal(at.AsTime()) {
		t.Fatalf("FinishTrip = %v, ошибка = %v", finished, err)
	}
	_, err = client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: point, RecordedAt: at})
	assertCode(t, err, codes.FailedPrecondition)
	_, err = client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
	assertCode(t, err, codes.FailedPrecondition)

	missing := uuid.NewString()
	_, err = client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: missing})
	assertCode(t, err, codes.NotFound)
	_, err = client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: missing, Coordinates: point, RecordedAt: at})
	assertCode(t, err, codes.NotFound)
	_, err = client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: missing})
	assertCode(t, err, codes.NotFound)
}

func assertCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("ошибка = %v, ожидался код %s", err, code)
	}
}

func assertHTTPPositionTime(t *testing.T, ctx context.Context, addr, id string, at time.Time) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr+"/api/v1/trips/"+id, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var value api.Trip
	if err := json.NewDecoder(resp.Body).Decode(&value); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || value.LastPositionAt == nil || !value.LastPositionAt.Equal(at) {
		t.Fatalf("HTTP %d: last_position_at = %v", resp.StatusCode, value.LastPositionAt)
	}
}
