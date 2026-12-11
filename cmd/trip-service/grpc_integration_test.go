//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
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
	server := startTripTest(t, config.Kafka{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	assertDiscovery(t, ctx, server.conn)
	client := tripv1.NewTripServiceClient(server.conn)
	checkTripLifecycle(t, ctx, client, server.httpAddr, server.driverID)
	checkWatchShutdown(t, ctx, client, server.driverID, server.stop)
}

type tripTestServer struct {
	conn     *grpc.ClientConn
	httpAddr string
	driverID string
	stop     context.CancelFunc
}

func startTripTest(t *testing.T, kafka config.Kafka) tripTestServer {
	t.Helper()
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
	t.Cleanup(collector.Close)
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
		Kafka:           kafka,
		ShutdownTimeout: 5 * time.Second, IdempotencyTTL: time.Hour, LogLevel: slog.LevelError,
	}
	runCtx, stop := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- serve(runCtx, cfg, httpListener, grpcListener) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(7 * time.Second):
			t.Error("серверы не завершились")
		}
	})

	conn, err := grpc.NewClient("passthrough:///"+grpcListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return tripTestServer{conn: conn, httpAddr: "http://" + httpListener.Addr().String(), driverID: driverID, stop: stop}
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
	create := &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: driverID, Price: 125,
		StartPoint: point, EndPoint: &tripv1.Coordinates{Latitude: 58, Longitude: 39},
	}
	value, err := client.CreateTrip(ctx, create)
	if err != nil || value.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE || value.GetPrice() != 125 || value.GetLastPositionAt() != nil {
		t.Fatalf("CreateTrip = %v, ошибка = %v", value, err)
	}
	_, err = client.CreateTrip(ctx, create)
	assertCode(t, err, codes.AlreadyExists)
	id := value.GetId()
	watchers := []tripv1.TripService_WatchTripPositionsClient{
		subscribeTrip(t, ctx, client, id),
		subscribeTrip(t, ctx, client, id),
	}
	at := timestamppb.New(time.Now().UTC().Truncate(time.Microsecond))
	pos, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: point, RecordedAt: at})
	if err != nil || pos.GetTripId() != id || !pos.GetRecordedAt().AsTime().Equal(at.AsTime()) {
		t.Fatalf("AddPosition = %v, ошибка = %v", pos, err)
	}
	checkWatchedPosition(t, watchers, id, pos.GetId())
	httpPositionID := saveHTTPPosition(t, ctx, httpAddr, id, at.AsTime().Add(-time.Second))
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
	assertHTTPTripMatches(t, ctx, httpAddr, fetched)
	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id})
	if err != nil || finished.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED ||
		finished.GetFinishedAt() == nil || !finished.GetLastPositionAt().AsTime().Equal(at.AsTime()) {
		t.Fatalf("FinishTrip = %v, ошибка = %v", finished, err)
	}
	checkWatchedPosition(t, watchers, id, httpPositionID)
	assertHTTPTripMatches(t, ctx, httpAddr, finished)
	for _, stream := range watchers {
		if _, err := stream.Recv(); err != io.EOF {
			t.Fatalf("поток после FinishTrip: %v", err)
		}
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

func subscribeTrip(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, id string) tripv1.TripService_WatchTripPositionsClient {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatalf("открытие подписки: %v", err)
	}
	return stream
}

func checkWatchedPosition(t *testing.T, streams []tripv1.TripService_WatchTripPositionsClient, tripID string, positionID int64) {
	t.Helper()
	for _, stream := range streams {
		got, err := stream.Recv()
		if err != nil || got.GetTripId() != tripID || got.GetId() != positionID {
			t.Fatalf("подписчик получил %v, ожидалась позиция %d, ошибка %v", got, positionID, err)
		}
	}
}

func saveHTTPPosition(t *testing.T, ctx context.Context, addr, id string, at time.Time) int64 {
	t.Helper()
	body, err := json.Marshal(api.PositionData{
		Coordinates: api.Coordinates{Latitude: 58, Longitude: 39},
		RecordedAt:  at,
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr+"/api/v1/trips/"+id+"/positions", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var value struct{ Id int64 }
	if err := json.NewDecoder(resp.Body).Decode(&value); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusCreated || value.Id == 0 {
		t.Fatalf("POST positions: HTTP %d, позиция %d", resp.StatusCode, value.Id)
	}
	return value.Id
}

func checkWatchShutdown(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, driverID string, stop context.CancelFunc) {
	t.Helper()
	point := &tripv1.Coordinates{Latitude: 55, Longitude: 37}
	value, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: driverID, StartPoint: point, EndPoint: point, Price: 125,
	})
	if err != nil {
		t.Fatal(err)
	}
	stream := subscribeTrip(t, ctx, client, value.GetId())
	stop()
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("поток при остановке сервиса: %v", err)
	}
}

func assertCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("ошибка = %v, ожидался код %s", err, code)
	}
}

func assertHTTPTripMatches(t *testing.T, ctx context.Context, addr string, rpc *tripv1.Trip) {
	t.Helper()
	got := readHTTPTrip(t, ctx, http.MethodGet, addr+"/api/v1/trips/"+rpc.GetId())
	want := api.Trip{
		Id: uuid.MustParse(rpc.GetId()), DriverId: uuid.MustParse(rpc.GetDriverId()), UserId: uuid.MustParse(rpc.GetUserId()),
		StartPoint: api.Coordinates{Latitude: rpc.GetStartPoint().GetLatitude(), Longitude: rpc.GetStartPoint().GetLongitude()},
		EndPoint:   api.Coordinates{Latitude: rpc.GetEndPoint().GetLatitude(), Longitude: rpc.GetEndPoint().GetLongitude()},
		Status:     api.TripStatus(strings.ToLower(strings.TrimPrefix(rpc.GetStatus().String(), "TRIP_STATUS_"))),
		Price:      rpc.GetPrice(), StartedAt: rpc.GetStartedAt().AsTime(),
		FinishedAt: timePointer(rpc.GetFinishedAt()), LastPositionAt: timePointer(rpc.GetLastPositionAt()),
	}
	if !got.StartedAt.Equal(want.StartedAt) || !sameOptionalTime(got.FinishedAt, want.FinishedAt) ||
		!sameOptionalTime(got.LastPositionAt, want.LastPositionAt) {
		t.Fatalf("времена поездки различаются: HTTP = %+v, gRPC = %v", got, rpc)
	}
	got.StartedAt, got.FinishedAt, got.LastPositionAt = want.StartedAt, want.FinishedAt, want.LastPositionAt
	if got != want {
		t.Fatalf("поездки различаются: HTTP = %+v, gRPC = %v", got, rpc)
	}
}

func sameOptionalTime(first, second *time.Time) bool {
	if first == nil || second == nil {
		return first == nil && second == nil
	}
	return first.Equal(*second)
}

func timePointer(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	value := ts.AsTime()
	return &value
}

func readHTTPTrip(t *testing.T, ctx context.Context, method, url string) api.Trip {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: HTTP %d", method, url, resp.StatusCode)
	}
	var value api.Trip
	if err := json.NewDecoder(resp.Body).Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}
