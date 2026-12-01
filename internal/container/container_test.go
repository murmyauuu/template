package container

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/murmyauuu/template/api"
)

type positionServer struct {
	api.Unimplemented
	created bool
	listed  bool
}

func (s *positionServer) CreateTripPosition(w http.ResponseWriter, _ *http.Request, _ api.TripId) {
	s.created = true
	w.WriteHeader(http.StatusCreated)
}

func (s *positionServer) ListTripPositions(w http.ResponseWriter, _ *http.Request, _ api.TripId) {
	s.listed = true
	w.WriteHeader(http.StatusOK)
}

func TestBackgroundStopOrder(t *testing.T) {
	events := make([]string, 0, 5)
	ctx, cancel := context.WithCancel(context.Background())
	b := &backgroundJobs{
		stopScan: func(context.Context) error {
			events = append(events, "scan")
			return errors.New("scanner stop failed")
		},
		closeQueue: func() { events = append(events, "queue") },
		stopWorkers: func(context.Context) error {
			events = append(events, "workers")
			return nil
		},
		cancelWorkers: func() {
			cancel()
			events = append(events, "cancel")
		},
		closeGateway: func() { events = append(events, "gateway") },
	}

	if err := b.stop(ctx); err == nil {
		t.Fatal("expected scanner stop error to be joined")
	}
	want := []string{"scan", "queue", "workers", "cancel", "gateway"}
	if len(events) != len(want) {
		t.Fatalf("events = %v", events)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("events = %v, want %v", events, want)
		}
	}
}

func TestRouterWiresPositionHandlers(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	meter := noop.NewMeterProvider().Meter("test")
	server := &positionServer{}
	router := newRouter(server, logger, meter)
	tripID := uuid.New()

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/positions", nil))
	if rec.Code != http.StatusCreated || !server.created {
		t.Fatalf("create: status = %d, called = %v", rec.Code, server.created)
	}

	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil))
	if rec.Code != http.StatusOK || !server.listed {
		t.Fatalf("list: status = %d, called = %v", rec.Code, server.listed)
	}
}

func TestRouterMapsInvalidParameterToProblem(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	meter := noop.NewMeterProvider().Meter("test")
	router := newRouter(api.Unimplemented{}, logger, meter)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/not-a-uuid", nil)
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type = %s", got)
	}
	var body api.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if body.Code != "invalid_request" {
		t.Fatalf("code = %s", body.Code)
	}
	if body.Detail == nil || !strings.Contains(*body.Detail, "tripId") {
		t.Fatalf("detail = %v", body.Detail)
	}
	if strings.Contains(rec.Body.String(), "invalid UUID") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}
