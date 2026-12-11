package create

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/api"
	tripdomain "github.com/murmyauuu/template/internal/domain/trip"
	uc "github.com/murmyauuu/template/internal/usecase/trip/create"
)

const (
	userIDKey     = "user_id"
	driverIDKey   = "driver_id"
	startPointKey = "start_point"
	endPointKey   = "end_point"
	priceKey      = "price"
	latitudeKey   = "latitude"
	longitudeKey  = "longitude"
	tripsPath     = "/api/v1/trips"
)

type fakeUsecase struct {
	out    uc.Output
	err    error
	in     uc.Input
	called bool
}

func (f *fakeUsecase) Execute(ctx context.Context, in uc.Input, key *uuid.UUID) (uc.Output, error) {
	f.in = in
	f.called = true
	return f.out, f.err
}

func TestHandlerCreateSuccess(t *testing.T) {
	id := uuid.New()
	userID, driverID := uuid.New(), uuid.New()
	fu := &fakeUsecase{out: uc.Output{Trip: tripdomain.Trip{Id: id, Status: tripdomain.StatusActive}, Fresh: true}}
	h := &Handler{Usecase: fu}

	body := map[string]any{
		userIDKey:     userID.String(),
		driverIDKey:   driverID.String(),
		startPointKey: map[string]float64{latitudeKey: 1, longitudeKey: 2},
		endPointKey:   map[string]float64{latitudeKey: 3, longitudeKey: 4},
		priceKey:      100,
	}
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})
	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201", rr.Code)
	}
	var response map[string]json.RawMessage
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if got := response["last_position_at"]; string(got) != "null" {
		t.Fatalf("last_position_at = %s, want null", got)
	}
	if !fu.called {
		t.Fatal("usecase was not called")
	}
	if fu.in.UserId != userID || fu.in.DriverId != driverID || fu.in.Price != 100 {
		t.Fatalf("parsed input mismatch: %+v", fu.in)
	}
	if fu.in.StartPoint.Latitude != 1 || fu.in.StartPoint.Longitude != 2 ||
		fu.in.EndPoint.Latitude != 3 || fu.in.EndPoint.Longitude != 4 {
		t.Fatalf("parsed coordinates mismatch: %+v", fu.in)
	}
}

func TestHandlerCreateInvalidBody(t *testing.T) {
	h := &Handler{Usecase: &fakeUsecase{}}
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader([]byte("{bad")))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rr.Code)
	}
}

func TestHandlerCreateDriverBusy(t *testing.T) {
	fu := &fakeUsecase{err: tripdomain.ErrDriverBusy}
	h := &Handler{Usecase: fu}
	body := map[string]any{
		userIDKey:     uuid.New().String(),
		driverIDKey:   uuid.New().String(),
		startPointKey: map[string]float64{latitudeKey: 1, longitudeKey: 2},
		endPointKey:   map[string]float64{latitudeKey: 3, longitudeKey: 4},
		priceKey:      100,
	}
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})
	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rr.Code)
	}
}

func TestHandlerCreateDomainValidationError(t *testing.T) {
	fu := &fakeUsecase{err: tripdomain.ValidationError{Field: priceKey, Reason: "price must be non-negative"}}
	h := &Handler{Usecase: fu}

	body := map[string]any{
		userIDKey:     uuid.New().String(),
		driverIDKey:   uuid.New().String(),
		startPointKey: map[string]float64{latitudeKey: 1, longitudeKey: 2},
		endPointKey:   map[string]float64{latitudeKey: 3, longitudeKey: 4},
		priceKey:      -1,
	}
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rr.Code)
	}
	var problem api.Problem
	if err := json.Unmarshal(rr.Body.Bytes(), &problem); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if problem.Code != "invalid_request" {
		t.Fatalf("code = %q, want invalid_request", problem.Code)
	}
}

func TestHandlerCreateClientErrorIsNotLoggedAsError(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	fu := &fakeUsecase{err: tripdomain.ErrDriverBusy}
	h := &Handler{Usecase: fu, Logger: logger}

	body := map[string]any{
		userIDKey:     uuid.New().String(),
		driverIDKey:   uuid.New().String(),
		startPointKey: map[string]float64{latitudeKey: 1, longitudeKey: 2},
		endPointKey:   map[string]float64{latitudeKey: 3, longitudeKey: 4},
		priceKey:      100,
	}
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})

	if rr.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409", rr.Code)
	}
	if strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("client error logged at ERROR level: %s", logs.String())
	}
}

func TestHandlerCreateServerErrorIsLoggedAsError(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	fu := &fakeUsecase{err: errors.New("db down")}
	h := &Handler{Usecase: fu, Logger: logger}

	body := map[string]any{
		userIDKey:     uuid.New().String(),
		driverIDKey:   uuid.New().String(),
		startPointKey: map[string]float64{latitudeKey: 1, longitudeKey: 2},
		endPointKey:   map[string]float64{latitudeKey: 3, longitudeKey: 4},
		priceKey:      100,
	}
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, tripsPath, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.CreateTrip(rr, req, api.CreateTripParams{})

	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rr.Code)
	}
	if !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("server error was not logged at ERROR level: %s", logs.String())
	}
}
