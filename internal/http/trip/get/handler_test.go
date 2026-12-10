package get

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/api"
	tripdomain "github.com/murmyauuu/template/internal/domain/trip"
)

type fakeUsecase struct {
	trip tripdomain.Trip
	err  error
}

func (f *fakeUsecase) Execute(ctx context.Context, id uuid.UUID) (tripdomain.Trip, error) {
	return f.trip, f.err
}

func TestHandlerGetSuccess(t *testing.T) {
	id := uuid.New()
	recordedAt := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fu := &fakeUsecase{trip: tripdomain.Trip{Id: id, Status: tripdomain.StatusActive, LastPositionAt: &recordedAt}}
	h := &Handler{Usecase: fu}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+id.String(), nil)
	rr := httptest.NewRecorder()
	h.GetTrip(rr, req, id)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	var response api.Trip
	if err := json.Unmarshal(rr.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.LastPositionAt == nil || !response.LastPositionAt.Equal(recordedAt) {
		t.Fatalf("last_position_at = %v, want %v", response.LastPositionAt, recordedAt)
	}
}

func TestHandlerGetNotFound(t *testing.T) {
	id := uuid.New()
	fu := &fakeUsecase{err: tripdomain.ErrTripNotFound}
	h := &Handler{Usecase: fu}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+id.String(), nil)
	rr := httptest.NewRecorder()
	h.GetTrip(rr, req, id)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rr.Code)
	}
}
