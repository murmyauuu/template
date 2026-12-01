package list

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/api"
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

type fakeUsecase struct {
	out uc.Output
	err error
}

func (f *fakeUsecase) Execute(_ context.Context, _ uuid.UUID) (uc.Output, error) {
	return f.out, f.err
}

func TestHandlerListPositionsSuccess(t *testing.T) {
	tripID := uuid.New()
	first := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Microsecond)
	second := first.Add(time.Minute)
	fake := &fakeUsecase{out: uc.Output{Positions: []domaintrip.Position{
		{Id: 1, TripId: tripID, Coordinates: domaintrip.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: first},
		{Id: 2, TripId: tripID, Coordinates: domaintrip.Coordinates{Latitude: 3, Longitude: 4}, RecordedAt: second},
	}}}
	h := &Handler{Usecase: fake}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions", nil)
	rec := httptest.NewRecorder()

	h.ListTripPositions(rec, req, tripID)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var got api.TripPositionsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Positions) != 2 || got.Positions[0].Id != 1 || got.Positions[1].Id != 2 {
		t.Fatalf("response = %+v", got)
	}
}

func TestHandlerListPositionsNotFound(t *testing.T) {
	h := &Handler{Usecase: &fakeUsecase{err: domaintrip.ErrTripNotFound}}
	req := httptest.NewRequest(http.MethodGet, "/positions", nil)
	rec := httptest.NewRecorder()

	h.ListTripPositions(rec, req, uuid.New())

	if rec.Code != http.StatusNotFound || !bytes.Contains(rec.Body.Bytes(), []byte("trip_not_found")) {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}
