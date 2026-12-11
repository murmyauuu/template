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
	out   uc.Output
	err   error
	input uc.Input
}

func (f *fakeUsecase) Execute(_ context.Context, input uc.Input) (uc.Output, error) {
	f.input = input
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

func TestHandlerListPositionsKeepsFullList(t *testing.T) {
	tripID := uuid.New()
	positions := make([]domaintrip.Position, 10001)
	for i := range positions {
		positions[i] = domaintrip.Position{
			Id: int64(i + 1), TripId: tripID,
			RecordedAt: time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC),
		}
	}
	fake := &fakeUsecase{out: uc.Output{Positions: positions}}
	h := &Handler{Usecase: fake}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+tripID.String()+"/positions?limit=1", nil)
	rec := httptest.NewRecorder()
	h.ListTripPositions(rec, req, tripID)
	if rec.Code != http.StatusOK {
		t.Fatalf("статус = %d, тело = %s", rec.Code, rec.Body.String())
	}
	if fake.input.TripId != tripID || fake.input.Filter.From != nil || fake.input.Filter.To != nil || fake.input.Filter.Limit != 0 {
		t.Fatalf("HTTP должен запрашивать полный список: %+v", fake.input)
	}
	var got api.TripPositionsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("декодирование ответа: %v", err)
	}
	if len(got.Positions) != len(positions) || got.Positions[0].Id != 1 || got.Positions[len(positions)-1].Id != int64(len(positions)) {
		t.Fatalf("список усечён: получено %d, ожидалось %d", len(got.Positions), len(positions))
	}
}
