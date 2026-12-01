package create

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/api"
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/create"
)

type fakeQueue struct {
	removed []uuid.UUID
}

func (f *fakeQueue) Remove(tripID uuid.UUID) {
	f.removed = append(f.removed, tripID)
}

type fakeUsecase struct {
	out uc.Output
	err error
	in  uc.Input
}

func (f *fakeUsecase) Execute(_ context.Context, in uc.Input) (uc.Output, error) {
	f.in = in
	return f.out, f.err
}

func TestHandlerCreatePositionSuccess(t *testing.T) {
	tripID := uuid.New()
	recordedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	fake := &fakeUsecase{out: uc.Output{Position: domaintrip.Position{
		Id: 42, TripId: tripID,
		Coordinates: domaintrip.Coordinates{Latitude: 59.93, Longitude: 30.33},
		RecordedAt:  recordedAt,
	}}}
	h := &Handler{Usecase: fake, Queue: &fakeQueue{}}
	body := `{"coordinates":{"latitude":59.93,"longitude":30.33},"recorded_at":"` + recordedAt.Format(time.RFC3339Nano) + `"}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/positions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.CreateTripPosition(rec, req, tripID)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var got api.TripPosition
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Id != 42 || got.TripId != tripID || !got.RecordedAt.Equal(recordedAt) {
		t.Fatalf("response = %+v", got)
	}
	if fake.in.TripId != tripID || fake.in.Coordinates.Latitude != 59.93 {
		t.Fatalf("input = %+v", fake.in)
	}
	queue, ok := h.Queue.(*fakeQueue)
	if !ok || len(queue.removed) != 1 || queue.removed[0] != tripID {
		t.Fatalf("cancelled trips = %+v", queue)
	}
}

func TestHandlerCreatePositionInvalidBody(t *testing.T) {
	fake := &fakeUsecase{}
	h := &Handler{Usecase: fake}
	req := httptest.NewRequest(http.MethodPost, "/positions", strings.NewReader(`{"coordinates":{},"recorded_at":"2026-11-29T12:00:00Z"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.CreateTripPosition(rec, req, uuid.New())

	if rec.Code != http.StatusBadRequest || !bytes.Contains(rec.Body.Bytes(), []byte("invalid_request")) {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestHandlerCreatePositionDomainErrors(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"validation", domaintrip.ValidationError{Field: "coordinates.latitude", Reason: "out of range"}, 400, "invalid_request"},
		{"completed", domaintrip.ErrTripCompleted, 409, "trip_completed"},
		{"not found", domaintrip.ErrTripNotFound, 404, "trip_not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			queue := &fakeQueue{}
			h := &Handler{Usecase: &fakeUsecase{err: tc.err}, Queue: queue}
			body := `{"coordinates":{"latitude":59.93,"longitude":30.33},"recorded_at":"2026-11-29T12:00:00Z"}`
			req := httptest.NewRequest(http.MethodPost, "/positions", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			h.CreateTripPosition(rec, req, uuid.New())

			if rec.Code != tc.status || !bytes.Contains(rec.Body.Bytes(), []byte(tc.code)) {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
			if len(queue.removed) != 0 {
				t.Fatalf("cancelled on failed request: %+v", queue.removed)
			}
		})
	}
}
