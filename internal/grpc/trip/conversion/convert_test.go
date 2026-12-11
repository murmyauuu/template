package conversion

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestTimeDistinguishesMissingAndZero(t *testing.T) {
	value, err := Time(nil, "recorded_at")
	if err != nil || value != nil {
		t.Fatalf("nil преобразован в %v, ошибка %v", value, err)
	}
	zero := time.Time{}
	value, err = Time(timestamppb.New(zero), "recorded_at")
	if err != nil || value == nil || !value.IsZero() {
		t.Fatalf("явное нулевое время преобразовано в %v, ошибка %v", value, err)
	}
	_, err = Time(&timestamppb.Timestamp{Nanos: -1}, "recorded_at")
	var validation domaintrip.ValidationError
	if !errors.As(err, &validation) || validation.Field != "recorded_at" {
		t.Fatalf("некорректный timestamp: %v", err)
	}
}

func TestTripAndPositionTimes(t *testing.T) {
	id := uuid.New()
	start := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	point := domaintrip.Coordinates{Latitude: 54, Longitude: 40}
	active := domaintrip.Trip{Id: id, StartPoint: point, Status: domaintrip.StatusActive, StartedAt: start}
	got := Trip(active)
	if got.GetFinishedAt() != nil || got.GetLastPositionAt() != nil || !got.GetStartedAt().AsTime().Equal(start) ||
		got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE {
		t.Fatalf("активная поездка преобразована неверно: %v", got)
	}

	zero := time.Time{}
	end := start.Add(time.Minute)
	active.Status, active.LastPositionAt, active.FinishedAt = domaintrip.StatusCompleted, &zero, &end
	got = Trip(active)
	if got.GetLastPositionAt() == nil || !got.GetLastPositionAt().AsTime().IsZero() ||
		got.GetFinishedAt() == nil || !got.GetFinishedAt().AsTime().Equal(end) ||
		got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED {
		t.Fatalf("завершённая поездка преобразована неверно: %v", got)
	}

	for _, at := range []time.Time{zero, start} {
		position := Position(domaintrip.Position{TripId: id, Id: 41, Coordinates: point, RecordedAt: at})
		restored, err := Time(position.GetRecordedAt(), "recorded_at")
		if err != nil || restored == nil || !restored.Equal(at) || position.GetTripId() != id.String() || position.GetId() != 41 {
			t.Fatalf("координата преобразована неверно: %v, ошибка %v", position, err)
		}
		coordinates, err := Coordinates(position.GetCoordinates(), "coordinates")
		if err != nil || coordinates != point {
			t.Fatalf("координаты = %v, ошибка %v", coordinates, err)
		}
	}
}
