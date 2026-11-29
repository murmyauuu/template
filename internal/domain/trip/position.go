package trip

import (
	"time"

	"github.com/google/uuid"
)

// MaxFutureSkew — допуск для часов устройства: координата из будущего более чем
// на минуту считается невалидной.
const MaxFutureSkew = time.Minute

// Position — точка маршрута поездки. ID присваивает база при вставке.
type Position struct {
	Id          int64       `json:"id"`
	TripId      uuid.UUID   `json:"trip_id"`
	Coordinates Coordinates `json:"coordinates"`
	RecordedAt  time.Time   `json:"recorded_at"`
}

// NewPosition проверяет ограничения точки маршрута. Now передаётся явно, чтобы
// сценарий и тесты работали с одним и тем же моментом времени и не зависели от
// реальных часов.
func NewPosition(tripID uuid.UUID, coordinates Coordinates, recordedAt, now time.Time) (Position, error) {
	if tripID == uuid.Nil {
		return Position{}, ValidationError{Field: "trip_id", Reason: "trip id is required"}
	}
	if err := coordinates.validate("coordinates"); err != nil {
		return Position{}, err
	}
	if recordedAt.IsZero() {
		return Position{}, ValidationError{Field: "recorded_at", Reason: "recorded_at is required"}
	}
	if recordedAt.After(now.Add(MaxFutureSkew)) {
		return Position{}, ValidationError{Field: "recorded_at", Reason: "recorded_at must not be more than one minute in the future"}
	}
	return Position{
		TripId:      tripID,
		Coordinates: coordinates,
		RecordedAt:  recordedAt.UTC().Truncate(time.Microsecond),
	}, nil
}
