package trip

import (
	"math"
	"time"

	"github.com/google/uuid"
)

type Status string

const (
	StatusActive    Status = "active"
	StatusCompleted Status = "completed"
)

type Coordinates struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// validate проверяет границы WGS 84. Поле нужно в сообщении об ошибке, чтобы
// клиент видел, какая именно координата не прошла проверку.
func (c Coordinates) validate(field string) error {
	if math.IsNaN(c.Latitude) || c.Latitude < -90 || c.Latitude > 90 {
		return ValidationError{Field: field + ".latitude", Reason: "latitude must be between -90 and 90"}
	}
	if math.IsNaN(c.Longitude) || c.Longitude < -180 || c.Longitude > 180 {
		return ValidationError{Field: field + ".longitude", Reason: "longitude must be between -180 and 180"}
	}
	return nil
}

type Trip struct {
	Id             uuid.UUID   `json:"id"`
	UserId         uuid.UUID   `json:"user_id"`
	DriverId       uuid.UUID   `json:"driver_id"`
	StartPoint     Coordinates `json:"start_point"`
	EndPoint       Coordinates `json:"end_point"`
	Price          int64       `json:"price"`
	Status         Status      `json:"status"`
	StartedAt      time.Time   `json:"started_at"`
	FinishedAt     *time.Time  `json:"finished_at"`
	LastPositionAt *time.Time  `json:"last_position_at"`
}

// NewTrip создаёт активную поездку и проверяет доменные ограничения: идентификаторы,
// координаты и цену. Проверки живут здесь, а не в хендлере, поэтому любой транспорт
// — HTTP, gRPC или фоновый воркер — получает одинаково валидную поездку.
func NewTrip(id, userID, driverID uuid.UUID, start, end Coordinates, price int64, startedAt time.Time) (Trip, error) {
	if id == uuid.Nil {
		return Trip{}, ValidationError{Field: "id", Reason: "trip id is required"}
	}
	if userID == uuid.Nil {
		return Trip{}, ValidationError{Field: "user_id", Reason: "user id is required"}
	}
	if driverID == uuid.Nil {
		return Trip{}, ValidationError{Field: "driver_id", Reason: "driver id is required"}
	}
	if err := start.validate("start_point"); err != nil {
		return Trip{}, err
	}
	if err := end.validate("end_point"); err != nil {
		return Trip{}, err
	}
	if price < 0 {
		return Trip{}, ValidationError{Field: "price", Reason: "price must be non-negative"}
	}

	return Trip{
		Id:         id,
		UserId:     userID,
		DriverId:   driverID,
		StartPoint: start,
		EndPoint:   end,
		Price:      price,
		Status:     StatusActive,
		StartedAt:  startedAt.UTC().Truncate(time.Microsecond),
	}, nil
}

func (t *Trip) Finish(at time.Time) error {
	if t.Status != StatusActive {
		return ErrTripCompleted
	}
	t.Status = StatusCompleted
	finished := at.UTC().Truncate(time.Microsecond)
	t.FinishedAt = &finished
	return nil
}
