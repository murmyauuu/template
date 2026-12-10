package tripcommands

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

type tripCreator interface {
	Execute(context.Context, uuid.UUID, create.Input) (create.Output, error)
}

type commandPoint struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type command struct {
	ID       uuid.UUID    `json:"command_id"`
	UserID   uuid.UUID    `json:"user_id"`
	DriverID uuid.UUID    `json:"driver_id"`
	Start    commandPoint `json:"start_point"`
	End      commandPoint `json:"end_point"`
	Price    *int64       `json:"price"`
	IssuedAt time.Time    `json:"issued_at"`
}

func (c command) input() create.Input {
	return create.Input{
		UserId: c.UserID, DriverId: c.DriverID, Price: *c.Price,
		StartPoint: domaintrip.Coordinates{Latitude: *c.Start.Latitude, Longitude: *c.Start.Longitude},
		EndPoint:   domaintrip.Coordinates{Latitude: *c.End.Latitude, Longitude: *c.End.Longitude},
	}
}

func decode(record *kgo.Record) (command, error) {
	var value command
	if err := json.Unmarshal(record.Value, &value); err != nil {
		return command{}, fmt.Errorf("прочитать JSON команды: %w", err)
	}
	for _, field := range []struct {
		name    string
		present bool
	}{
		{"command_id", value.ID != uuid.Nil},
		{"user_id", value.UserID != uuid.Nil},
		{"driver_id", value.DriverID != uuid.Nil},
		{"start_point", value.Start.Latitude != nil && value.Start.Longitude != nil},
		{"end_point", value.End.Latitude != nil && value.End.Longitude != nil},
		{"price", value.Price != nil},
		{"issued_at", !value.IssuedAt.IsZero()},
	} {
		if !field.present {
			return command{}, domaintrip.ValidationError{Field: field.name, Reason: "обязательное поле команды"}
		}
	}
	key, err := uuid.ParseBytes(record.Key)
	if err != nil || key != value.DriverID {
		return command{}, domaintrip.ValidationError{Field: "key", Reason: "ключ Kafka должен совпадать с driver_id"}
	}
	return value, nil
}
