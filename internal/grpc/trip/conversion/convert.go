package conversion

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func UUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, domaintrip.ValidationError{Field: field, Reason: "ожидался ненулевой UUID"}
	}
	return id, nil
}

func Coordinates(value *tripv1.Coordinates, field string) (domaintrip.Coordinates, error) {
	if value == nil {
		return domaintrip.Coordinates{}, domaintrip.ValidationError{Field: field, Reason: "ожидались координаты"}
	}
	return domaintrip.Coordinates{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func Time(value *timestamppb.Timestamp, field string) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}
	if err := value.CheckValid(); err != nil {
		return nil, domaintrip.ValidationError{Field: field, Reason: "некорректная временная метка"}
	}
	result := value.AsTime()
	return &result, nil
}

func Trip(value domaintrip.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch value.Status {
	case domaintrip.StatusActive:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domaintrip.StatusCompleted:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id: value.Id.String(), UserId: value.UserId.String(), DriverId: value.DriverId.String(),
		StartPoint: point(value.StartPoint), EndPoint: point(value.EndPoint), Price: value.Price,
		Status: status, StartedAt: timestamppb.New(value.StartedAt),
		FinishedAt: optionalTime(value.FinishedAt), LastPositionAt: optionalTime(value.LastPositionAt),
	}
}

func Position(value domaintrip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: value.Id, TripId: value.TripId.String(), Coordinates: point(value.Coordinates),
		RecordedAt: timestamppb.New(value.RecordedAt),
	}
}

func point(value domaintrip.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: value.Latitude, Longitude: value.Longitude}
}

func optionalTime(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamppb.New(*value)
}
