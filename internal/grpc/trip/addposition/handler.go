package addposition

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/create"
)

type Usecase interface {
	Execute(context.Context, uc.Input) (uc.Output, error)
}

type PositionCanceller interface {
	Remove(uuid.UUID)
}

func Handle(ctx context.Context, usecase Usecase, queue PositionCanceller, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := conversion.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	point, err := conversion.Coordinates(req.GetCoordinates(), "coordinates")
	if err != nil {
		return nil, err
	}
	at, err := conversion.Time(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return nil, err
	}
	if at == nil {
		return nil, domaintrip.ValidationError{Field: "recorded_at", Reason: "ожидалась временная метка"}
	}
	out, err := usecase.Execute(ctx, uc.Input{TripId: id, Coordinates: point, RecordedAt: *at})
	if err != nil {
		return nil, err
	}
	queue.Remove(id)
	return conversion.Position(out.Position), nil
}
