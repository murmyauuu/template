package finish

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
)

type Usecase interface {
	Execute(context.Context, uuid.UUID) (domaintrip.Trip, error)
}

func Handle(ctx context.Context, uc Usecase, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := conversion.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	value, err := uc.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return conversion.Trip(value), nil
}
