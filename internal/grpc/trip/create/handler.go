package create

import (
	"context"

	"github.com/google/uuid"

	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
	uc "github.com/murmyauuu/template/internal/usecase/trip/create"
)

type Usecase interface {
	Execute(context.Context, uc.Input, *uuid.UUID) (uc.Output, error)
}

func Handle(ctx context.Context, usecase Usecase, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	userID, err := conversion.UUID(req.GetUserId(), "user_id")
	if err != nil {
		return nil, err
	}
	driverID, err := conversion.UUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return nil, err
	}
	start, err := conversion.Coordinates(req.GetStartPoint(), "start_point")
	if err != nil {
		return nil, err
	}
	end, err := conversion.Coordinates(req.GetEndPoint(), "end_point")
	if err != nil {
		return nil, err
	}
	out, err := usecase.Execute(ctx, uc.Input{
		UserId: userID, DriverId: driverID, StartPoint: start, EndPoint: end, Price: req.GetPrice(),
	}, nil)
	if err != nil {
		return nil, err
	}
	return conversion.Trip(out.Trip), nil
}
