package listpositions

import (
	"context"

	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

type Usecase interface {
	Execute(context.Context, uc.Input) (uc.Output, error)
}

func Handle(ctx context.Context, usecase Usecase, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, err
	}
	out, err := usecase.Execute(ctx, in)
	if err != nil {
		return nil, err
	}
	positions := make([]*tripv1.Position, 0, len(out.Positions))
	for _, value := range out.Positions {
		positions = append(positions, conversion.Position(value))
	}
	return &tripv1.ListPositionsResponse{Positions: positions}, nil
}
