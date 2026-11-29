package list

import (
	"context"

	"github.com/google/uuid"
)

type Usecase struct {
	repo tripRepository
}

func New(repo tripRepository) *Usecase {
	return &Usecase{repo: repo}
}

func (u *Usecase) Execute(ctx context.Context, tripID uuid.UUID) (Output, error) {
	positions, err := u.repo.ListPositions(ctx, tripID)
	if err != nil {
		return Output{}, err
	}
	return Output{Positions: positions}, nil
}
