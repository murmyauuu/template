package list

import (
	"context"
	"time"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type Usecase struct {
	repo tripRepository
}

func New(repo tripRepository) *Usecase {
	return &Usecase{repo: repo}
}

func (u *Usecase) Execute(ctx context.Context, input Input) (Output, error) {
	filter := input.Filter
	if filter.Limit < 0 {
		return Output{}, domaintrip.ValidationError{Field: "limit", Reason: "ограничение не может быть отрицательным"}
	}
	if filter.Limit > 10000 {
		filter.Limit = 10000
	}
	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		return Output{}, domaintrip.ValidationError{Field: "from", Reason: "граница from должна быть не позже to"}
	}
	filter.From = utcCopy(filter.From)
	filter.To = utcCopy(filter.To)
	positions, err := u.repo.ListPositionsFiltered(ctx, input.TripId, filter)
	if err != nil {
		return Output{}, err
	}
	return Output{Positions: positions}, nil
}

func utcCopy(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	result := value.UTC()
	return &result
}
