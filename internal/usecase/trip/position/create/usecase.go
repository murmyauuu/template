package create

import (
	"context"
	"fmt"
	"time"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics positionMetrics
}

func New(repo tripRepository, tx txManager, metrics positionMetrics) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: metrics}
}

func (u *Usecase) Execute(ctx context.Context, in Input) (Output, error) {
	value, err := domaintrip.NewPosition(in.TripId, in.Coordinates, in.RecordedAt, time.Now())
	if err != nil {
		return Output{}, fmt.Errorf("build position: %w", err)
	}
	var saved domaintrip.Position
	if err := u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		saved, err = u.repo.SavePosition(ctx, value)
		return err
	}); err != nil {
		return Output{}, err
	}
	u.metrics.PositionSaved(ctx)
	return Output{Position: saved}, nil
}
