package create

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type positionFeed interface {
	AcquireUpdate(context.Context, uuid.UUID) (release func(), err error)
	Publish(domaintrip.Position)
}

type Usecase struct {
	repo    tripRepository
	tx      txManager
	metrics positionMetrics
	feed    positionFeed
}

func New(repo tripRepository, tx txManager, metrics positionMetrics, feed positionFeed) *Usecase {
	return &Usecase{repo: repo, tx: tx, metrics: metrics, feed: feed}
}

func (u *Usecase) Execute(ctx context.Context, in Input) (Output, error) {
	value, err := domaintrip.NewPosition(in.TripId, in.Coordinates, in.RecordedAt, time.Now())
	if err != nil {
		return Output{}, fmt.Errorf("build position: %w", err)
	}
	if u.feed != nil {
		release, err := u.feed.AcquireUpdate(ctx, in.TripId)
		if err != nil {
			return Output{}, err
		}
		defer release()
	}
	var saved domaintrip.Position
	if err := u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		saved, err = u.repo.SavePosition(ctx, value)
		return err
	}); err != nil {
		return Output{}, err
	}
	if u.feed != nil {
		u.feed.Publish(saved)
	}
	u.metrics.PositionSaved(ctx)
	return Output{Position: saved}, nil
}
