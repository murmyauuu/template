package finish

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type Usecase struct {
	repo    tripRepository
	tx      txManager
	history historyRepository
	logger  *slog.Logger
	metrics tripMetrics
}

func New(repo tripRepository, tx txManager, history historyRepository, metrics tripMetrics, logger *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: tx, history: history, metrics: metrics, logger: logger}
}

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	finishedAt := time.Now().UTC().Truncate(time.Microsecond)
	var finished domaintrip.Trip
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		finished, err = u.repo.Finish(ctx, id, finishedAt)
		if err != nil {
			return err
		}
		u.metrics.TripCompleted(ctx)
		if u.logger != nil {
			u.logger.InfoContext(ctx, "trip completed", "trip_id", id.String())
		}
		from := domaintrip.StatusActive
		return u.history.Append(ctx, id, &from, domaintrip.StatusCompleted, finishedAt)
	})
	if err != nil {
		return domaintrip.Trip{}, err
	}
	return finished, nil
}
