package finish

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type positionFeed interface {
	AcquireUpdate(context.Context, uuid.UUID) (release func(), err error)
	Finish(uuid.UUID)
}

type Usecase struct {
	repo      tripRepository
	tx        txManager
	history   historyRepository
	logger    *slog.Logger
	metrics   tripMetrics
	publisher CompletedPublisher
	feed      positionFeed
}

func New(repo tripRepository, tx txManager, history historyRepository, metrics tripMetrics, logger *slog.Logger, publisher CompletedPublisher, feed positionFeed) *Usecase {
	return &Usecase{repo: repo, tx: tx, history: history, metrics: metrics, logger: logger, publisher: publisher, feed: feed}
}

func (u *Usecase) Execute(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	finished, err := u.complete(ctx, id)
	if err != nil {
		return domaintrip.Trip{}, err
	}
	u.metrics.TripCompleted(ctx)
	u.metrics.TripDeactivated(ctx)
	if u.logger != nil {
		u.logger.InfoContext(ctx, "trip completed", "trip_id", id.String())
	}
	if u.publisher != nil {
		// После коммита отключение клиента не отменяет попытку публикации.
		if err := u.publisher.PublishTripCompleted(context.WithoutCancel(ctx), finished); err != nil && u.logger != nil {
			u.logger.ErrorContext(ctx, "ошибка публикации trip.completed", "trip_id", id.String(), "error", err)
		}
	}
	return finished, nil
}

func (u *Usecase) complete(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	if u.feed != nil {
		release, err := u.feed.AcquireUpdate(ctx, id)
		if err != nil {
			return domaintrip.Trip{}, err
		}
		defer release()
	}
	finishedAt := time.Now().UTC().Truncate(time.Microsecond)
	var finished domaintrip.Trip
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		value, err := u.repo.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := value.Finish(finishedAt); err != nil {
			return err
		}
		finished, err = u.repo.SaveFinish(ctx, value)
		if err != nil {
			return err
		}
		from := domaintrip.StatusActive
		return u.history.Append(ctx, id, &from, domaintrip.StatusCompleted, finishedAt)
	})
	if err != nil {
		return domaintrip.Trip{}, err
	}
	if u.feed != nil {
		u.feed.Finish(id)
	}
	return finished, nil
}
