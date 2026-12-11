package create

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type Input struct {
	UserId     uuid.UUID
	DriverId   uuid.UUID
	StartPoint domaintrip.Coordinates
	EndPoint   domaintrip.Coordinates
	Price      int64
}

type Output struct {
	Trip  domaintrip.Trip
	Fresh bool
}

type Usecase struct {
	repo           tripRepository
	tx             txManager
	history        historyRepository
	idempotency    idempotencyRepository
	idempotencyTTL time.Duration
	logger         *slog.Logger
	metrics        tripMetrics
}

func New(repo tripRepository, tx txManager, history historyRepository, idempotency idempotencyRepository, ttl time.Duration, metrics tripMetrics, logger *slog.Logger) *Usecase {
	return &Usecase{repo: repo, tx: tx, history: history, idempotency: idempotency, idempotencyTTL: ttl, metrics: metrics, logger: logger}
}

func (u *Usecase) Execute(ctx context.Context, in Input, key *uuid.UUID) (Output, error) {
	return u.execute(ctx, in, key, nil)
}

func (u *Usecase) execute(ctx context.Context, in Input, key *uuid.UUID, claimCommand func(context.Context, uuid.UUID) (bool, error)) (Output, error) {
	var hash [sha256.Size]byte
	if key != nil {
		body, err := json.Marshal(in)
		if err != nil {
			return Output{}, fmt.Errorf("encode idempotency request: %w", err)
		}
		hash = sha256.Sum256(body)
	}
	var created domaintrip.Trip
	fresh := true
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		if key != nil {
			var err error
			fresh, err = u.idempotency.Claim(ctx, *key, hash[:], time.Now().UTC().Add(u.idempotencyTTL))
			if err != nil {
				return err
			}
			if err := u.idempotency.Prune(ctx, *key); err != nil {
				return err
			}
			if !fresh {
				created, err = u.idempotency.Replay(ctx, *key, hash[:])
				return err
			}
		}
		id, err := uuid.NewRandom()
		if err != nil {
			return fmt.Errorf("generate trip ID: %w", err)
		}
		if claimCommand != nil {
			fresh, err = claimCommand(ctx, id)
			if err != nil || !fresh {
				return err
			}
		}
		value, err := domaintrip.NewTrip(id, in.UserId, in.DriverId, in.StartPoint, in.EndPoint, in.Price, time.Now())
		if err != nil {
			return fmt.Errorf("build trip: %w", err)
		}
		created, err = u.repo.Create(ctx, value)
		if err != nil {
			return err
		}
		if err := u.history.Append(ctx, created.Id, nil, domaintrip.StatusActive, created.StartedAt); err != nil {
			return err
		}
		if key != nil {
			return u.idempotency.Save(ctx, *key, created)
		}
		return nil
	})
	if err != nil {
		return Output{}, err
	}
	// Событие пишется только после успешного коммита: иначе при откате
	// транзакции в базе данных метрика и лог останутся «лишними».
	if fresh {
		u.metrics.TripCreated(ctx)
		u.metrics.TripActivated(ctx)
		if u.logger != nil {
			u.logger.InfoContext(ctx, "trip created", "trip_id", created.Id.String())
		}
	}
	return Output{Trip: created, Fresh: fresh}, nil
}
