package trip

import (
	"context"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type TripRepository interface {
	Create(ctx context.Context, value domaintrip.Trip) (domaintrip.Trip, error)
	Get(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error)
	SaveFinish(ctx context.Context, value domaintrip.Trip) (domaintrip.Trip, error)
	SavePosition(ctx context.Context, value domaintrip.Position) (domaintrip.Position, error)
	StaleTrips(ctx context.Context, staleAfter time.Duration) ([]domaintrip.StaleTrip, error)
	ListPositions(ctx context.Context, tripID uuid.UUID) ([]domaintrip.Position, error)
}
