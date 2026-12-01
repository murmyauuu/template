//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=create_test
package create

import (
	"context"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type tripRepository interface {
	SavePosition(ctx context.Context, value domaintrip.Position) (domaintrip.Position, error)
}

type txManager interface {
	Do(ctx context.Context, fn func(ctx context.Context) error) error
}

// positionMetrics отделяет бизнес-метрику от SDK телеметрии.
type positionMetrics interface {
	PositionSaved(ctx context.Context)
}

type Input struct {
	TripId      uuid.UUID
	Coordinates domaintrip.Coordinates
	RecordedAt  time.Time
}

type Output struct {
	Position domaintrip.Position
}
