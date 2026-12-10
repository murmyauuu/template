//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=list_test
package list

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type tripRepository interface {
	ListPositionsFiltered(ctx context.Context, tripID uuid.UUID, filter domaintrip.PositionFilter) ([]domaintrip.Position, error)
}

type Input struct {
	TripId uuid.UUID
	Filter domaintrip.PositionFilter
}

type Output struct {
	Positions []domaintrip.Position
}
