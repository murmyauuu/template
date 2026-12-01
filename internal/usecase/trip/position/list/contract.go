//go:generate go tool mockgen -source=contract.go -destination=mocks_test.go -package=list_test
package list

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type tripRepository interface {
	ListPositions(ctx context.Context, tripID uuid.UUID) ([]domaintrip.Position, error)
}

type Output struct {
	Positions []domaintrip.Position
}
