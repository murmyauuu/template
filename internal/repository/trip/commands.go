package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
)

func (r *Repository) ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	tag, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx,
		"INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2) ON CONFLICT (command_id) DO NOTHING",
		commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("записать command_id: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
