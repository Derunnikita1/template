package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
)

func (r *Repository) ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	result, err := transaction.QuerierFromContext(ctx, r.pool).Exec(ctx, `
        INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)
        ON CONFLICT (command_id) DO NOTHING`, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("claim command: %w", err)
	}
	return result.RowsAffected() == 1, nil
}
