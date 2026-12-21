package processedcommand

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (r *Repository) Save(
	ctx context.Context,
	commandID uuid.UUID,
	tripID uuid.UUID,
) (bool, error) {
	result, err := r.q.Querier(ctx).Exec(
		ctx,
		`INSERT INTO processed_commands (command_id, trip_id)
		 VALUES ($1, $2)
		 ON CONFLICT (command_id) DO NOTHING`,
		commandID,
		tripID,
	)
	if err != nil {
		return false, fmt.Errorf("save processed command: %w", err)
	}

	return result.RowsAffected() == 1, nil
}
