package position

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/model"
)

func (r *Repo) List(
	ctx context.Context,
	tripID uuid.UUID,
) ([]model.Position, error) {
	return r.ListFiltered(ctx, tripID, model.PositionFilter{})
}

func (r *Repo) ListFiltered(
	ctx context.Context,
	tripID uuid.UUID,
	filter model.PositionFilter,
) ([]model.Position, error) {
	builder := psql.Select(
		"id", "trip_id", "latitude", "longitude", "recorded_at",
	).
		From("trip_positions").
		Where(sq.Eq{"trip_id": tripID})

	if filter.From != nil {
		builder = builder.Where(
			sq.GtOrEq{"recorded_at": *filter.From},
		)
	}

	if filter.To != nil {
		builder = builder.Where(
			sq.LtOrEq{"recorded_at": *filter.To},
		)
	}

	builder = builder.OrderBy("recorded_at ASC", "id ASC")

	if filter.Limit > 0 {
		builder = builder.Suffix("LIMIT ?", filter.Limit)
	}

	q, args, err := builder.ToSql()
	if err != nil {
		return nil, fmt.Errorf("build select positions: %w", err)
	}

	rows, err := r.q.Querier(ctx).Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("select positions: %w", err)
	}
	defer rows.Close()

	var out []model.Position

	for rows.Next() {
		var p model.Position

		if err := rows.Scan(
			&p.ID,
			&p.TripID,
			&p.Coordinates.Latitude,
			&p.Coordinates.Longitude,
			&p.RecordedAt,
		); err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}

		p.RecordedAt = p.RecordedAt.UTC()
		out = append(out, p)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate positions: %w", err)
	}

	return out, nil
}
