package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/infra/postgres/querier"
)

type Event struct {
	ID        uuid.UUID
	Payload   []byte
	Attempts  int
	CreatedAt time.Time
}

type Repository struct {
	q querier.Provider
}

func New(q querier.Provider) *Repository {
	return &Repository{q: q}
}

func (r *Repository) Save(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal outbox event: %w", err)
	}

	const query = `
INSERT INTO outbox_events (
    id,
    aggregate_type,
    aggregate_id,
    event_type,
    payload
)
VALUES ($1, $2, $3, $4, $5)
`

	_, err = r.q.Querier(ctx).Exec(
		ctx,
		query,
		e.EventID,
		"trip",
		e.TripID,
		e.EventType,
		payload,
	)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return nil
}

func (r *Repository) Pending(
	ctx context.Context,
	now time.Time,
	limit int,
) ([]Event, error) {
	const query = `
SELECT o.id, o.payload, o.attempts, o.created_at
FROM outbox_events o
WHERE o.published_at IS NULL
  AND o.next_attempt_at <= $1
  AND NOT EXISTS (
      SELECT 1
      FROM outbox_events earlier
      WHERE earlier.aggregate_type = o.aggregate_type
        AND earlier.aggregate_id = o.aggregate_id
        AND earlier.published_at IS NULL
        AND (earlier.created_at, earlier.id) < (o.created_at, o.id)
  )
ORDER BY o.next_attempt_at, o.created_at, o.id
LIMIT $2
FOR UPDATE OF o SKIP LOCKED
`

	rows, err := r.q.Querier(ctx).Query(ctx, query, now, limit)
	if err != nil {
		return nil, fmt.Errorf("select pending events: %w", err)
	}
	defer rows.Close()

	events := make([]Event, 0)

	for rows.Next() {
		var e Event

		if err := rows.Scan(
			&e.ID,
			&e.Payload,
			&e.Attempts,
			&e.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}

		events = append(events, e)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox events: %w", err)
	}

	return events, nil
}

func (r *Repository) MarkPublished(
	ctx context.Context,
	id uuid.UUID,
	at time.Time,
) error {
	const query = `
UPDATE outbox_events
SET published_at = $2,
    last_error = NULL
WHERE id = $1 AND published_at IS NULL
`

	_, err := r.q.Querier(ctx).Exec(ctx, query, id, at)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}

	return nil
}

func (r *Repository) MarkFailed(
	ctx context.Context,
	id uuid.UUID,
	nextAttemptAt time.Time,
	cause string,
) error {
	const query = `
UPDATE outbox_events
SET attempts = attempts + 1,
    next_attempt_at = $2,
    last_error = $3
WHERE id = $1 AND published_at IS NULL
`

	_, err := r.q.Querier(ctx).Exec(
		ctx,
		query,
		id,
		nextAttemptAt,
		cause,
	)
	if err != nil {
		return fmt.Errorf("mark outbox failed: %w", err)
	}

	return nil
}

func (r *Repository) CountPending(
	ctx context.Context,
) (int64, error) {
	const query = `
SELECT COUNT(*)
FROM outbox_events
WHERE published_at IS NULL
`

	var count int64

	err := r.q.Querier(ctx).QueryRow(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count pending events: %w", err)
	}

	return count, nil
}
