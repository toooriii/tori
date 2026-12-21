package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/domain/position"
	"github.com/toooriii/tori/internal/model"
)

type UseCase struct {
	trips     tripRepository
	positions positionRepository
}

func New(trips tripRepository, positions positionRepository) *UseCase {
	return &UseCase{trips: trips, positions: positions}
}

func (uc *UseCase) Do(
	ctx context.Context,
	tripID uuid.UUID,
) ([]model.Position, error) {
	return uc.DoFiltered(ctx, tripID, model.PositionFilter{})
}

func (uc *UseCase) DoFiltered(
	ctx context.Context,
	tripID uuid.UUID,
	filter model.PositionFilter,
) ([]model.Position, error) {
	if filter.Limit < 0 {
		return nil, &position.ValidationError{
			Field:   "limit",
			Message: "must be >= 0",
		}
	}

	if filter.From != nil && filter.To != nil &&
		filter.From.After(*filter.To) {
		return nil, &position.ValidationError{
			Field:   "from",
			Message: "must be before or equal to to",
		}
	}

	if _, err := uc.trips.Get(ctx, tripID); err != nil {
		return nil, err
	}

	return uc.positions.ListFiltered(ctx, tripID, filter)
}
