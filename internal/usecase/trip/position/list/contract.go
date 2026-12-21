//go:generate mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

package list

import (
	"context"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/model"
)

type (
	tripRepository interface {
		Get(ctx context.Context, id uuid.UUID) (model.Trip, error)
	}

	positionRepository interface {
		ListFiltered(
			ctx context.Context,
			tripID uuid.UUID,
			filter model.PositionFilter,
		) ([]model.Position, error)
	}
)
