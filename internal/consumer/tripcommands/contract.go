package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/toooriii/tori/internal/usecase/trip/create"
)

type commandUseCase interface {
	Do(
		ctx context.Context,
		commandID uuid.UUID,
		in create.Input,
	) (bool, error)
}
