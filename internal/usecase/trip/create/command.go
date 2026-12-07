package create

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

type commandRepository interface {
	Save(
		ctx context.Context,
		commandID uuid.UUID,
		tripID uuid.UUID,
	) (bool, error)
}

type CommandUseCase struct {
	create   *UseCase
	commands commandRepository
}

func NewCommand(
	create *UseCase,
	commands commandRepository,
) *CommandUseCase {
	return &CommandUseCase{
		create:   create,
		commands: commands,
	}
}

func (uc *CommandUseCase) Do(
	ctx context.Context,
	commandID uuid.UUID,
	in Input,
) (bool, error) {
	if commandID == uuid.Nil {
		return false, errors.New("command_id is required")
	}

	mt, err := buildTrip(in, uuid.New())
	if err != nil {
		return false, err
	}

	var duplicate bool

	err = uc.create.tx.Do(ctx, func(ctx context.Context) error {
		inserted, err := uc.commands.Save(
			ctx,
			commandID,
			mt.ID,
		)
		if err != nil {
			return err
		}

		if !inserted {
			duplicate = true
			return nil
		}

		return uc.create.saveTrip(ctx, mt)
	})
	if err != nil {
		return false, err
	}

	if !duplicate {
		tripsCreated.Add(ctx, 1)
	}

	return duplicate, nil
}
