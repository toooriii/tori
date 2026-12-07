package create_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/toooriii/tori/internal/domain/trip"
	"github.com/toooriii/tori/internal/usecase/trip/create"
)

type commandRepoStub struct {
	seen map[uuid.UUID]uuid.UUID
}

func (s *commandRepoStub) Save(
	_ context.Context,
	commandID uuid.UUID,
	tripID uuid.UUID,
) (bool, error) {
	if _, exists := s.seen[commandID]; exists {
		return false, nil
	}

	s.seen[commandID] = tripID

	return true, nil
}

func TestCommandUseCase_Duplicate(t *testing.T) {
	ctrl := gomock.NewController(t)

	trips := NewMocktripRepository(ctrl)
	idem := NewMockidempotencyRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	commands := &commandRepoStub{
		seen: make(map[uuid.UUID]uuid.UUID),
	}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(txPassthrough()).
		Times(2)

	trips.EXPECT().
		Save(gomock.Any(), gomock.Any()).
		Return(nil).
		Times(1)

	trips.EXPECT().
		AddHistory(
			gomock.Any(),
			gomock.Any(),
			nil,
			"active",
			"trip created",
		).
		Return(nil).
		Times(1)

	uc := create.NewCommand(
		create.New(trips, idem, tx),
		commands,
	)

	id := uuid.New()
	in := validInput()

	duplicate, err := uc.Do(context.Background(), id, in)

	if err != nil || duplicate {
		t.Fatalf("duplicate=%v err=%v", duplicate, err)
	}

	duplicate, err = uc.Do(context.Background(), id, in)

	if err != nil || !duplicate {
		t.Fatalf("duplicate=%v err=%v", duplicate, err)
	}

	if len(commands.seen) != 1 {
		t.Fatal("unexpected command count")
	}
}

func TestCommandUseCase_DriverBusy(t *testing.T) {
	ctrl := gomock.NewController(t)

	trips := NewMocktripRepository(ctrl)
	idem := NewMockidempotencyRepository(ctrl)
	tx := NewMocktxManager(ctrl)

	commands := &commandRepoStub{
		seen: make(map[uuid.UUID]uuid.UUID),
	}

	tx.EXPECT().
		Do(gomock.Any(), gomock.Any()).
		DoAndReturn(txPassthrough())

	trips.EXPECT().
		Save(gomock.Any(), gomock.Any()).
		Return(trip.ErrDriverBusy)

	uc := create.NewCommand(
		create.New(trips, idem, tx),
		commands,
	)

	duplicate, err := uc.Do(
		context.Background(),
		uuid.New(),
		validInput(),
	)

	if duplicate || !errors.Is(err, trip.ErrDriverBusy) {
		t.Fatalf("duplicate=%v err=%v", duplicate, err)
	}
}
