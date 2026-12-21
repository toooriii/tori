package outbox

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/toooriii/tori/internal/config"
	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/infra/retry"
	repo "github.com/toooriii/tori/internal/repository/outbox"
)

type shutdownRepo struct {
	started chan struct{}
}

func (r shutdownRepo) Pending(
	ctx context.Context,
	_ time.Time,
	_ int,
) ([]repo.Event, error) {
	close(r.started)

	<-ctx.Done()

	return nil, ctx.Err()
}

func (shutdownRepo) MarkPublished(
	context.Context,
	uuid.UUID,
	time.Time,
) error {
	return nil
}

func (shutdownRepo) MarkFailed(
	context.Context,
	uuid.UUID,
	time.Time,
	string,
) error {
	return nil
}

func (shutdownRepo) CountPending(
	ctx context.Context,
) (int64, error) {
	return 0, ctx.Err()
}

type shutdownTx struct{}

func (shutdownTx) Do(
	ctx context.Context,
	fn func(context.Context) error,
) error {
	return fn(ctx)
}

type shutdownProducer struct{}

func (shutdownProducer) PublishTripCompleted(
	context.Context,
	event.TripCompletedEvent,
) error {
	return nil
}

func TestPublisher_Shutdown(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	started := make(chan struct{})
	done := make(chan struct{})

	p, err := New(
		shutdownRepo{started: started},
		shutdownTx{},
		shutdownProducer{},
		config.Outbox{
			PollInterval: time.Second,
			BatchSize:    100,
		},
		retry.Policy{
			MaxAttempts: 3,
			Initial:     100 * time.Millisecond,
			Max:         2 * time.Second,
			Multiplier:  2,
			Jitter:      0.2,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		defer close(done)
		p.Run(ctx)
	}()

	<-started

	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publisher did not stop after cancellation")
	}
}
