//go:build integration

package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/toooriii/tori/internal/config"
	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/domain/trip"
	"github.com/toooriii/tori/internal/infra/postgres/transaction"
	"github.com/toooriii/tori/internal/infra/retry"
	"github.com/toooriii/tori/internal/model"
	outboxRepo "github.com/toooriii/tori/internal/repository/outbox"
	tripRepo "github.com/toooriii/tori/internal/repository/trip"
	finishUC "github.com/toooriii/tori/internal/usecase/trip/finish"
)

type fakeProducer func(context.Context, event.TripCompletedEvent) error

func (f fakeProducer) PublishTripCompleted(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	return f(ctx, e)
}

type noSubscriptions struct{}

func (noSubscriptions) Finish(uuid.UUID) {}

type failingOutbox struct {
	repo *outboxRepo.Repository
	err  error
}

func (f failingOutbox) Save(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	if err := f.repo.Save(ctx, e); err != nil {
		return err
	}

	return f.err
}

func setupDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Fatal("DATABASE_URL is required")
	}

	ctx := context.Background()

	base, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(base.Close)

	schema := "outbox_test_" +
		strings.ReplaceAll(uuid.NewString(), "-", "")

	quoted := pgx.Identifier{schema}.Sanitize()

	if _, err := base.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		if _, err := base.Exec(
			ctx,
			"DROP SCHEMA "+quoted+" CASCADE",
		); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}

	cfg.ConnConfig.RuntimeParams["search_path"] = schema

	db := stdlib.OpenDB(*cfg.ConnConfig)
	defer db.Close()

	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatal(err)
	}

	if err := goose.Up(db, "../../../migrations"); err != nil {
		t.Fatal(err)
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(pool.Close)

	var tableCount int

	err = pool.QueryRow(ctx, `
SELECT COUNT(*)
FROM information_schema.tables
WHERE table_schema = $1
  AND table_name IN ('trips', 'outbox_events')
`, schema).Scan(&tableCount)
	if err != nil {
		t.Fatal(err)
	}

	if tableCount != 2 {
		t.Fatal("migrations were not applied to isolated test schema")
	}

	return pool
}

type fixture struct {
	ctx    context.Context
	pool   *pgxpool.Pool
	tx     *transaction.Manager
	trips  *tripRepo.TripRepository
	events *outboxRepo.Repository
	log    *slog.Logger
	cfg    config.Outbox
	policy retry.Policy
	now    time.Time
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	pool := setupDatabase(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)

	t.Cleanup(cancel)

	tx := transaction.New(pool, pgx.ReadCommitted)

	return &fixture{
		ctx:    ctx,
		pool:   pool,
		tx:     tx,
		trips:  tripRepo.New(tx),
		events: outboxRepo.New(tx),
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		cfg: config.Outbox{
			PollInterval: time.Second,
			BatchSize:    100,
		},
		policy: retry.Policy{
			MaxAttempts: 3,
			Initial:     100 * time.Millisecond,
			Max:         2 * time.Second,
			Multiplier:  2,
			Jitter:      0.2,
		},
		now: time.Now().UTC().Truncate(time.Microsecond),
	}
}

func (f *fixture) newTrip(t *testing.T) uuid.UUID {
	t.Helper()

	id := uuid.New()

	err := f.trips.Save(f.ctx, model.Trip{
		ID:        id,
		UserID:    uuid.New(),
		DriverID:  uuid.New(),
		Start:     model.Point{Latitude: 59.93, Longitude: 30.31},
		End:       model.Point{Latitude: 59.95, Longitude: 30.35},
		Price:     1500,
		Status:    trip.StatusActive,
		StartedAt: f.now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}

	return id
}

func (f *fixture) finishTrip(t *testing.T, id uuid.UUID) {
	t.Helper()

	uc := finishUC.New(
		f.trips,
		f.tx,
		f.events,
		noSubscriptions{},
	)

	if _, err := uc.Do(f.ctx, id, f.now); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) newPublisher(
	t *testing.T,
	producer fakeProducer,
) *Publisher {
	t.Helper()

	p, err := New(
		f.events,
		f.tx,
		producer,
		f.cfg,
		f.policy,
		f.log,
	)
	if err != nil {
		t.Fatal(err)
	}

	return p
}

func TestOutboxIntegration_Rollback(t *testing.T) {
	f := newFixture(t)

	id := f.newTrip(t)
	failure := errors.New("outbox failure")

	uc := finishUC.New(
		f.trips,
		f.tx,
		failingOutbox{
			repo: f.events,
			err:  failure,
		},
		noSubscriptions{},
	)

	_, err := uc.Do(f.ctx, id, f.now)
	if !errors.Is(err, failure) {
		t.Fatalf("expected rollback error, got %v", err)
	}

	got, err := f.trips.Get(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}

	if got.Status != trip.StatusActive {
		t.Fatal("trip update was not rolled back")
	}

	count, err := f.events.CountPending(f.ctx)
	if err != nil {
		t.Fatal(err)
	}

	if count != 0 {
		t.Fatalf("outbox insert was not rolled back: %d", count)
	}
}

func TestOutboxIntegration_AtomicCommit(t *testing.T) {
	f := newFixture(t)

	id := f.newTrip(t)
	f.finishTrip(t, id)

	got, err := f.trips.Get(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}

	if got.Status != trip.StatusCompleted {
		t.Fatal("trip must be completed")
	}

	count, err := f.events.CountPending(f.ctx)
	if err != nil {
		t.Fatal(err)
	}

	if count != 1 {
		t.Fatalf("pending = %d, want 1", count)
	}

	var eventType string
	var aggregateID uuid.UUID

	err = f.pool.QueryRow(f.ctx, `
SELECT event_type, aggregate_id
FROM outbox_events
WHERE aggregate_id = $1
`, id).Scan(&eventType, &aggregateID)
	if err != nil {
		t.Fatal(err)
	}

	if eventType != event.TripCompletedType || aggregateID != id {
		t.Fatal("unexpected saved event")
	}
}

func TestOutboxIntegration_FailureAndRecovery(t *testing.T) {
	f := newFixture(t)

	id := f.newTrip(t)
	f.finishTrip(t, id)

	available := false
	calls := 0

	var firstEventID uuid.UUID

	producer := fakeProducer(func(
		_ context.Context,
		e event.TripCompletedEvent,
	) error {
		calls++

		if firstEventID == uuid.Nil {
			firstEventID = e.EventID
		} else if firstEventID != e.EventID {
			t.Fatal("event ID changed between retries")
		}

		if !available {
			return errors.New("kafka unavailable")
		}

		return nil
	})

	p := f.newPublisher(t, producer)

	clock := time.Now().UTC().
		Add(time.Second).
		Truncate(time.Microsecond)

	p.now = func() time.Time {
		return clock
	}

	p.random = func() float64 {
		return 0.5
	}

	if err := p.ProcessBatch(f.ctx); err != nil {
		t.Fatal(err)
	}

	var attempts int
	var publishedAt *time.Time
	var nextAttempt time.Time

	err := f.pool.QueryRow(f.ctx, `
SELECT attempts, published_at, next_attempt_at
FROM outbox_events
WHERE aggregate_id = $1
`, id).Scan(
		&attempts,
		&publishedAt,
		&nextAttempt,
	)
	if err != nil {
		t.Fatal(err)
	}

	if attempts != 1 || publishedAt != nil {
		t.Fatal("failed event must remain pending")
	}

	expected := clock.Add(f.policy.Initial)

	if !nextAttempt.Equal(expected) {
		t.Fatalf(
			"unexpected next attempt: got %v, want %v",
			nextAttempt,
			expected,
		)
	}

	if err := p.ProcessBatch(f.ctx); err != nil {
		t.Fatal(err)
	}

	if calls != 1 {
		t.Fatal("event retried before next_attempt_at")
	}

	available = true
	clock = clock.Add(time.Second)

	if err := p.ProcessBatch(f.ctx); err != nil {
		t.Fatal(err)
	}

	count, err := f.events.CountPending(f.ctx)
	if err != nil {
		t.Fatal(err)
	}

	if count != 0 || calls != 2 {
		t.Fatalf("pending = %d, calls = %d", count, calls)
	}

	err = f.pool.QueryRow(f.ctx, `
SELECT published_at
FROM outbox_events
WHERE aggregate_id = $1
`, id).Scan(&publishedAt)
	if err != nil {
		t.Fatal(err)
	}

	if publishedAt == nil {
		t.Fatal("published_at must be set after recovery")
	}
}

func TestOutboxIntegration_ParallelPublishers(t *testing.T) {
	f := newFixture(t)

	id := f.newTrip(t)
	f.finishTrip(t, id)

	entered := make(chan struct{})
	release := make(chan struct{})

	var calls atomic.Int64

	producer := fakeProducer(func(
		ctx context.Context,
		_ event.TripCompletedEvent,
	) error {
		if calls.Add(1) == 1 {
			close(entered)

			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		return nil
	})

	p1 := f.newPublisher(t, producer)
	p2 := f.newPublisher(t, producer)

	done := make(chan error, 1)

	go func() {
		done <- p1.ProcessBatch(f.ctx)
	}()

	finished := false

	defer func() {
		if !finished {
			close(release)

			if err := <-done; err != nil {
				t.Errorf("first publisher: %v", err)
			}
		}
	}()

	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("first publisher did not start")
	}

	if err := p2.ProcessBatch(f.ctx); err != nil {
		t.Fatal(err)
	}

	if calls.Load() != 1 {
		t.Fatalf("event published %d times", calls.Load())
	}

	close(release)

	err := <-done
	finished = true

	if err != nil {
		t.Fatal(err)
	}

	count, err := f.events.CountPending(f.ctx)
	if err != nil {
		t.Fatal(err)
	}

	if count != 0 {
		t.Fatalf("pending = %d, want 0", count)
	}
}
