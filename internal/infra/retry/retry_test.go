package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testPolicy() Policy {
	return Policy{
		MaxAttempts: 3,
		Initial:     100 * time.Millisecond,
		Max:         2 * time.Second,
		Multiplier:  2,
		Jitter:      0.2,
	}
}

func TestPolicy_ExponentialBackoff(t *testing.T) {
	p := testPolicy()

	expected := []time.Duration{
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		2 * time.Second,
	}

	for attempt, want := range expected {
		got := p.Delay(attempt, 0.5)

		if got != want {
			t.Fatalf("attempt %d: got %v, want %v", attempt, got, want)
		}
	}
}

func TestPolicy_Jitter(t *testing.T) {
	p := testPolicy()

	for i := 0; i <= 100; i++ {
		random := float64(i) / 100
		got := p.Delay(0, random)

		if got < 80*time.Millisecond ||
			got > 120*time.Millisecond {
			t.Fatalf("delay outside jitter range: %v", got)
		}
	}
}

func TestRunner_SuccessAfterRetry(t *testing.T) {
	attempts := 0
	var delays []time.Duration

	r := Runner{
		Policy: testPolicy(),
		Random: func() float64 { return 0.5 },
		Wait: func(_ context.Context, d time.Duration) error {
			delays = append(delays, d)
			return nil
		},
	}

	err := r.Do(
		context.Background(),
		func(error) Decision {
			return Decision{Retry: true}
		},
		func(_ context.Context, _ int) error {
			attempts++

			if attempts < 3 {
				return errors.New("temporary error")
			}

			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}

	if len(delays) != 2 ||
		delays[0] != 100*time.Millisecond ||
		delays[1] != 200*time.Millisecond {
		t.Fatalf("unexpected delays: %v", delays)
	}
}

func TestRunner_MaxAttempts(t *testing.T) {
	attempts := 0
	failure := errors.New("service unavailable")

	r := Runner{
		Policy: testPolicy(),
		Random: func() float64 { return 0.5 },
		Wait: func(context.Context, time.Duration) error {
			return nil
		},
	}

	err := r.Do(
		context.Background(),
		func(error) Decision {
			return Decision{Retry: true}
		},
		func(_ context.Context, _ int) error {
			attempts++
			return failure
		},
	)

	if !errors.Is(err, failure) {
		t.Fatalf("unexpected error: %v", err)
	}

	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRunner_NonRetryableError(t *testing.T) {
	attempts := 0
	failure := errors.New("invalid request")

	r := Runner{
		Policy: testPolicy(),
		Wait: func(context.Context, time.Duration) error {
			t.Fatal("non-retryable error must not cause waiting")
			return nil
		},
	}

	err := r.Do(
		context.Background(),
		func(error) Decision {
			return Decision{Retry: false}
		},
		func(_ context.Context, _ int) error {
			attempts++
			return failure
		},
	)

	if !errors.Is(err, failure) {
		t.Fatalf("unexpected error: %v", err)
	}

	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRunner_Cancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	attempts := 0

	r := Runner{
		Policy: testPolicy(),
		Wait: func(ctx context.Context, _ time.Duration) error {
			cancel()
			return waitContext(ctx, time.Hour)
		},
	}

	err := r.Do(
		ctx,
		func(error) Decision {
			return Decision{Retry: true}
		},
		func(_ context.Context, _ int) error {
			attempts++
			return errors.New("temporary error")
		},
	)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}

	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRunner_RetryAfter(t *testing.T) {
	attempts := 0
	after := 5 * time.Second

	var waited time.Duration

	r := Runner{
		Policy: testPolicy(),
		Wait: func(_ context.Context, d time.Duration) error {
			waited = d
			return nil
		},
	}

	err := r.Do(
		context.Background(),
		func(error) Decision {
			return Decision{
				Retry: true,
				After: &after,
			}
		},
		func(_ context.Context, _ int) error {
			attempts++

			if attempts == 1 {
				return errors.New("rate limited")
			}

			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	if waited != after {
		t.Fatalf("wait = %v, want %v", waited, after)
	}
}
