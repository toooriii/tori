package retry

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"time"
)

type Policy struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

func (p Policy) Validate() error {
	switch {
	case p.MaxAttempts < 1:
		return errors.New("max attempts must be >= 1")

	case p.Initial <= 0 || p.Max < p.Initial:
		return errors.New("invalid backoff duration")

	case math.IsNaN(p.Multiplier),
		math.IsInf(p.Multiplier, 0),
		p.Multiplier < 1:
		return errors.New("multiplier must be >= 1")

	case math.IsNaN(p.Jitter),
		p.Jitter < 0,
		p.Jitter > 1:
		return errors.New("jitter must be in [0, 1]")
	}

	return nil
}

func (p Policy) Delay(attempt int, random float64) time.Duration {
	attempt = max(attempt, 0)
	random = max(0, min(random, 1))

	delay := float64(p.Initial) *
		math.Pow(p.Multiplier, float64(attempt))

	delay = min(delay, float64(p.Max))

	factor := 1 + p.Jitter*(2*random-1)
	delay *= factor

	if delay >= float64(p.Max) {
		return p.Max
	}

	return time.Duration(delay)
}

type Decision struct {
	Retry bool
	After *time.Duration
}

type Runner struct {
	Policy Policy
	Wait   func(context.Context, time.Duration) error
	Random func() float64
}

func (r Runner) Do(
	ctx context.Context,
	decide func(error) Decision,
	operation func(context.Context, int) error,
) error {
	if err := r.Policy.Validate(); err != nil {
		return err
	}

	wait := r.Wait
	if wait == nil {
		wait = waitContext
	}

	random := r.Random
	if random == nil {
		random = rand.Float64
	}

	for attempt := 1; attempt <= r.Policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := operation(ctx, attempt)
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		decision := decide(err)

		if !decision.Retry || attempt == r.Policy.MaxAttempts {
			return err
		}

		delay := r.Policy.Delay(attempt-1, random())

		if decision.After != nil {
			delay = *decision.After
		}

		if err := wait(ctx, delay); err != nil {
			return err
		}
	}

	return nil
}

func waitContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(max(delay, 0))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()

	case <-timer.C:
		return ctx.Err()
	}
}
