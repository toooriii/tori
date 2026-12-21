package breaker

import (
	"fmt"
	"sync"
	"time"
)

type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half-open"
)

type Result int

const (
	Ignored Result = iota
	Success
	Failure
)

type Config struct {
	FailureThreshold int
	SuccessThreshold int
	Cooldown         time.Duration
}

func (c Config) Validate() error {
	if c.FailureThreshold < 1 {
		return fmt.Errorf("failure threshold must be positive")
	}

	if c.SuccessThreshold < 1 {
		return fmt.Errorf("success threshold must be positive")
	}

	if c.Cooldown <= 0 {
		return fmt.Errorf("cooldown must be positive")
	}

	return nil
}

type Breaker struct {
	mu           sync.Mutex
	cfg          Config
	state        State
	failures     int
	successes    int
	openedAt     time.Time
	probeActive  bool
	generation   uint64
	now          func() time.Time
	onTransition func(State, State)
}

func New(
	cfg Config,
	onTransition func(State, State),
) (*Breaker, error) {
	return newBreaker(cfg, time.Now, onTransition)
}

func newBreaker(
	cfg Config,
	now func() time.Time,
	onTransition func(State, State),
) (*Breaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Breaker{
		cfg:          cfg,
		state:        Closed,
		now:          now,
		onTransition: onTransition,
	}, nil
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state
}

func (b *Breaker) Acquire() (func(Result), bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == Open {
		if b.now().Sub(b.openedAt) < b.cfg.Cooldown {
			return nil, false
		}

		b.transition(HalfOpen)
	}

	if b.state == HalfOpen {
		if b.probeActive {
			return nil, false
		}

		b.probeActive = true
	}

	generation := b.generation

	var once sync.Once

	return func(result Result) {
		once.Do(func() {
			b.complete(generation, result)
		})
	}, true
}

func (b *Breaker) complete(
	generation uint64,
	result Result,
) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}

	switch b.state {
	case Closed:
		switch result {
		case Success:
			b.failures = 0

		case Failure:
			b.failures++

			if b.failures >= b.cfg.FailureThreshold {
				b.transition(Open)
			}
		}

	case HalfOpen:
		b.probeActive = false

		switch result {
		case Success:
			b.successes++

			if b.successes >= b.cfg.SuccessThreshold {
				b.transition(Closed)
			}

		case Failure:
			b.transition(Open)
		}
	}
}

func (b *Breaker) transition(next State) {
	previous := b.state

	b.state = next
	b.generation++
	b.failures = 0
	b.successes = 0
	b.probeActive = false

	if next == Open {
		b.openedAt = b.now()
	}

	if b.onTransition != nil {
		b.onTransition(previous, next)
	}
}
