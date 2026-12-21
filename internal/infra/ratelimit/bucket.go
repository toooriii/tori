package ratelimit

import (
	"fmt"
	"math"
	"sync"
	"time"
)

type Bucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

func New(rps float64, burst int) (*Bucket, error) {
	return newBucket(rps, burst, time.Now)
}

func newBucket(
	rps float64,
	burst int,
	now func() time.Time,
) (*Bucket, error) {
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) {
		return nil, fmt.Errorf("rps must be positive and finite")
	}

	if burst < 1 {
		return nil, fmt.Errorf("burst must be positive")
	}

	return &Bucket{
		rate:   rps,
		burst:  float64(burst),
		tokens: float64(burst),
		last:   now(),
		now:    now,
	}, nil
}

func (b *Bucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()

	if now.After(b.last) {
		elapsed := now.Sub(b.last).Seconds()

		b.tokens = min(
			b.burst,
			b.tokens+elapsed*b.rate,
		)

		b.last = now
	}

	if b.tokens < 1 {
		return false
	}

	b.tokens--

	return true
}
