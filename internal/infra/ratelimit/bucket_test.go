package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBucket_Burst(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBucket(10, 4, func() time.Time {
		return now
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 4; i++ {
		if !b.Allow() {
			t.Fatalf("request %d unexpectedly rejected", i)
		}
	}

	if b.Allow() {
		t.Fatal("burst limit exceeded")
	}
}

func TestBucket_Rate(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBucket(10, 1, func() time.Time {
		return now
	})
	if err != nil {
		t.Fatal(err)
	}

	if !b.Allow() {
		t.Fatal("initial token expected")
	}

	allowed := 0

	for i := 0; i < 100; i++ {
		now = now.Add(10 * time.Millisecond)

		if b.Allow() {
			allowed++
		}
	}

	if allowed < 9 || allowed > 10 {
		t.Fatalf("allowed = %d, want approximately 10", allowed)
	}
}

func TestBucket_Refill(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBucket(10, 2, func() time.Time {
		return now
	})
	if err != nil {
		t.Fatal(err)
	}

	b.Allow()
	b.Allow()

	if b.Allow() {
		t.Fatal("bucket should be empty")
	}

	now = now.Add(100 * time.Millisecond)

	if !b.Allow() {
		t.Fatal("expected refilled token")
	}

	if b.Allow() {
		t.Fatal("only one token should be available")
	}
}

func TestBucket_Concurrent(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBucket(10, 40, func() time.Time {
		return now
	})
	if err != nil {
		t.Fatal(err)
	}

	var allowed atomic.Int64
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			if b.Allow() {
				allowed.Add(1)
			}
		}()
	}

	wg.Wait()

	if got := allowed.Load(); got != 40 {
		t.Fatalf("allowed = %d, want 40", got)
	}
}
