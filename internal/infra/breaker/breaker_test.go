package breaker

import (
	"testing"
	"time"
)

func TestBreaker_FullCycle(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBreaker(
		Config{
			FailureThreshold: 2,
			SuccessThreshold: 2,
			Cooldown:         10 * time.Second,
		},
		func() time.Time { return now },
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	if b.State() != Closed {
		t.Fatal("expected closed")
	}

	for i := 0; i < 2; i++ {
		complete, ok := b.Acquire()
		if !ok {
			t.Fatal("request rejected")
		}

		complete(Failure)
	}

	if b.State() != Open {
		t.Fatal("expected open")
	}

	if _, ok := b.Acquire(); ok {
		t.Fatal("open breaker allowed request")
	}

	now = now.Add(10 * time.Second)

	complete, ok := b.Acquire()
	if !ok {
		t.Fatal("expected probe request")
	}

	if b.State() != HalfOpen {
		t.Fatal("expected half-open")
	}

	if _, ok := b.Acquire(); ok {
		t.Fatal("concurrent probe allowed")
	}

	complete(Success)

	complete, ok = b.Acquire()
	if !ok {
		t.Fatal("expected second probe")
	}

	complete(Success)

	if b.State() != Closed {
		t.Fatal("expected closed after successful probes")
	}
}

func TestBreaker_FailedProbe(t *testing.T) {
	now := time.Unix(0, 0)

	b, err := newBreaker(
		Config{
			FailureThreshold: 1,
			SuccessThreshold: 1,
			Cooldown:         time.Second,
		},
		func() time.Time { return now },
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	complete, ok := b.Acquire()
	if !ok {
		t.Fatal("expected allowed request")
	}

	complete(Failure)

	now = now.Add(time.Second)

	complete, ok = b.Acquire()
	if !ok {
		t.Fatal("expected probe")
	}

	complete(Failure)

	if b.State() != Open {
		t.Fatal("failed probe should reopen breaker")
	}

	if _, ok := b.Acquire(); ok {
		t.Fatal("request should be rejected")
	}
}
