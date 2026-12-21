package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	p := Policy{Attempts: 4, Initial: 100 * time.Millisecond, Max: 250 * time.Millisecond, Multiplier: 2, Jitter: 0.2}
	for i, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 250 * time.Millisecond} {
		if got := p.Delay(i, .5); got != want {
			t.Fatalf("delay %d = %s want %s", i, got, want)
		}
	}
	if p.Delay(0, 0) != 80*time.Millisecond || p.Delay(0, 1) != 120*time.Millisecond {
		t.Fatal("jitter bounds")
	}
}

func TestRetryStops(t *testing.T) {
	p := Policy{Attempts: 3, Initial: time.Second, Max: time.Second, Multiplier: 2}
	failure := errors.New("failure")
	for _, retry := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := p.run(ctx, "test", func(error) (bool, time.Duration) { return retry, -1 }, func(context.Context, string, string) {},
			func(context.Context) error { calls++; return failure },
			func(ctx context.Context, d time.Duration) error { cancel(); return wait(ctx, d) }, func() float64 { return .5 })
		cancel()
		want := failure
		if retry {
			want = context.Canceled
		}
		if calls != 1 || !errors.Is(err, want) {
			t.Fatalf("calls=%d err=%v", calls, err)
		}
	}
}

func TestBucketRefillAndConcurrency(t *testing.T) {
	now := time.Unix(1, 0)
	b := NewBucket(10, 4, func() time.Time { return now })
	var allowed atomic.Int32
	var workers sync.WaitGroup
	for range 64 {
		workers.Go(func() {
			if b.Allow() {
				allowed.Add(1)
			}
		})
	}
	workers.Wait()
	if allowed.Load() != 4 {
		t.Fatalf("burst %d", allowed.Load())
	}
	for range 10 {
		now = now.Add(100 * time.Millisecond)
		if !b.Allow() || b.Allow() {
			t.Fatal("expected one token per 100 ms")
		}
	}
}

func TestRetryUsesServerDelayAndStopsAtLimit(t *testing.T) {
	policy := Policy{Attempts: 3, Initial: time.Second, Max: 2 * time.Second, Multiplier: 2}
	failure := errors.New("limited")
	calls, waits := 0, 0
	err := policy.run(t.Context(), "test",
		func(error) (bool, time.Duration) { return true, 4 * time.Second },
		func(context.Context, string, string) {},
		func(context.Context) error { calls++; return failure },
		func(_ context.Context, delay time.Duration) error {
			waits++
			if delay != 4*time.Second {
				t.Fatalf("wait = %s, want server delay of 4s", delay)
			}
			return nil
		}, func() float64 { return .5 })
	if calls != 3 || waits != 2 || !errors.Is(err, failure) {
		t.Fatalf("calls=%d waits=%d err=%v", calls, waits, err)
	}
}
