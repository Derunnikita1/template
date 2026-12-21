package resilience

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreakerRecovery(t *testing.T) {
	for _, failProbe := range []bool{false, true} {
		now := time.Unix(1, 0)
		var transitions []string
		b := NewBreaker(BreakerConfig{Failures: 2, Successes: 2, Cooldown: time.Second}, func() time.Time { return now },
			func(_ context.Context, from, to string) { transitions = append(transitions, from+"->"+to) })
		admit := func() func(Outcome) {
			f, ok := b.Acquire(t.Context())
			if !ok {
				t.Fatal("attempt rejected")
			}
			return f
		}
		reject := func() {
			if _, ok := b.Acquire(t.Context()); ok {
				t.Fatal("attempt admitted")
			}
		}
		stale := admit()
		admit()(Failed)
		admit()(Failed)
		reject()
		stale(Succeeded)
		reject()
		now = now.Add(time.Second)
		probe := admit()
		reject()
		wanted := []string{"closed->open", "open->half-open"}
		if failProbe {
			probe(Failed)
			reject()
			wanted = append(wanted, "half-open->open")
		} else {
			probe(Succeeded)
			admit()(Ignored)
			admit()(Succeeded)
			admit()(Succeeded)
			wanted = append(wanted, "half-open->closed")
		}
		if !reflect.DeepEqual(transitions, wanted) {
			t.Fatalf("transitions %v want %v", transitions, wanted)
		}
	}
}

func TestBreakerOnlyOneConcurrentProbe(t *testing.T) {
	now := time.Unix(1, 0)
	b := NewBreaker(BreakerConfig{Failures: 1, Successes: 1, Cooldown: time.Second}, func() time.Time { return now }, func(context.Context, string, string) {})
	complete, _ := b.Acquire(t.Context())
	complete(Failed)
	now = now.Add(time.Second)
	var count atomic.Int32
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			if _, allowed := b.Acquire(t.Context()); allowed {
				count.Add(1)
			}
		})
	}
	workers.Wait()
	if count.Load() != 1 {
		t.Fatalf("admitted %d probes", count.Load())
	}
}
