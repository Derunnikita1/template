package resilience

import (
	"context"
	"sync"
	"time"
)

type BreakerConfig struct {
	Failures, Successes int
	Cooldown            time.Duration
}

type Breaker struct {
	mu                  sync.Mutex
	config              BreakerConfig
	now                 func() time.Time
	observe             func(context.Context, string, string)
	state               string
	generation          uint64
	failures, successes int
	probe               bool
	reopenAt            time.Time
}

const (
	breakerClosed   = "closed"
	breakerOpen     = "open"
	breakerHalfOpen = "half-open"
)

func NewBreaker(config BreakerConfig, now func() time.Time, observe func(context.Context, string, string)) *Breaker {
	return &Breaker{config: config, now: now, observe: observe, state: breakerClosed}
}

type Outcome uint8

const (
	Ignored Outcome = iota
	Succeeded
	Failed
)

// Acquire returns a completion callback for an admitted attempt.
func (b *Breaker) Acquire(ctx context.Context) (func(Outcome), bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == breakerOpen {
		if b.now().Before(b.reopenAt) {
			return nil, false
		}
		b.transition(ctx, breakerHalfOpen)
	}
	if b.state == breakerHalfOpen {
		if b.probe {
			return nil, false
		}
		b.probe = true
	}
	generation := b.generation
	var once sync.Once
	return func(outcome Outcome) { once.Do(func() { b.complete(ctx, generation, outcome) }) }, true
}

func (b *Breaker) complete(ctx context.Context, generation uint64, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if generation != b.generation {
		return
	}
	b.probe = false
	switch b.state {
	case breakerClosed:
		switch outcome {
		case Succeeded:
			b.failures = 0
		case Failed:
			b.failures++
			if b.failures >= b.config.Failures {
				b.transition(ctx, breakerOpen)
			}
		}
	case breakerHalfOpen:
		switch outcome {
		case Failed:
			b.transition(ctx, breakerOpen)
		case Succeeded:
			b.successes++
			if b.successes >= b.config.Successes {
				b.transition(ctx, breakerClosed)
			}
		}
	}
}

func (b *Breaker) transition(ctx context.Context, to string) {
	from := b.state
	b.state = to
	b.generation++
	b.failures, b.successes = 0, 0
	b.probe = false
	if to == breakerOpen {
		b.reopenAt = b.now().Add(b.config.Cooldown)
	}
	b.observe(ctx, from, to)
}
