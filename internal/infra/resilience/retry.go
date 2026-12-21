package resilience

import (
	"context"
	"math"
	"math/rand/v2"
	"time"
)

type Policy struct {
	Attempts           int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
}

func (p Policy) Delay(attempt int, random float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	return time.Duration(min(float64(p.Max), base*(1+p.Jitter*(2*random-1))))
}

type (
	Decision func(error) (retry bool, delay time.Duration)
	Observe  func(context.Context, string, string)
)

func (p Policy) Do(ctx context.Context, operation string, decide Decision, observe Observe, call func(context.Context) error) error {
	return p.run(ctx, operation, decide, observe, call, wait, rand.Float64)
}

func (p Policy) run(ctx context.Context, operation string, decide Decision, observe Observe, call func(context.Context) error, sleep func(context.Context, time.Duration) error, random func() float64) error {
	var err error
	for attempt := 0; attempt < max(1, p.Attempts); attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			observe(ctx, operation, "retry")
		}
		err = call(ctx)
		if err == nil {
			observe(ctx, operation, "success")
			return nil
		}
		retry, delay := decide(err)
		if !retry {
			return err
		}
		if attempt+1 >= p.Attempts {
			break
		}
		if delay < 0 {
			delay = p.Delay(attempt, random())
		}
		if deadline, ok := ctx.Deadline(); ok && delay >= time.Until(deadline) {
			break
		}
		if err := sleep(ctx, delay); err != nil {
			observe(ctx, operation, "exhausted")
			return err
		}
	}
	observe(ctx, operation, "exhausted")
	return err
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p Policy) JitteredDelay(attempt int) time.Duration {
	//nolint:gosec // Backoff jitter does not require cryptographic randomness.
	return p.Delay(attempt, rand.Float64())
}
