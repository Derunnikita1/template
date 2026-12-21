package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Resilience struct {
	breaker                   metric.Int64Counter
	retry, limiter, published metric.Int64Counter
	pending                   metric.Int64Gauge
	age                       metric.Float64Histogram
}

func NewResilience(m metric.Meter) (*Resilience, error) {
	r := new(Resilience)
	var err error
	if r.retry, err = m.Int64Counter("tripgo.retry.attempts"); err != nil {
		return nil, fmt.Errorf("retry metric: %w", err)
	}
	if r.limiter, err = m.Int64Counter("tripgo.ratelimit.decisions"); err != nil {
		return nil, fmt.Errorf("limiter metric: %w", err)
	}
	if r.published, err = m.Int64Counter("tripgo.outbox.published"); err != nil {
		return nil, fmt.Errorf("outbox metric: %w", err)
	}
	if r.pending, err = m.Int64Gauge("tripgo.outbox.pending"); err != nil {
		return nil, fmt.Errorf("outbox pending metric: %w", err)
	}
	if r.age, err = m.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s")); err != nil {
		return nil, fmt.Errorf("outbox age metric: %w", err)
	}
	if r.breaker, err = m.Int64Counter("tripgo.circuit_breaker.transitions"); err != nil {
		return nil, fmt.Errorf("circuit breaker metric: %w", err)
	}
	return r, nil
}

func (r *Resilience) Retry(ctx context.Context, operation, outcome string) {
	r.retry.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}

func (r *Resilience) Limit(ctx context.Context, result string) {
	r.limiter.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push"), attribute.String("result", result)))
}

func (r *Resilience) OutboxPublished(ctx context.Context, result string) {
	r.published.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (r *Resilience) OutboxPending(ctx context.Context, count int64, age float64) {
	r.pending.Record(ctx, count)
	r.age.Record(ctx, age)
}

func (r *Resilience) BreakerTransition(ctx context.Context, from, to string) {
	r.breaker.Add(ctx, 1, metric.WithAttributes(attribute.String("from", from), attribute.String("to", to)))
}
