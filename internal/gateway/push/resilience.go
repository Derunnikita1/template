package push

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Derunnikita1/template/internal/generated/push/v1"
	"github.com/Derunnikita1/template/internal/infra/resilience"
)

type resilienceMetrics interface {
	Retry(ctx context.Context, operation, outcome string)
	Limit(ctx context.Context, result string)
}

type Resilient struct {
	gateway *Gateway
	policy  resilience.Policy
	bucket  *resilience.Bucket
	breaker *resilience.Breaker
	metrics resilienceMetrics
}

func WithResilience(g *Gateway, p resilience.Policy, b *resilience.Bucket, breaker *resilience.Breaker, m resilienceMetrics) *Resilient {
	return &Resilient{gateway: g, policy: p, bucket: b, breaker: breaker, metrics: m}
}

func (g *Resilient) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.gateway.timeout)
	defer cancel()
	req := positionRequest(tripID, driverID)
	var header, trailer metadata.MD
	return g.policy.Do(ctx, "push", func(err error) (bool, time.Duration) {
		return pushRetry(err, metadata.Join(header, trailer), time.Now())
	}, g.metrics.Retry, func(ctx context.Context) error {
		header, trailer = nil, nil
		complete, admitted := g.breaker.Acquire(ctx)
		if !admitted {
			return fmt.Errorf("push circuit breaker is open or probing")
		}
		outcome := resilience.Ignored
		defer func() { complete(outcome) }()
		if !g.bucket.Allow() {
			g.metrics.Limit(ctx, "throttled")
			return fmt.Errorf("local push rate limit exceeded")
		}
		g.metrics.Limit(ctx, "allowed")
		attempt, stop := context.WithTimeout(ctx, g.gateway.timeout/time.Duration(g.policy.Attempts))
		defer stop()
		err := g.gateway.send(attempt, req, grpc.Header(&header), grpc.Trailer(&trailer))
		if err == nil {
			outcome = resilience.Succeeded
		} else if retry, _ := pushRetry(err, metadata.Join(header, trailer), time.Now()); ctx.Err() == nil && retry {
			outcome = resilience.Failed
		}
		return err
	})
}

func positionRequest(tripID, driverID uuid.UUID) *pushv1.SendPushRequest {
	return &pushv1.SendPushRequest{
		RequestId: uuid.NewString(), RecipientId: driverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": tripID.String()},
	}
}

func pushRetry(err error, trailer metadata.MD, now time.Time) (bool, time.Duration) {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true, -1
	case codes.ResourceExhausted:
		for _, value := range trailer.Get("retry-after") {
			if seconds, e := strconv.ParseInt(value, 10, 32); e == nil && seconds >= 0 {
				return true, time.Duration(seconds) * time.Second
			}
			if at, e := http.ParseTime(value); e == nil {
				return true, max(0, at.Sub(now))
			}
		}
		for _, detail := range status.Convert(err).Details() {
			if info, ok := detail.(*errdetails.RetryInfo); ok && info.GetRetryDelay() != nil && info.GetRetryDelay().CheckValid() == nil {
				return true, max(0, info.GetRetryDelay().AsDuration())
			}
		}
		return true, -1
	default:
		return false, 0
	}
}
