package push

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/Derunnikita1/template/internal/generated/push/v1"
)

type metrics interface {
	RPCClient(ctx context.Context, method, code string, seconds float64)
}

type Gateway struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
	metrics metrics
	tracer  trace.Tracer
	log     *slog.Logger
}

func New(addr string, timeout time.Duration, metrics metrics, tracer trace.Tracer, log *slog.Logger) (*Gateway, error) {
	// The local course stub exposes plaintext gRPC.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	return &Gateway{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout,
		metrics: metrics, tracer: tracer, log: log,
	}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	method := pushv1.PushService_SendPush_FullMethodName
	ctx, span := g.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	carrier := make(propagation.MapCarrier)
	(propagation.TraceContext{}).Inject(ctx, carrier)
	for name, value := range carrier {
		ctx = metadata.AppendToOutgoingContext(ctx, name, value)
	}

	start := time.Now()
	_, err := g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId: uuid.NewString(), RecipientId: driverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": tripID.String()},
	})
	code := status.Code(err).String()
	g.metrics.RPCClient(ctx, method, code, time.Since(start).Seconds())
	if err != nil {
		span.RecordError(err)
		g.log.DebugContext(ctx, "push gRPC call failed", "rpc.grpc.status_code", code)
		return fmt.Errorf("send push (%s): %w", code, err)
	}
	return nil
}

func (g *Gateway) Close() error {
	return g.conn.Close()
}
