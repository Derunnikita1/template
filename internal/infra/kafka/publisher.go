package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type publishMetrics interface {
	Publish(ctx context.Context, topic string, seconds float64)
}

type Publisher struct {
	client  *kgo.Client
	timeout time.Duration
	metrics publishMetrics
	tracer  trace.Tracer
}

func NewPublisher(brokers []string, timeout time.Duration, metrics publishMetrics, tracer trace.Tracer) (*Publisher, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.DisableIdempotentWrite(),
		kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordRetries(0), kgo.RecordDeliveryTimeout(timeout))
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Publisher{client: client, timeout: timeout, metrics: metrics, tracer: tracer}, nil
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, "publish "+record.Topic, trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()

	carrier := make(propagation.MapCarrier)
	(propagation.TraceContext{}).Inject(ctx, carrier)
	for key, value := range carrier {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	start := time.Now()
	err := p.client.ProduceSync(ctx, record).FirstErr()
	p.metrics.Publish(ctx, record.Topic, time.Since(start).Seconds())
	if err != nil {
		span.RecordError(err)
	}
	return err
}

func (p *Publisher) Close() {
	p.client.Close()
}
