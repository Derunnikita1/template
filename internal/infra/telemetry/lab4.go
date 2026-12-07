package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type MessagingRPC struct {
	server, client, publish metric.Float64Histogram
	events, commands        metric.Int64Counter
	lag                     metric.Int64Gauge
}

func NewMessagingRPC(meter metric.Meter) (*MessagingRPC, error) {
	result := new(MessagingRPC)
	histograms := []struct {
		name   string
		target *metric.Float64Histogram
	}{
		{"rpc.server.duration", &result.server},
		{"rpc.client.duration", &result.client},
		{"messaging.publish.duration", &result.publish},
	}
	for _, histogram := range histograms {
		value, err := meter.Float64Histogram(histogram.name, metric.WithUnit("s"))
		if err != nil {
			return nil, fmt.Errorf("create %s: %w", histogram.name, err)
		}
		*histogram.target = value
	}
	counters := []struct {
		name   string
		target *metric.Int64Counter
	}{
		{"tripgo.events.published", &result.events},
		{"tripgo.commands.consumed", &result.commands},
	}
	for _, counter := range counters {
		value, err := meter.Int64Counter(counter.name, metric.WithUnit("{message}"))
		if err != nil {
			return nil, fmt.Errorf("create %s: %w", counter.name, err)
		}
		*counter.target = value
	}
	lag, err := meter.Int64Gauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, fmt.Errorf("create consumer lag gauge: %w", err)
	}
	result.lag = lag
	return result, nil
}

func (m *MessagingRPC) RPCServer(ctx context.Context, method, code string, seconds float64) {
	m.server.Record(ctx, seconds, rpcAttributes(method, code))
}

func (m *MessagingRPC) RPCClient(ctx context.Context, method, code string, seconds float64) {
	m.client.Record(ctx, seconds, rpcAttributes(method, code))
}

func rpcAttributes(method, code string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("rpc.method", method), attribute.String("rpc.grpc.status_code", code))
}

func (m *MessagingRPC) Publish(ctx context.Context, topic string, seconds float64) {
	m.publish.Record(ctx, seconds, metric.WithAttributes(attribute.String("messaging.destination.name", topic)))
}

func (m *MessagingRPC) Event(ctx context.Context, eventType, result string) {
	m.events.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", eventType), attribute.String("result", result)))
}

func (m *MessagingRPC) Command(ctx context.Context, result string) {
	m.commands.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *MessagingRPC) Lag(ctx context.Context, lag int64) {
	m.lag.Record(ctx, lag)
}
