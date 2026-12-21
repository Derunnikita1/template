package tripcommands

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Derunnikita1/template/internal/usecase/trip/create"
)

type Handler struct {
	creator   creator
	publisher publisher
	topic     string
	metrics   metrics
	tracer    trace.Tracer
	log       *slog.Logger
}

func New(creator creator, publisher publisher, dlqTopic string, metrics metrics, tracer trace.Tracer, log *slog.Logger) *Handler {
	return &Handler{creator: creator, publisher: publisher, topic: dlqTopic, metrics: metrics, tracer: tracer, log: log}
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	carrier := make(propagation.MapCarrier, len(record.Headers))
	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}
	ctx = (propagation.TraceContext{}).Extract(ctx, carrier)
	ctx, span := h.tracer.Start(ctx, "consume "+record.Topic, trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()

	commandID, input, err := decodeCommand(record.Value)
	if err != nil {
		return h.deadLetter(ctx, record, "invalid_command", err)
	}
	duplicate, err := h.creator.Execute(ctx, commandID, input)
	if err != nil {
		return h.deadLetter(ctx, record, "processing_failed", err)
	}
	result := "ok"
	if duplicate {
		result = "duplicate"
	}
	h.metrics.Command(ctx, result)
	return nil
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (p point) complete() bool {
	return p.Latitude != nil && p.Longitude != nil
}

func decodeCommand(value []byte) (uuid.UUID, create.Input, error) {
	var command struct {
		CommandID  uuid.UUID `json:"command_id"`
		UserID     uuid.UUID `json:"user_id"`
		DriverID   uuid.UUID `json:"driver_id"`
		StartPoint point     `json:"start_point"`
		EndPoint   point     `json:"end_point"`
		Price      *int64    `json:"price"`
		IssuedAt   time.Time `json:"issued_at"`
	}
	if err := json.Unmarshal(value, &command); err != nil {
		return uuid.Nil, create.Input{}, fmt.Errorf("decode JSON: %w", err)
	}
	if command.CommandID == uuid.Nil || command.UserID == uuid.Nil || command.DriverID == uuid.Nil {
		return uuid.Nil, create.Input{}, fmt.Errorf("command_id, user_id and driver_id must be nonzero UUIDs")
	}
	if !command.StartPoint.complete() || !command.EndPoint.complete() || command.Price == nil || command.IssuedAt.IsZero() {
		return uuid.Nil, create.Input{}, fmt.Errorf("start_point, end_point, price and issued_at are required")
	}
	return command.CommandID, create.Input{
		UserID: command.UserID, DriverID: command.DriverID, Price: *command.Price,
		StartLatitude: *command.StartPoint.Latitude, StartLongitude: *command.StartPoint.Longitude,
		EndLatitude: *command.EndPoint.Latitude, EndLongitude: *command.EndPoint.Longitude,
	}, nil
}

func (h *Handler) deadLetter(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	headers := append([]kgo.RecordHeader(nil), record.Headers...)
	headers = append(headers,
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(int(record.Partition)))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	err := h.publisher.Publish(ctx, &kgo.Record{Topic: h.topic, Key: record.Key, Value: record.Value, Headers: headers})
	if err != nil {
		return fmt.Errorf("publish to DLQ: %w", err)
	}
	h.log.ErrorContext(ctx, "command sent to DLQ", "reason", reason, "topic", record.Topic,
		"partition", record.Partition, "offset", record.Offset)
	h.metrics.Command(ctx, "dlq")
	return nil
}
