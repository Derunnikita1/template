package tripcommands_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/Derunnikita1/template/internal/consumer/tripcommands"
	"github.com/Derunnikita1/template/internal/usecase/trip/create"
)

const commandTopic = "trip.commands.v1"

func commandJSON(commandID, userID, driverID uuid.UUID) []byte {
	return fmt.Appendf(nil, `{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":59,"longitude":30},"end_point":{"latitude":60,"longitude":31},"price":500,"issued_at":"2026-12-01T10:00:00Z"}`, commandID, userID, driverID)
}

func TestCommandOutcomes(t *testing.T) {
	ctrl := gomock.NewController(t)
	creator, publisher, metrics := NewMockcreator(ctrl), NewMockpublisher(ctrl), NewMockmetrics(ctrl)
	handler := tripcommands.New(creator, publisher, commandTopic+".dlq", metrics, noop.NewTracerProvider().Tracer("test"),
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	commandID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	bad := &kgo.Record{Topic: commandTopic, Partition: 2, Offset: 14, Key: []byte(driverID.String()), Value: []byte("{broken")}
	valid := &kgo.Record{Topic: commandTopic, Partition: 2, Offset: 15, Key: bad.Key, Value: commandJSON(commandID, userID, driverID)}
	input := create.Input{UserID: userID, DriverID: driverID, StartLatitude: 59, StartLongitude: 30, EndLatitude: 60, EndLongitude: 31, Price: 500}
	gomock.InOrder(
		publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, dlq *kgo.Record) error {
			assertDLQ(t, dlq, bad)
			return nil
		}),
		metrics.EXPECT().Command(gomock.Any(), "dlq"),
		creator.EXPECT().Execute(gomock.Any(), commandID, input).Return(false, nil),
		metrics.EXPECT().Command(gomock.Any(), "ok"),
		creator.EXPECT().Execute(gomock.Any(), commandID, input).Return(true, nil),
		metrics.EXPECT().Command(gomock.Any(), "duplicate"),
	)
	for _, record := range []*kgo.Record{bad, valid, valid} {
		if err := handler.Handle(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}
}

func assertDLQ(t *testing.T, dlq, bad *kgo.Record) {
	t.Helper()
	if dlq.Topic != commandTopic+".dlq" || string(dlq.Key) != string(bad.Key) || string(dlq.Value) != string(bad.Value) {
		t.Fatalf("unexpected DLQ message: %v", dlq)
	}
	headers := make(map[string]string, len(dlq.Headers))
	for _, header := range dlq.Headers {
		headers[header.Key] = string(header.Value)
	}
	if headers["dlq.reason"] != "invalid_command" || headers["dlq.error"] == "" ||
		headers["dlq.original_topic"] != commandTopic || headers["dlq.original_partition"] != "2" || headers["dlq.original_offset"] != "14" {
		t.Fatalf("unexpected DLQ headers: %v", headers)
	}
	if _, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); err != nil {
		t.Fatal(err)
	}
}
