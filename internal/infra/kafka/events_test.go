package kafka

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

func TestCompletedRecord(t *testing.T) {
	started := time.Date(2026, 12, 1, 12, 0, 0, 0, time.FixedZone("MSK", 3*3600))
	finished := started.Add(time.Minute)
	trip := domaintrip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 500,
		StartedAt: started, FinishedAt: &finished,
	}
	record, err := completedRecord("trip.events.v1", trip)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(record.Value, &body); err != nil {
		t.Fatal(err)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if record.Topic != "trip.events.v1" || string(record.Key) != trip.ID.String() ||
		headers["event_type"] != "trip.completed" || headers["content-type"] != "application/json" {
		t.Fatalf("unexpected routing or headers: %v, %v", record.Key, headers)
	}
	if _, err := uuid.Parse(headers["event_id"]); err != nil || headers["event_id"] != body["event_id"] {
		t.Fatalf("event ID mismatch: %v, %v", headers, body)
	}
	if body["trip_id"] != trip.ID.String() || body["user_id"] != trip.UserID.String() || body["driver_id"] != trip.DriverID.String() ||
		body["price"] != float64(trip.Price) || body["event_type"] != headers["event_type"] {
		t.Fatalf("unexpected body: %v", body)
	}
	if body["started_at"] != started.UTC().Format(time.RFC3339) || body["finished_at"] != finished.UTC().Format(time.RFC3339) {
		t.Fatalf("unexpected timestamps: %v", body)
	}
	elapsed, ok := body["occurred_at"].(string)
	if !ok {
		t.Fatalf("missing occurred_at: %v", body)
	}
	if _, err := time.Parse(time.RFC3339, elapsed); err != nil {
		t.Fatal(err)
	}
}
