package kafka

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

const completedType = "trip.completed"

func completedRecord(topic string, trip domaintrip.Trip) (*kgo.Record, error) {
	if trip.FinishedAt == nil {
		return nil, fmt.Errorf("completed trip has no finish time")
	}
	eventID := uuid.NewString()
	body, err := json.Marshal(struct {
		EventID    string    `json:"event_id"`
		EventType  string    `json:"event_type"`
		TripID     uuid.UUID `json:"trip_id"`
		UserID     uuid.UUID `json:"user_id"`
		DriverID   uuid.UUID `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}{
		EventID: eventID, EventType: completedType, TripID: trip.ID, UserID: trip.UserID, DriverID: trip.DriverID,
		Price: trip.Price, StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("encode trip completed: %w", err)
	}
	return &kgo.Record{Topic: topic, Key: []byte(trip.ID.String()), Value: body, Headers: []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(completedType)},
		{Key: "event_id", Value: []byte(eventID)},
		{Key: "content-type", Value: []byte("application/json")},
	}}, nil
}
