package convert

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
)

func ID(field, raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, domaintrip.ValidationError{Field: field, Reason: "must be a nonzero UUID"}
	}
	return id, nil
}

func Time(field string, value *timestamppb.Timestamp) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, domaintrip.ValidationError{Field: field, Reason: fmt.Sprintf("invalid timestamp: %v", err)}
	}
	return value.AsTime(), nil
}

func timestamp(value *time.Time) *timestamppb.Timestamp {
	if value == nil || value.IsZero() {
		return nil
	}
	return timestamppb.New(*value)
}

func Trip(entity domaintrip.Trip) *tripv1.Trip {
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch entity.Status {
	case domaintrip.StatusActive:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domaintrip.StatusCompleted:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &tripv1.Trip{
		Id: entity.ID.String(), UserId: entity.UserID.String(), DriverId: entity.DriverID.String(),
		StartPoint: &tripv1.Coordinates{Latitude: entity.StartLatitude, Longitude: entity.StartLongitude},
		EndPoint:   &tripv1.Coordinates{Latitude: entity.EndLatitude, Longitude: entity.EndLongitude},
		Price:      entity.Price, Status: status,
		StartedAt: timestamp(&entity.StartedAt), FinishedAt: timestamp(entity.FinishedAt),
		LastPositionAt: timestamp(entity.LastPositionAt), CreatedAt: timestamp(&entity.CreatedAt), UpdatedAt: timestamp(&entity.UpdatedAt),
	}
}

func Position(entity domaintrip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id: entity.ID, TripId: entity.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: entity.Latitude, Longitude: entity.Longitude},
		RecordedAt:  timestamp(&entity.RecordedAt), CreatedAt: timestamp(&entity.CreatedAt),
	}
}
