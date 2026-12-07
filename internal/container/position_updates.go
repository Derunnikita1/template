package container

import (
	"context"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/infra/kafka"
	"github.com/Derunnikita1/template/internal/usecase/position/watch"
)

type completionEvents struct {
	hub    *watch.Hub
	events *kafka.Events
}

func (p completionEvents) TripCompleted(ctx context.Context, trip domaintrip.Trip) {
	p.hub.Finish(trip.ID)
	p.events.TripCompleted(ctx, trip)
}
