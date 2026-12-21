package container

import (
	"context"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/infra/kafka"
	"github.com/Derunnikita1/template/internal/usecase/position/watch"
)

type completionEvents struct {
	hub    *watch.Hub
	events *kafka.Outbox
}

func (p completionEvents) TripCompleted(_ context.Context, trip domaintrip.Trip) {
	p.hub.Finish(trip.ID)
}

func (p completionEvents) StoreCompletion(ctx context.Context, trip domaintrip.Trip) error {
	return p.events.StoreCompletion(ctx, trip)
}
