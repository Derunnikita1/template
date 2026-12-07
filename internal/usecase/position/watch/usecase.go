package watch

import (
	"context"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

type tripGetter interface {
	Execute(ctx context.Context, id uuid.UUID) (domaintrip.Trip, error)
}

type UseCase struct {
	hub     *Hub
	trips   tripGetter
	timeout time.Duration
}

func New(hub *Hub, trips tripGetter, timeout time.Duration) *UseCase {
	return &UseCase{hub: hub, trips: trips, timeout: timeout}
}

func (u *UseCase) Open(ctx context.Context, id uuid.UUID) (*Subscription, error) {
	// Register before reading status so a concurrent finish can close the subscription.
	subscription := u.hub.subscribe(id)
	ctx, cancel := context.WithTimeout(ctx, u.timeout)
	defer cancel()
	trip, err := u.trips.Execute(ctx, id)
	if err != nil {
		subscription.Close()
		return nil, err
	}
	if trip.Status == domaintrip.StatusCompleted {
		subscription.Close()
	}
	return subscription, nil
}
