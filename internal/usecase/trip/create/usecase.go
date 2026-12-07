package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

type Input struct {
	UserID         uuid.UUID
	DriverID       uuid.UUID
	StartLatitude  float64
	StartLongitude float64
	EndLatitude    float64
	EndLongitude   float64
	Price          int64
}

type UseCase struct {
	trips   tripRepository
	history statusHistoryRepository
	tx      txManager
	metrics metrics
	clock   clock
	ids     idGenerator
	log     *slog.Logger
}

func New(
	trips tripRepository,
	history statusHistoryRepository,
	tx txManager,
	metrics metrics,
	clock clock,
	ids idGenerator,
	log *slog.Logger,
) *UseCase {
	return &UseCase{
		trips: trips, history: history, tx: tx, metrics: metrics,
		clock: clock, ids: ids, log: log,
	}
}

func (uc *UseCase) Execute(ctx context.Context, input Input) (domaintrip.Trip, error) {
	entity, err := newTrip(input, uc.ids.New(), uc.clock.Now())
	if err != nil {
		return domaintrip.Trip{}, err
	}
	if err := uc.tx.Do(ctx, func(txCtx context.Context) error {
		return uc.persist(txCtx, entity)
	}); err != nil {
		return domaintrip.Trip{}, err
	}
	uc.created(ctx, entity)
	return entity, nil
}

func newTrip(input Input, id uuid.UUID, now time.Time) (domaintrip.Trip, error) {
	return domaintrip.New(domaintrip.NewTrip{
		ID:             id,
		UserID:         input.UserID,
		DriverID:       input.DriverID,
		StartLatitude:  input.StartLatitude,
		StartLongitude: input.StartLongitude,
		EndLatitude:    input.EndLatitude,
		EndLongitude:   input.EndLongitude,
		Price:          input.Price,
		Now:            now,
	})
}

func (uc *UseCase) persist(ctx context.Context, entity domaintrip.Trip) error {
	if err := uc.trips.Create(ctx, entity); err != nil {
		return fmt.Errorf("create trip: %w", err)
	}
	if err := uc.history.InsertStatus(ctx, entity.ID, nil, domaintrip.StatusActive, "trip created", entity.StartedAt); err != nil {
		return fmt.Errorf("insert trip status: %w", err)
	}
	return nil
}

func (uc *UseCase) created(ctx context.Context, entity domaintrip.Trip) {
	uc.metrics.TripCreated(ctx)
	uc.log.InfoContext(ctx, "trip created", "trip_id", entity.ID.String())
}
