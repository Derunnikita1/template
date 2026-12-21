package create

import (
	"context"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

type CommandUseCase struct {
	create  *UseCase
	inbox   commandRepository
	timeout time.Duration
}

func NewCommand(create *UseCase, inbox commandRepository, timeout time.Duration) *CommandUseCase {
	return &CommandUseCase{create: create, inbox: inbox, timeout: timeout}
}

// Execute returns true when the command has already been processed.
func (uc *CommandUseCase) Execute(ctx context.Context, commandID uuid.UUID, input Input) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, uc.timeout)
	defer cancel()

	now := uc.create.clock.Now()
	tripID := uc.create.ids.New()
	var entity domaintrip.Trip
	var duplicate bool
	err := uc.create.tx.Do(ctx, func(txCtx context.Context) error {
		claimed, err := uc.inbox.ClaimCommand(txCtx, commandID, tripID)
		if err != nil {
			return err
		}
		if !claimed {
			duplicate = true
			return nil
		}
		entity, err = newTrip(input, tripID, now)
		if err != nil {
			return err
		}
		return uc.create.persist(txCtx, entity)
	})
	if err != nil {
		return false, err
	}
	if !duplicate {
		uc.create.created(ctx, entity)
	}
	return duplicate, nil
}
