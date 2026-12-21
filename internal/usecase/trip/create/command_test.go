package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/usecase/trip/create"
)

func TestCommandExecution(t *testing.T) {
	for _, tc := range []struct {
		name      string
		claimed   bool
		conflict  error
		duplicate bool
	}{
		{name: "new", claimed: true},
		{name: "duplicate", duplicate: true},
		{name: "busy driver", claimed: true, conflict: domaintrip.ErrDriverBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, history, inbox := NewMocktripRepository(ctrl), NewMockstatusHistoryRepository(ctrl), NewMockcommandRepository(ctrl)
			tx, metrics, clock, ids := NewMocktxManager(ctrl), NewMockmetrics(ctrl), NewMockclock(ctrl), NewMockidGenerator(ctrl)
			uc := create.New(repo, history, tx, metrics, clock, ids, testLogger())
			command := create.NewCommand(uc, inbox, time.Second)
			input := create.Input{UserID: uuid.New(), DriverID: uuid.New()}
			commandID, tripID := uuid.New(), uuid.New()
			now := time.Unix(60, 0).UTC()
			clock.EXPECT().Now().Return(now)
			ids.EXPECT().New().Return(tripID)
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
				return fn(ctx)
			})
			claim := inbox.EXPECT().ClaimCommand(gomock.Any(), commandID, tripID).Return(tc.claimed, nil)
			if tc.claimed {
				insert := repo.EXPECT().Create(gomock.Any(), gomock.Any()).Return(tc.conflict).After(claim)
				if tc.conflict == nil {
					history.EXPECT().InsertStatus(gomock.Any(), tripID, nil, domaintrip.StatusActive, "trip created", now).After(insert)
					metrics.EXPECT().TripCreated(gomock.Any())
				}
			}
			duplicate, err := command.Execute(t.Context(), commandID, input)
			if duplicate != tc.duplicate || !errors.Is(err, tc.conflict) {
				t.Fatalf("duplicate = %t, error = %v, want %t, %v", duplicate, err, tc.duplicate, tc.conflict)
			}
		})
	}
}
