package addposition_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/middleware"
	"github.com/Derunnikita1/template/internal/grpc/trip/addposition"
	saveuc "github.com/Derunnikita1/template/internal/usecase/position/save"
)

func TestAddPosition(t *testing.T) {
	id := uuid.New()
	at := time.Unix(60, 0).UTC()
	request := &tripv1.AddPositionRequest{TripId: id.String(), Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.New(at)}
	cases := []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{domaintrip.ValidationError{Field: "test", Reason: "invalid"}, codes.InvalidArgument},
		{domaintrip.ErrTripNotFound, codes.NotFound},
		{domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{errors.New("internal details"), codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.code.String(), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			useCase := NewMockuseCase(ctrl)
			entity := domaintrip.Position{TripID: id, RecordedAt: at}
			useCase.EXPECT().Execute(gomock.Any(), saveuc.Input{TripID: id, RecordedAt: at}).Return(entity, tc.err)
			handler := addposition.New(useCase)
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			interceptor := middleware.Recover(log)
			response, err := interceptor(t.Context(), request, &grpc.UnaryServerInfo{}, func(ctx context.Context, _ any) (any, error) {
				return handler.AddPosition(ctx, request)
			})
			if status.Code(err) != tc.code {
				t.Fatalf("error %v, want code %v", err, tc.code)
			}
			if tc.code == codes.OK && response.(*tripv1.Position).GetTripId() != id.String() {
				t.Fatalf("unexpected response: %v", response)
			}
		})
	}
}
