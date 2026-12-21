package create_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/middleware"
	"github.com/Derunnikita1/template/internal/grpc/trip/create"
	createuc "github.com/Derunnikita1/template/internal/usecase/trip/create"
)

func TestCreateTrip(t *testing.T) {
	id := uuid.New()
	point := &tripv1.Coordinates{}
	request := &tripv1.CreateTripRequest{UserId: id.String(), DriverId: id.String(), StartPoint: point, EndPoint: point}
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
			entity := domaintrip.Trip{ID: id}
			useCase.EXPECT().Execute(gomock.Any(), createuc.Input{UserID: id, DriverID: id}).Return(entity, tc.err)
			handler := create.New(useCase)
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			interceptor := middleware.Recover(log)
			response, err := interceptor(t.Context(), request, &grpc.UnaryServerInfo{}, func(ctx context.Context, _ any) (any, error) {
				return handler.CreateTrip(ctx, request)
			})
			if status.Code(err) != tc.code {
				t.Fatalf("error %v, want code %v", err, tc.code)
			}
			if tc.code == codes.OK && response.(*tripv1.Trip).GetId() != id.String() {
				t.Fatalf("unexpected response: %v", response)
			}
		})
	}
}
