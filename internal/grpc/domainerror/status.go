package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
)

func Status(err error) error {
	var validation domaintrip.ValidationError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, domaintrip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, domaintrip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip completed")
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver has an active trip")

	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
