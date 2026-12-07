package create

import (
	"context"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
	createuc "github.com/Derunnikita1/template/internal/usecase/trip/create"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := inputFrom(req)
	if err != nil {
		return nil, err
	}
	entity, err := h.useCase.Execute(ctx, input)
	if err != nil {
		return nil, err
	}
	return convert.Trip(entity), nil
}

func inputFrom(req *tripv1.CreateTripRequest) (createuc.Input, error) {
	userID, err := convert.ID("user_id", req.GetUserId())
	if err != nil {
		return createuc.Input{}, err
	}
	driverID, err := convert.ID("driver_id", req.GetDriverId())
	if err != nil {
		return createuc.Input{}, err
	}
	start, end := req.GetStartPoint(), req.GetEndPoint()
	if start == nil || end == nil {
		return createuc.Input{}, domaintrip.ValidationError{Field: "points", Reason: "are required"}
	}
	return createuc.Input{
		UserID: userID, DriverID: driverID, Price: req.GetPrice(),
		StartLatitude: start.GetLatitude(), StartLongitude: start.GetLongitude(),
		EndLatitude: end.GetLatitude(), EndLongitude: end.GetLongitude(),
	}, nil
}
