package finish

import (
	"context"

	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	entity, err := h.useCase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return convert.Trip(entity), nil
}
