package addposition

import (
	"context"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
	saveuc "github.com/Derunnikita1/template/internal/usecase/position/save"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	recordedAt, err := convert.Time("recorded_at", req.GetRecordedAt())
	if err != nil {
		return nil, err
	}
	coords := req.GetCoordinates()
	if coords == nil {
		return nil, domaintrip.ValidationError{Field: "coordinates", Reason: "are required"}
	}
	entity, err := h.useCase.Execute(ctx, saveuc.Input{
		TripID: id, Latitude: coords.GetLatitude(), Longitude: coords.GetLongitude(), RecordedAt: recordedAt,
	})
	if err != nil {
		return nil, err
	}
	return convert.Position(entity), nil
}
