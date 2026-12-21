package listpositions

import (
	"context"
	"time"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
)

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return nil, err
	}
	from, err := convert.Time("from", req.GetFrom())
	if err != nil {
		return nil, err
	}
	to, err := convert.Time("to", req.GetTo())
	if err != nil {
		return nil, err
	}
	limit := int(req.GetLimit())
	if limit < 0 || (!from.IsZero() && !to.IsZero() && from.After(to)) {
		return nil, domaintrip.ValidationError{Field: "range", Reason: "invalid position range or limit"}
	}
	positions, err := h.useCase.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	response := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, position := range positions {
		if outside(position.RecordedAt, from, to) {
			continue
		}
		response.Positions = append(response.Positions, convert.Position(position))
		if limit > 0 && len(response.Positions) == limit {
			break
		}
	}
	return response, nil
}

func outside(at, from, to time.Time) bool {
	return (!from.IsZero() && at.Before(from)) || (!to.IsZero() && at.After(to))
}
