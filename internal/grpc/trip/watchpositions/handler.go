package watchpositions

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
	"github.com/Derunnikita1/template/internal/usecase/position/watch"
)

type useCase interface {
	Open(ctx context.Context, id uuid.UUID) (*watch.Subscription, error)
}

type Handler struct {
	useCase useCase
}

func New(useCase useCase) *Handler {
	return &Handler{useCase: useCase}
}

func (h *Handler) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	ctx := stream.Context()
	id, err := convert.ID("trip_id", req.GetTripId())
	if err != nil {
		return err
	}
	subscription, err := h.useCase.Open(ctx, id)
	if err != nil {
		return err
	}
	defer subscription.Close()
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}

	sent := make(chan error, 1)
	go sendPositions(stream, subscription, sent)
	// Returning ends the gRPC stream and interrupts a Send blocked by flow control.
	select {
	case <-subscription.Done():
		return subscription.Err()
	case <-ctx.Done():
		return nil
	case err := <-sent:
		return err
	}
}

func sendPositions(stream tripv1.TripService_WatchTripPositionsServer, subscription *watch.Subscription, sent chan<- error) {
	for {
		select {
		case <-subscription.Done():
			return
		case <-stream.Context().Done():
			return
		case position := <-subscription.Positions():
			if err := stream.Send(convert.Position(position)); err != nil {
				sent <- err
				return
			}
		}
	}
}
