package trip

import (
	"context"

	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/trip/addposition"
	"github.com/Derunnikita1/template/internal/grpc/trip/create"
	"github.com/Derunnikita1/template/internal/grpc/trip/finish"
	"github.com/Derunnikita1/template/internal/grpc/trip/get"
	"github.com/Derunnikita1/template/internal/grpc/trip/listpositions"
	"github.com/Derunnikita1/template/internal/grpc/trip/watchpositions"
)

type Service struct {
	tripv1.UnimplementedTripServiceServer
	Creator         *create.Handler
	Getter          *get.Handler
	Finisher        *finish.Handler
	PositionAdder   *addposition.Handler
	PositionLister  *listpositions.Handler
	PositionWatcher *watchpositions.Handler
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.Creator.CreateTrip(ctx, req)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.Getter.GetTrip(ctx, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.Finisher.FinishTrip(ctx, req)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.PositionAdder.AddPosition(ctx, req)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.PositionLister.ListPositions(ctx, req)
}

func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	return s.PositionWatcher.WatchTripPositions(req, stream)
}
