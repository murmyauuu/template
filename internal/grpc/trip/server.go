package trip

import (
	"context"

	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/addposition"
	"github.com/murmyauuu/template/internal/grpc/trip/create"
	"github.com/murmyauuu/template/internal/grpc/trip/finish"
	"github.com/murmyauuu/template/internal/grpc/trip/get"
	"github.com/murmyauuu/template/internal/grpc/trip/listpositions"
	"github.com/murmyauuu/template/internal/grpc/trip/watchpositions"
)

type Service struct {
	tripv1.UnimplementedTripServiceServer
	Create create.Usecase
	Get    get.Usecase
	Finish finish.Usecase
	Add    addposition.Usecase
	List   listpositions.Usecase
	Queue  addposition.PositionCanceller
	Watch  *watchpositions.Hub
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return create.Handle(ctx, s.Create, req)
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return get.Handle(ctx, s.Get, req)
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return finish.Handle(ctx, s.Finish, req)
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return addposition.Handle(ctx, s.Add, s.Queue, req)
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return listpositions.Handle(ctx, s.List, req)
}

func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	return s.Watch.Handle(req, stream, s.Get)
}
