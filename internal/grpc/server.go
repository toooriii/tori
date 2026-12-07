package grpc

import (
	"context"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	"github.com/toooriii/tori/internal/grpc/trip/create"
	"github.com/toooriii/tori/internal/grpc/trip/finish"
	"github.com/toooriii/tori/internal/grpc/trip/get"
	"github.com/toooriii/tori/internal/grpc/trip/position/add"
	"github.com/toooriii/tori/internal/grpc/trip/position/list"
	"github.com/toooriii/tori/internal/grpc/trip/position/watch"
)

type Server struct {
	tripv1.UnimplementedTripServiceServer

	create *create.Handler
	get    *get.Handler
	finish *finish.Handler
	add    *add.Handler
	list   *list.Handler
	watch  *watch.Handler
}

func New(
	createHandler *create.Handler,
	getHandler *get.Handler,
	finishHandler *finish.Handler,
	addHandler *add.Handler,
	listHandler *list.Handler,
	watchHandler *watch.Handler,
) *Server {
	return &Server{
		create: createHandler,
		get:    getHandler,
		finish: finishHandler,
		add:    addHandler,
		list:   listHandler,
		watch:  watchHandler,
	}
}

func (s *Server) CreateTrip(
	ctx context.Context,
	req *tripv1.CreateTripRequest,
) (*tripv1.Trip, error) {
	return s.create.CreateTrip(ctx, req)
}

func (s *Server) GetTrip(
	ctx context.Context,
	req *tripv1.GetTripRequest,
) (*tripv1.Trip, error) {
	return s.get.GetTrip(ctx, req)
}

func (s *Server) FinishTrip(
	ctx context.Context,
	req *tripv1.FinishTripRequest,
) (*tripv1.Trip, error) {
	return s.finish.FinishTrip(ctx, req)
}

func (s *Server) AddPosition(
	ctx context.Context,
	req *tripv1.AddPositionRequest,
) (*tripv1.Position, error) {
	return s.add.AddPosition(ctx, req)
}

func (s *Server) ListPositions(
	ctx context.Context,
	req *tripv1.ListPositionsRequest,
) (*tripv1.ListPositionsResponse, error) {
	return s.list.ListPositions(ctx, req)
}

var _ tripv1.TripServiceServer = (*Server)(nil)

func (s *Server) WatchTripPositions(
	req *tripv1.WatchTripPositionsRequest,
	stream tripv1.TripService_WatchTripPositionsServer,
) error {
	return s.watch.WatchTripPositions(req, stream)
}
