package grpc

import (
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/toooriii/tori/internal/generated/trip/v1"
	mw "github.com/toooriii/tori/internal/grpc/middleware"
)

func NewTransport(
	service *Server,
	log *slog.Logger,
) (*grpc.Server, *health.Server, error) {
	metrics, err := mw.Metrics()
	if err != nil {
		return nil, nil, err
	}

	tracing := mw.Tracing()
	logging := mw.Logging(log)
	recoverer := mw.Recover(log)

	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			tracing,
			metrics,
			logging,
			recoverer,
		),
		grpc.ChainStreamInterceptor(
			mw.Stream(tracing),
			mw.Stream(metrics),
			mw.Stream(logging),
			mw.Stream(recoverer),
		),
	)

	tripv1.RegisterTripServiceServer(server, service)

	healthServer := health.NewServer()
	healthv1.RegisterHealthServer(server, healthServer)

	healthServer.SetServingStatus(
		"",
		healthv1.HealthCheckResponse_SERVING,
	)

	healthServer.SetServingStatus(
		tripv1.TripService_ServiceDesc.ServiceName,
		healthv1.HealthCheckResponse_SERVING,
	)

	reflection.Register(server)

	return server, healthServer, nil
}
