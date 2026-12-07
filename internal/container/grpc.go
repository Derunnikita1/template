package container

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/middleware"
	grpctrip "github.com/Derunnikita1/template/internal/grpc/trip"
	"github.com/Derunnikita1/template/internal/infra/telemetry"
)

func newGRPC(service *grpctrip.Service, provider *telemetry.Provider, metrics *telemetry.MessagingRPC) (*grpc.Server, *health.Server) {
	interceptors := []grpc.UnaryServerInterceptor{
		middleware.Tracing(provider.Tracer.Tracer("trip-service/grpc")),
		middleware.Logging(provider.Logger),
		middleware.Metrics(metrics),
		middleware.Recover(provider.Logger),
	}
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...), grpc.StreamInterceptor(middleware.Stream(interceptors...)))
	tripv1.RegisterTripServiceServer(server, service)
	healthServer := health.NewServer()
	healthServer.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthServer)
	reflection.Register(server)
	return server, healthServer
}

func (a *App) shutdownGRPC(ctx context.Context) error {
	a.grpcHealth.Shutdown()
	a.positionHub.Close()
	stopped := make(chan struct{})
	go func() {
		a.grpcServer.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
		return nil
	case <-ctx.Done():
		// Force cancellation only if graceful draining exceeds the shared shutdown deadline.
		a.grpcServer.Stop()
		<-stopped
		return fmt.Errorf("drain gRPC: %w", ctx.Err())
	}
}
