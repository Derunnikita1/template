package watchpositions_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	tripv1 "github.com/Derunnikita1/template/internal/generated/trip/v1"
	"github.com/Derunnikita1/template/internal/grpc/middleware"
	grpctrip "github.com/Derunnikita1/template/internal/grpc/trip"
	"github.com/Derunnikita1/template/internal/grpc/trip/watchpositions"
	"github.com/Derunnikita1/template/internal/usecase/position/watch"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type activeTrip struct{}

func (activeTrip) Execute(_ context.Context, id uuid.UUID) (domaintrip.Trip, error) {
	return domaintrip.Trip{ID: id, Status: domaintrip.StatusActive}, nil
}

func startServer(t *testing.T, hub *watch.Hub, options ...grpc.ServerOption) tripv1.TripServiceClient {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	options = append(options, grpc.ChainStreamInterceptor(middleware.Stream(middleware.Recover(log))))
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(options...)
	service := &grpctrip.Service{PositionWatcher: watchpositions.New(watch.New(hub, activeTrip{}, time.Second))}
	tripv1.RegisterTripServiceServer(server, service)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		hub.Close()
		server.Stop()
		<-done
	})
	conn, err := grpc.NewClient("passthrough:///watch-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return tripv1.NewTripServiceClient(conn)
}

func open(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, tripID uuid.UUID) tripv1.TripService_WatchTripPositionsClient {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func receive(t *testing.T, stream tripv1.TripService_WatchTripPositionsClient, id int64) {
	t.Helper()
	position, err := stream.Recv()
	if err != nil || position.GetId() != id {
		t.Fatalf("position = %v, error = %v, want position %d", position, err, id)
	}
}

func TestWatchBroadcastAndFinish(t *testing.T) {
	hub := watch.NewHub(2)
	client := startServer(t, hub)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	first := open(t, ctx, client, id)
	second := open(t, ctx, client, id)
	hub.PositionSaved(domaintrip.Position{TripID: id, ID: 11})
	receive(t, first, 11)
	receive(t, second, 11)
	hub.Finish(id)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("finished stream returned %v", err)
		}
	}
}

func TestWatchClientCancellationAndShutdown(t *testing.T) {
	hub := watch.NewHub(2)
	client := startServer(t, hub)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clientCtx, disconnect := context.WithCancel(ctx)
	id := uuid.New()
	disconnected := open(t, clientCtx, client, id)
	remaining := open(t, ctx, client, id)
	disconnect()
	if _, err := disconnected.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("disconnect returned %v", err)
	}
	hub.Close()
	if _, err := remaining.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("service shutdown returned %v", err)
	}
}

type blockedStream struct {
	grpc.ServerStream
	started, released chan struct{}
}

func (s blockedStream) SendMsg(_ any) error {
	close(s.started)
	<-s.Context().Done()
	close(s.released)
	return s.Context().Err()
}

func TestWatchSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	hub := watch.NewHub(1)
	started, released := make(chan struct{}), make(chan struct{})
	option := grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if values := metadata.ValueFromIncomingContext(stream.Context(), "test-slow"); len(values) > 0 {
			stream = blockedStream{ServerStream: stream, started: started, released: released}
		}
		return next(srv, stream)
	})
	client := startServer(t, hub, option)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	slow := open(t, metadata.AppendToOutgoingContext(ctx, "test-slow", "1"), client, id)
	fast := open(t, ctx, client, id)

	hub.PositionSaved(domaintrip.Position{TripID: id, ID: 1})
	receive(t, fast, 1)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for positionID := int64(2); positionID <= 3; positionID++ {
		hub.PositionSaved(domaintrip.Position{TripID: id, ID: positionID})
		receive(t, fast, positionID)
	}
	if _, err := slow.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("slow stream returned %v", err)
	}
	select {
	case <-released:
	case <-ctx.Done():
		t.Fatal("blocked SendMsg was not released")
	}
}
