package push_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Derunnikita1/template/internal/gateway/push"
	pushv1 "github.com/Derunnikita1/template/internal/generated/push/v1"
)

type stub struct {
	pushv1.UnimplementedPushServiceServer
	responseCode codes.Code
	received     chan *pushv1.SendPushRequest
}

func (s *stub) SendPush(_ context.Context, request *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	s.received <- request
	if s.responseCode != codes.OK {
		return nil, status.Error(s.responseCode, "planned error")
	}
	return &pushv1.SendPushResponse{}, nil
}

type metrics struct {
	code string
}

func (m *metrics) RPCClient(_ context.Context, _, code string, _ float64) { m.code = code }

func TestRequestPosition(t *testing.T) {
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			listener, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			service := &stub{responseCode: code, received: make(chan *pushv1.SendPushRequest, 1)}
			server := grpc.NewServer()
			pushv1.RegisterPushServiceServer(server, service)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = server.Serve(listener)
			}()
			t.Cleanup(func() { server.Stop(); <-done })
			recorder := new(metrics)
			gateway, err := push.New(listener.Addr().String(), 3*time.Second, recorder, noop.NewTracerProvider().Tracer("test"),
				slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = gateway.Close() })
			tripID, driverID := uuid.New(), uuid.New()
			err = gateway.RequestPosition(t.Context(), tripID, driverID)
			if status.Code(err) != code || recorder.code != code.String() {
				t.Fatalf("got error %v and metric %q, want %s", err, recorder.code, code)
			}
			request := <-service.received
			if request.GetRecipientId() != driverID.String() || request.GetData()["trip_id"] != tripID.String() ||
				request.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
				t.Fatalf("unexpected push: %v", request)
			}
		})
	}
}
