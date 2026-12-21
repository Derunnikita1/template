package middleware

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/Derunnikita1/template/internal/grpc/domainerror"
)

type metrics interface {
	RPCServer(ctx context.Context, method, code string, seconds float64)
}

func Tracing(tracer trace.Tracer) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		carrier := make(propagation.MapCarrier)
		for _, name := range (propagation.TraceContext{}).Fields() {
			if values := incoming.Get(name); len(values) > 0 {
				carrier.Set(name, values[0])
			}
		}
		ctx = (propagation.TraceContext{}).Extract(ctx, carrier)
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		response, err := next(ctx, req)
		span.SetAttributes(attribute.String("rpc.grpc.status_code", status.Code(err).String()))
		if err != nil {
			span.SetStatus(otelcodes.Error, status.Code(err).String())
		}
		return response, err
	}
}

func Logging(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		response, err := next(ctx, req)
		code := status.Code(err)
		level := slog.LevelInfo
		if code == codes.Internal {
			level = slog.LevelError
		}
		log.Log(ctx, level, "gRPC request handled", "rpc.method", info.FullMethod, "rpc.grpc.status_code", code.String(),
			"duration_ms", time.Since(start).Milliseconds())
		return response, err
	}
}

func Metrics(recorder metrics) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		response, err := next(ctx, req)
		recorder.RPCServer(ctx, info.FullMethod, status.Code(err).String(), time.Since(start).Seconds())
		return response, err
	}
}

// Recover also translates application errors before the outer interceptors record status.
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (response any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				log.ErrorContext(ctx, "gRPC handler panic", "rpc.method", info.FullMethod, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		response, err = next(ctx, req)
		mapped := domainerror.Status(err)
		if status.Code(mapped) == codes.Internal {
			log.ErrorContext(ctx, "gRPC handler failed", "rpc.method", info.FullMethod, "err", err)
		}
		return response, mapped
	}
}
