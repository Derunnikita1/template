package middleware

import (
	"context"

	"google.golang.org/grpc"
)

type streamWithContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (s streamWithContext) Context() context.Context { return s.ctx }

func Stream(interceptors ...grpc.UnaryServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		unaryInfo := &grpc.UnaryServerInfo{Server: srv, FullMethod: info.FullMethod}
		next := grpc.UnaryHandler(func(ctx context.Context, _ any) (any, error) {
			return nil, handler(srv, streamWithContext{ServerStream: stream, ctx: ctx})
		})
		for i := len(interceptors) - 1; i >= 0; i-- {
			interceptor, inner := interceptors[i], next
			next = func(ctx context.Context, req any) (any, error) {
				return interceptor(ctx, req, unaryInfo, inner)
			}
		}
		_, err := next(stream.Context(), nil)
		return err
	}
}
