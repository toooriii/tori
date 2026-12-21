package middleware

import (
	"context"

	"google.golang.org/grpc"
)

type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *wrappedStream) Context() context.Context {
	return s.ctx
}

func Stream(
	interceptor grpc.UnaryServerInterceptor,
) grpc.StreamServerInterceptor {
	return func(
		srv any,
		stream grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		_, err := interceptor(
			stream.Context(),
			nil,
			&grpc.UnaryServerInfo{
				Server:     srv,
				FullMethod: info.FullMethod,
			},
			func(ctx context.Context, _ any) (any, error) {
				return nil, handler(srv, &wrappedStream{
					ServerStream: stream,
					ctx:          ctx,
				})
			},
		)

		return err
	}
}
