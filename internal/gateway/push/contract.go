package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/toooriii/tori/internal/generated/push/v1"
)

type Client struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	duration metric.Float64Histogram
}

func New(addr string, timeout time.Duration) (*Client, error) {
	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}

	duration, err := otel.Meter("trip-service/push").
		Float64Histogram(
			"rpc.client.duration",
			metric.WithUnit("s"),
		)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &Client{
		conn:     conn,
		client:   pushv1.NewPushServiceClient(conn),
		timeout:  timeout,
		duration: duration,
	}, nil
}

func (c *Client) SendRequestPosition(
	ctx context.Context,
	tripID, driverID uuid.UUID,
) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	const method = "/tripgo.push.v1.PushService/SendPush"

	ctx, span := otel.Tracer("trip-service/push").Start(
		ctx,
		method,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.method", method),
		),
	)
	defer span.End()

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	for key, value := range carrier {
		ctx = metadata.AppendToOutgoingContext(ctx, key, value)
	}

	start := time.Now()

	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.New().String(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	})

	code := status.Code(err)

	c.duration.Record(
		ctx,
		time.Since(start).Seconds(),
		metric.WithAttributes(
			attribute.String("rpc.method", method),
			attribute.Int("rpc.grpc.status_code", int(code)),
		),
	)

	span.SetAttributes(
		attribute.Int("rpc.grpc.status_code", int(code)),
	)

	if err == nil {
		return nil
	}

	span.RecordError(err)
	span.SetStatus(otelcodes.Error, err.Error())

	switch code {
	case codes.Unavailable,
		codes.DeadlineExceeded,
		codes.Canceled:
		return fmt.Errorf("push grpc %s: %w", code, err)

	case codes.Internal,
		codes.Unknown,
		codes.ResourceExhausted,
		codes.DataLoss:
		return &ServerError{
			StatusCode: code,
			Body:       err.Error(),
		}

	default:
		return &ClientError{
			StatusCode: code,
			Body:       err.Error(),
		}
	}
}

type ServerError struct {
	StatusCode codes.Code
	Body       string
}

func (e *ServerError) Error() string {
	return fmt.Sprintf(
		"push service server error: code=%s body=%q",
		e.StatusCode,
		e.Body,
	)
}

type ClientError struct {
	StatusCode codes.Code
	Body       string
}

func (e *ClientError) Error() string {
	return fmt.Sprintf(
		"push service client error: code=%s body=%q",
		e.StatusCode,
		e.Body,
	)
}

func IsTransport(err error) bool {
	var se *ServerError
	var ce *ClientError

	return err != nil &&
		!errors.As(err, &se) &&
		!errors.As(err, &ce)
}

func (c *Client) Close() error {
	return c.conn.Close()
}
