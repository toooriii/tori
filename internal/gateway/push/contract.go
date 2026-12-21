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
	"github.com/toooriii/tori/internal/infra/breaker"
	"github.com/toooriii/tori/internal/infra/ratelimit"
	"github.com/toooriii/tori/internal/infra/retry"
)

var (
	ErrRateLimited = errors.New("push rate limit exceeded")
	ErrCircuitOpen = errors.New("push circuit breaker is open")
)

type Client struct {
	conn      *grpc.ClientConn
	client    pushv1.PushServiceClient
	timeout   time.Duration
	duration  metric.Float64Histogram
	retry     retry.Runner
	limiter   *ratelimit.Bucket
	decisions metric.Int64Counter
	breaker   *breaker.Breaker
}

func New(
	addr string,
	timeout time.Duration,
	policy retry.Policy,
	rps float64,
	burst int,
	breakerCfg breaker.Config,
) (*Client, error) {
	limiter, err := ratelimit.New(rps, burst)
	if err != nil {
		return nil, err
	}

	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}

	meter := otel.Meter("trip-service/push")

	duration, err := meter.Float64Histogram(
		"rpc.client.duration",
		metric.WithUnit("s"),
	)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	decisions, err := meter.Int64Counter(
		"tripgo.ratelimit.decisions",
	)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	transitions, err := meter.Int64Counter(
		"tripgo.circuitbreaker.transitions",
	)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	cb, err := breaker.New(
		breakerCfg,
		func(from, to breaker.State) {
			transitions.Add(
				context.Background(),
				1,
				metric.WithAttributes(
					attribute.String("from", string(from)),
					attribute.String("to", string(to)),
				),
			)
		},
	)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &Client{
		conn:      conn,
		client:    pushv1.NewPushServiceClient(conn),
		timeout:   timeout,
		duration:  duration,
		retry:     retry.Runner{Policy: policy},
		limiter:   limiter,
		decisions: decisions,
		breaker:   cb,
	}, nil
}

func (c *Client) SendRequestPosition(
	ctx context.Context,
	tripID, driverID uuid.UUID,
) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	}

	var retryAfter *time.Duration

	err := c.retry.Do(
		ctx,
		func(err error) retry.Decision {
			if errors.Is(err, ErrRateLimited) ||
				errors.Is(err, ErrCircuitOpen) ||
				errors.Is(err, context.Canceled) {
				return retry.Decision{}
			}

			if errors.Is(err, context.DeadlineExceeded) {
				return retry.Decision{Retry: true}
			}

			switch status.Code(err) {
			case codes.Unavailable,
				codes.DeadlineExceeded,
				codes.Internal:
				return retry.Decision{Retry: true}

			case codes.ResourceExhausted:
				return retry.Decision{
					Retry: true,
					After: retryAfter,
				}

			default:
				return retry.Decision{}
			}
		},
		func(ctx context.Context, attempt int) error {
			deadline, _ := ctx.Deadline()
			remaining := time.Until(deadline)

			attemptsLeft := c.retry.Policy.MaxAttempts - attempt + 1
			budget := remaining / time.Duration(attemptsLeft)

			attemptCtx, cancel := context.WithTimeout(ctx, budget)
			defer cancel()

			var err error
			retryAfter, err = c.sendOnce(attemptCtx, req)

			return err
		},
	)

	return classifyError(err)
}

func (c *Client) sendOnce(
	ctx context.Context,
	req *pushv1.SendPushRequest,
) (*time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	complete, allowed := c.breaker.Acquire()
	if !allowed {
		return nil, ErrCircuitOpen
	}

	result := breaker.Ignored

	defer func() {
		complete(result)
	}()

	if !c.limiter.Allow() {
		c.decisions.Add(
			ctx,
			1,
			metric.WithAttributes(
				attribute.String("result", "rejected"),
			),
		)

		return nil, ErrRateLimited
	}

	c.decisions.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.String("result", "allowed"),
		),
	)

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

	var headers, trailers metadata.MD

	start := time.Now()

	_, err := c.client.SendPush(
		ctx,
		req,
		grpc.Header(&headers),
		grpc.Trailer(&trailers),
	)

	code := status.Code(err)

	switch code {
	case codes.OK:
		result = breaker.Success

	case codes.Unavailable,
		codes.DeadlineExceeded,
		codes.Internal,
		codes.ResourceExhausted:
		result = breaker.Failure
	}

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

	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())
	}

	for _, md := range []metadata.MD{headers, trailers} {
		for _, value := range md.Get("retry-after") {
			if delay := retry.RetryAfter(value, time.Now()); delay != nil {
				return delay, err
			}
		}
	}

	return nil, err
}

func classifyError(err error) error {
	if err == nil {
		return nil
	}

	if errors.Is(err, ErrRateLimited) ||
		errors.Is(err, ErrCircuitOpen) {
		return err
	}

	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	code := status.Code(err)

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
		!errors.Is(err, ErrRateLimited) &&
		!errors.Is(err, ErrCircuitOpen) &&
		!errors.As(err, &se) &&
		!errors.As(err, &ce)
}

func (c *Client) Close() error {
	return c.conn.Close()
}
