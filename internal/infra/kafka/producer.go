package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/toooriii/tori/internal/domain/event"
	"github.com/toooriii/tori/internal/infra/retry"
)

type Producer struct {
	client    *kgo.Client
	topic     string
	log       *slog.Logger
	published metric.Int64Counter
	duration  metric.Float64Histogram
	retry     retry.Runner
}

func NewProducer(
	brokers []string,
	topic string,
	log *slog.Logger,
	policy retry.Policy,
) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}

	meter := otel.Meter("trip-service/kafka")

	published, err := meter.Int64Counter(
		"tripgo.events.published",
		metric.WithUnit("{event}"),
	)
	if err != nil {
		client.Close()
		return nil, err
	}

	duration, err := meter.Float64Histogram(
		"messaging.publish.duration",
		metric.WithUnit("s"),
	)
	if err != nil {
		client.Close()
		return nil, err
	}

	return &Producer{
		client:    client,
		topic:     topic,
		log:       log,
		published: published,
		duration:  duration,
		retry:     retry.Runner{Policy: policy},
	}, nil
}

func (p *Producer) PublishTripCompleted(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	ctx, span := otel.Tracer("trip-service/kafka").Start(
		ctx,
		"publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", p.topic),
		),
	)
	defer span.End()

	start := time.Now()

	err := p.publish(ctx, e)

	result := "ok"

	if err != nil {
		result = "error"

		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())

		p.log.ErrorContext(ctx, "publish trip event failed",
			"event_id", e.EventID.String(),
			"trip_id", e.TripID.String(),
			"error", err,
		)
	}

	p.published.Add(ctx, 1,
		metric.WithAttributes(
			attribute.String("event_type", e.EventType),
			attribute.String("result", result),
		),
	)

	p.duration.Record(ctx, time.Since(start).Seconds(),
		metric.WithAttributes(
			attribute.String("messaging.destination.name", p.topic),
		),
	)

	return err
}

func (p *Producer) publish(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	record, err := buildEventRecord(ctx, p.topic, e)
	if err != nil {
		return err
	}

	return p.produceWithRetry(ctx, record)
}

func (p *Producer) produceWithRetry(
	ctx context.Context,
	record *kgo.Record,
) error {
	return p.retry.Do(
		ctx,
		func(err error) retry.Decision {
			return retry.Decision{
				Retry: kerr.IsRetriable(err) ||
					errors.Is(err, kgo.ErrRecordTimeout) ||
					errors.Is(err, context.DeadlineExceeded),
			}
		},
		func(ctx context.Context, _ int) error {
			r := &kgo.Record{
				Topic:   record.Topic,
				Key:     record.Key,
				Value:   record.Value,
				Headers: record.Headers,
			}

			result := make(chan error, 1)

			p.client.Produce(ctx, r, func(_ *kgo.Record, err error) {
				result <- err
			})

			select {
			case <-ctx.Done():
				return ctx.Err()
			case err := <-result:
				return err
			}
		},
	)
}

func buildEventRecord(
	ctx context.Context,
	topic string,
	e event.TripCompletedEvent,
) (*kgo.Record, error) {
	body, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("marshal trip event: %w", err)
	}

	record := &kgo.Record{
		Topic: topic,
		Key:   []byte(e.TripID.String()),
		Value: body,
		Headers: []kgo.RecordHeader{
			{
				Key:   "event_type",
				Value: []byte(e.EventType),
			},
			{
				Key:   "event_id",
				Value: []byte(e.EventID.String()),
			},
			{
				Key:   "content-type",
				Value: []byte("application/json"),
			},
		},
	}

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	for key, value := range carrier {
		record.Headers = append(
			record.Headers,
			kgo.RecordHeader{
				Key:   key,
				Value: []byte(value),
			},
		)
	}

	return record, nil
}

func (p *Producer) Close() {
	p.client.Close()
}
