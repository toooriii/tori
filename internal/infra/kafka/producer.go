package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/toooriii/tori/internal/domain/event"
)

type Producer struct {
	client    *kgo.Client
	topic     string
	log       *slog.Logger
	published metric.Int64Counter
	duration  metric.Float64Histogram
}

func NewProducer(
	brokers []string,
	topic string,
	log *slog.Logger,
) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(3*time.Second),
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
	}, nil
}

func (p *Producer) PublishTripCompleted(
	ctx context.Context,
	e event.TripCompletedEvent,
) error {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		3*time.Second,
	)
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
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal trip event: %w", err)
	}

	record := &kgo.Record{
		Topic: p.topic,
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

	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish kafka record: %w", err)
	}

	return nil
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
