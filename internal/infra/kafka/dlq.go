package kafka

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

func (p *Producer) PublishDLQ(
	ctx context.Context,
	topic string,
	original *kgo.Record,
	reason string,
	cause error,
) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	start := time.Now()

	headers := append(
		[]kgo.RecordHeader(nil),
		original.Headers...,
	)

	headers = append(headers,
		kgo.RecordHeader{
			Key:   "dlq.reason",
			Value: []byte(reason),
		},
		kgo.RecordHeader{
			Key:   "dlq.error",
			Value: []byte(cause.Error()),
		},
		kgo.RecordHeader{
			Key:   "dlq.original_topic",
			Value: []byte(original.Topic),
		},
		kgo.RecordHeader{
			Key: "dlq.original_partition",
			Value: []byte(strconv.FormatInt(
				int64(original.Partition), 10,
			)),
		},
		kgo.RecordHeader{
			Key: "dlq.original_offset",
			Value: []byte(strconv.FormatInt(
				original.Offset, 10,
			)),
		},
		kgo.RecordHeader{
			Key: "dlq.occurred_at",
			Value: []byte(
				time.Now().UTC().Format(time.RFC3339),
			),
		},
	)

	record := &kgo.Record{
		Topic:   topic,
		Key:     original.Key,
		Value:   original.Value,
		Headers: headers,
	}

	err := p.client.ProduceSync(ctx, record).FirstErr()

	p.duration.Record(
		ctx,
		time.Since(start).Seconds(),
		metric.WithAttributes(
			attribute.String(
				"messaging.destination.name", topic,
			),
		),
	)

	if err != nil {
		p.log.ErrorContext(ctx, "dlq publish failed",
			"topic", original.Topic,
			"partition", original.Partition,
			"offset", original.Offset,
			"error", err,
		)

		return fmt.Errorf("publish dlq: %w", err)
	}

	p.log.ErrorContext(ctx, "command sent to dlq",
		"topic", original.Topic,
		"partition", original.Partition,
		"offset", original.Offset,
		"reason", reason,
		"error", cause,
	)

	return nil
}
