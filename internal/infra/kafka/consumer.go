package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/toooriii/tori/internal/consumer/tripcommands"
)

type commandHandler interface {
	Handle(ctx context.Context, body []byte) (string, error)
}

type Consumer struct {
	client   *kgo.Client
	handler  commandHandler
	producer *Producer
	dlqTopic string
	log      *slog.Logger
	consumed metric.Int64Counter
	cancel   context.CancelFunc
	done     chan struct{}
	group    string
	lag      metric.Int64Gauge
}

func NewConsumer(
	brokers []string,
	topic string,
	group string,
	dlqTopic string,
	handler commandHandler,
	producer *Producer,
	log *slog.Logger,
) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}

	consumed, err := otel.Meter("trip-service/kafka").
		Int64Counter(
			"tripgo.commands.consumed",
			metric.WithUnit("{command}"),
		)
	if err != nil {
		client.Close()
		return nil, err
	}

	lag, err := otel.Meter("trip-service/kafka").
		Int64Gauge(
			"tripgo.consumer.lag",
			metric.WithUnit("{message}"),
		)
	if err != nil {
		client.Close()
		return nil, err
	}

	return &Consumer{
		client:   client,
		handler:  handler,
		producer: producer,
		dlqTopic: dlqTopic,
		log:      log,
		consumed: consumed,
		done:     make(chan struct{}),
		group:    group,
		lag:      lag,
	}, nil
}

func (c *Consumer) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel

	go func() {
		defer close(c.done)

		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			c.run(runCtx)
		}()

		go func() {
			defer wg.Done()
			c.monitorLag(runCtx)
		}()

		wg.Wait()
	}()
}

func (c *Consumer) run(ctx context.Context) {
	c.log.Info("kafka consumer started")

	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, 32)

		if ctx.Err() != nil {
			c.client.AllowRebalance()
			break
		}

		for _, fetchErr := range fetches.Errors() {
			c.log.WarnContext(ctx, "kafka fetch error",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", fetchErr.Err,
			)
		}

		var wg sync.WaitGroup

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}

			wg.Add(1)

			go func(p kgo.FetchTopicPartition) {
				defer wg.Done()

				c.processPartition(ctx, p)
			}(p)
		})

		wg.Wait()

		c.client.AllowRebalance()

		if len(fetches.Errors()) > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}

	c.log.Info("kafka consumer stopped")
}

func (c *Consumer) processPartition(
	ctx context.Context,
	p kgo.FetchTopicPartition,
) {
	for _, record := range p.Records {
		if ctx.Err() != nil {
			return
		}

		if err := c.processRecord(ctx, record); err != nil {
			c.log.ErrorContext(ctx, "kafka processing interrupted",
				"topic", record.Topic,
				"partition", record.Partition,
				"offset", record.Offset,
				"error", err,
			)

			c.client.SetOffsets(
				map[string]map[int32]kgo.EpochOffset{
					record.Topic: {
						record.Partition: {
							Epoch:  record.LeaderEpoch,
							Offset: record.Offset,
						},
					},
				},
			)

			return
		}
	}
}

func (c *Consumer) processRecord(
	parent context.Context,
	record *kgo.Record,
) error {
	ctx, cancel := context.WithTimeout(
		context.WithoutCancel(parent),
		8*time.Second,
	)
	defer cancel()

	carrier := propagation.MapCarrier{}

	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}

	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)

	ctx, span := otel.Tracer("trip-service/kafka").Start(
		ctx,
		"consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String(
				"messaging.destination.name", record.Topic,
			),
			attribute.Int(
				"messaging.kafka.partition",
				int(record.Partition),
			),
			attribute.Int64(
				"messaging.kafka.offset", record.Offset,
			),
		),
	)
	defer span.End()

	result, err := c.handler.Handle(ctx, record.Value)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())

		reason := "processing_error"

		switch {
		case errors.Is(err, tripcommands.ErrInvalidJSON):
			reason = "invalid_json"

		case errors.Is(err, tripcommands.ErrInvalidCommand):
			reason = "invalid_command"
		}

		if dlqErr := c.producer.PublishDLQ(
			ctx,
			c.dlqTopic,
			record,
			reason,
			err,
		); dlqErr != nil {
			span.RecordError(dlqErr)
			return dlqErr
		}

		result = tripcommands.ResultDLQ
	}

	if err := c.client.CommitRecords(ctx, record); err != nil {
		span.RecordError(err)
		span.SetStatus(otelcodes.Error, err.Error())

		return fmt.Errorf("commit kafka offset: %w", err)
	}

	c.consumed.Add(ctx, 1,
		metric.WithAttributes(
			attribute.String("result", result),
		),
	)

	c.log.InfoContext(ctx, "kafka command consumed",
		"partition", record.Partition,
		"offset", record.Offset,
		"result", result,
	)

	return nil
}

func (c *Consumer) Stop(ctx context.Context) {
	if c.cancel == nil {
		return
	}

	c.cancel()

	select {
	case <-c.done:
	case <-ctx.Done():
		c.log.Warn("kafka consumer shutdown timeout")
	}
}

func (c *Consumer) Close() {
	c.client.CloseAllowingRebalance()
}
