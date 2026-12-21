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

const maxPollRecords = 32

type commandHandler interface {
	Handle(ctx context.Context, body []byte) (string, error)
}

type Consumer struct {
	client    *kgo.Client
	handler   commandHandler
	producer  *Producer
	dlqTopic  string
	log       *slog.Logger
	consumed  metric.Int64Counter
	cancel    context.CancelFunc
	done      chan struct{}
	group     string
	lag       metric.Int64Gauge
	workersMu sync.Mutex
	workersWG sync.WaitGroup
	workers   map[partitionKey]*partitionWorker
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
	c := &Consumer{
		handler:  handler,
		producer: producer,
		dlqTopic: dlqTopic,
		log:      log,
		done:     make(chan struct{}),
		group:    group,
		workers:  make(map[partitionKey]*partitionWorker),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsRevoked(c.revokePartitions),
		kgo.OnPartitionsLost(c.revokePartitions),
		kgo.FetchMaxWait(250*time.Millisecond),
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

	c.client = client
	c.consumed = consumed
	c.lag = lag

	return c, nil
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

	defer func() {
		c.stopPartitionWorkers()
		c.log.Info("kafka consumer stopped")
	}()

	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, maxPollRecords)

		if ctx.Err() != nil || fetches.IsClientClosed() {
			c.client.AllowRebalance()
			return
		}

		for _, fetchErr := range fetches.Errors() {
			c.log.WarnContext(ctx, "kafka fetch error",
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
				"error", fetchErr.Err,
			)
		}

		fetches.EachPartition(c.dispatch)

		c.client.AllowRebalance()
	}
}

func (c *Consumer) processRecord(
	parent context.Context,
	record *kgo.Record,
) error {
	ctx, cancel := context.WithTimeout(
		parent,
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
	if c.cancel != nil {
		c.cancel()
		<-c.done
	}

	c.client.CloseAllowingRebalance()
}
