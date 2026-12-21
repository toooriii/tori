//go:build integration

package kafka

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type partitionTestHandler struct {
	handle func(context.Context, []byte) (string, error)
}

func (h partitionTestHandler) Handle(
	ctx context.Context,
	body []byte,
) (string, error) {
	return h.handle(ctx, body)
}

func TestIndependentPartitions(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(), 30*time.Second,
	)
	defer cancel()

	brokers := []string{"localhost:24092"}
	topic := "test-partitions-" + uuid.NewString()
	group := "test-group-" + uuid.NewString()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	admin := kadm.NewClient(client)

	created, err := admin.CreateTopics(ctx, 2, 1, nil, topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := created[topic].Err; err != nil {
		t.Fatal(err)
	}

	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cleanupCancel()

		_, _ = admin.DeleteTopics(cleanupCtx, topic)
	}()

	started := make(chan struct{}, 1)
	finished := make(chan struct{}, 1)
	release := make(chan struct{})
	processed := make(chan string, 10)

	var once sync.Once

	unblock := func() {
		once.Do(func() {
			close(release)
		})
	}

	handler := partitionTestHandler{
		handle: func(ctx context.Context, body []byte) (string, error) {
			if string(body) == "slow-1" {
				started <- struct{}{}

				select {
				case <-release:
				case <-ctx.Done():
				}

				finished <- struct{}{}
			} else {
				processed <- string(body)
			}

			return "ok", nil
		},
	}

	consumer, err := NewConsumer(
		brokers,
		topic,
		group,
		topic+".dlq",
		handler,
		nil,
		slog.Default(),
	)
	if err != nil {
		t.Fatal(err)
	}

	defer consumer.Close()
	defer unblock()

	consumer.Start(ctx)

	publish := func(ctx context.Context, partition int32, value string) {
		t.Helper()

		err := client.ProduceSync(ctx, &kgo.Record{
			Topic:     topic,
			Partition: partition,
			Value:     []byte(value),
		}).FirstErr()
		if err != nil {
			t.Fatal(err)
		}
	}

	publish(ctx, 0, "slow-1")

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("slow partition did not start")
	}

	fastCtx, fastCancel := context.WithTimeout(ctx, 5*time.Second)
	defer fastCancel()

	publish(fastCtx, 0, "slow-2")
	publish(fastCtx, 1, "fast-1")

	waitMessage := func(ctx context.Context, want string) {
		t.Helper()

		select {
		case got := <-processed:
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("message %q was not processed", want)
		}
	}

	waitMessage(fastCtx, "fast-1")

	publish(fastCtx, 1, "fast-2")

	waitMessage(fastCtx, "fast-2")

	select {
	case <-finished:
		t.Fatal("slow partition finished too early")
	default:
	}

	unblock()

	waitMessage(ctx, "slow-2")

	t.Log("partitions are processed independently")
}
