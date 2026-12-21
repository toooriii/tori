package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	initialRetryDelay = time.Second
	maxRetryDelay     = 30 * time.Second
)

type partitionKey struct {
	topic     string
	partition int32
}

type partitionWorker struct {
	key    partitionKey
	ctx    context.Context
	cancel context.CancelFunc
	stop   chan struct{}
	done   chan struct{}
	wake   chan struct{}

	mu      sync.Mutex
	records []*kgo.Record
	paused  bool
}

func (c *Consumer) dispatch(p kgo.FetchTopicPartition) {
	if len(p.Records) == 0 {
		return
	}

	key := partitionKey{
		topic:     p.Topic,
		partition: p.Partition,
	}

	c.workersMu.Lock()
	defer c.workersMu.Unlock()

	w, ok := c.workers[key]
	if !ok {
		ctx, cancel := context.WithCancel(context.Background())

		w = &partitionWorker{
			key:    key,
			ctx:    ctx,
			cancel: cancel,
			stop:   make(chan struct{}),
			done:   make(chan struct{}),
			wake:   make(chan struct{}, 1),
		}

		c.workers[key] = w

		c.workersWG.Add(1)
		go c.runPartitionWorker(w)
	}

	w.mu.Lock()

	if !w.paused {
		c.client.PauseFetchPartitions(
			map[string][]int32{
				key.topic: {key.partition},
			},
		)
		w.paused = true
	}

	w.records = append(w.records, p.Records...)

	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (c *Consumer) runPartitionWorker(w *partitionWorker) {
	defer c.workersWG.Done()
	defer close(w.done)
	defer w.cancel()

	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.stop:
			return
		default:
		}

		w.mu.Lock()

		if len(w.records) == 0 {
			if w.paused {
				c.client.ResumeFetchPartitions(
					map[string][]int32{
						w.key.topic: {w.key.partition},
					},
				)
				w.paused = false
			}

			w.mu.Unlock()

			select {
			case <-w.ctx.Done():
				return
			case <-w.stop:
				return
			case <-w.wake:
				continue
			}
		}

		record := w.records[0]
		w.records[0] = nil
		w.records = w.records[1:]

		w.mu.Unlock()

		if !c.processWithRetry(w, record) {
			return
		}
	}
}

func (c *Consumer) processWithRetry(
	w *partitionWorker,
	record *kgo.Record,
) bool {
	delay := initialRetryDelay

	for {
		select {
		case <-w.ctx.Done():
			return false
		case <-w.stop:
			return false
		default:
		}

		err := c.processRecord(w.ctx, record)
		if err == nil {
			return true
		}

		c.log.ErrorContext(
			w.ctx,
			"kafka processing interrupted, retrying",
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
			"retry_delay", delay.String(),
			"error", err,
		)

		select {
		case <-w.ctx.Done():
			return false
		case <-w.stop:
			return false
		case <-time.After(delay):
		}

		delay = min(delay*2, maxRetryDelay)
	}
}

func (c *Consumer) revokePartitions(
	_ context.Context,
	client *kgo.Client,
	revoked map[string][]int32,
) {
	c.workersMu.Lock()

	var stopped []*partitionWorker

	for topic, partitions := range revoked {
		for _, partition := range partitions {
			key := partitionKey{
				topic:     topic,
				partition: partition,
			}

			if w, ok := c.workers[key]; ok {
				w.cancel()
				stopped = append(stopped, w)
				delete(c.workers, key)
			}
		}
	}

	c.workersMu.Unlock()

	for _, w := range stopped {
		<-w.done
	}

	client.ResumeFetchPartitions(revoked)
}

func (c *Consumer) stopPartitionWorkers() {
	c.workersMu.Lock()

	for _, w := range c.workers {
		close(w.stop)
	}

	c.workersMu.Unlock()

	c.workersWG.Wait()
}
