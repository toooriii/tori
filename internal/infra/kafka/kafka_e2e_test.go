//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaToPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(
		context.Background(), 45*time.Second,
	)
	defer cancel()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Fatal("DATABASE_URL is required")
	}

	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:24092"),
		kgo.ConsumeTopics("trip.commands.v1.dlq"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	driverID := uuid.New()
	userID := uuid.New()
	commandID := uuid.New()

	makeCommand := func(id uuid.UUID) []byte {
		return []byte(fmt.Sprintf(`{
			"command_id": "%s",
			"user_id": "%s",
			"driver_id": "%s",
			"start_point": {
				"latitude": 59.93,
				"longitude": 30.31
			},
			"end_point": {
				"latitude": 59.95,
				"longitude": 30.35
			},
			"price": 1500,
			"issued_at": "%s"
		}`, id, userID, driverID,
			time.Now().UTC().Format(time.RFC3339)))
	}

	publish := func(body []byte) {
		t.Helper()

		err := client.ProduceSync(ctx, &kgo.Record{
			Topic: "trip.commands.v1",
			Key:   []byte(driverID.String()),
			Value: body,
		}).FirstErr()
		if err != nil {
			t.Fatal(err)
		}
	}

	waitTrip := func(id uuid.UUID) uuid.UUID {
		t.Helper()

		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		for {
			var tripID uuid.UUID

			err := db.QueryRow(ctx,
				`SELECT trip_id FROM processed_commands
				 WHERE command_id = $1`, id,
			).Scan(&tripID)

			if err == nil {
				return tripID
			}

			if !errors.Is(err, pgx.ErrNoRows) {
				t.Fatal(err)
			}

			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-ticker.C:
			}
		}
	}

	body := makeCommand(commandID)
	publish(body)

	tripID := waitTrip(commandID)

	publish(body)

	invalid := []byte(`{"invalid":true}`)
	publish(invalid)

	found := false

	for !found && ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 100)

		for _, r := range fetches.Records() {
			if string(r.Key) != driverID.String() {
				continue
			}

			if string(r.Value) != string(invalid) {
				t.Fatal("valid command unexpectedly sent to DLQ")
			}

			headers := make(map[string]string)
			for _, h := range r.Headers {
				headers[h.Key] = string(h.Value)
			}

			for _, key := range []string{
				"dlq.reason",
				"dlq.error",
				"dlq.original_topic",
				"dlq.original_partition",
				"dlq.original_offset",
				"dlq.occurred_at",
			} {
				if headers[key] == "" {
					t.Fatalf("missing header: %s", key)
				}
			}

			found = true
		}
	}

	if !found {
		t.Fatal("DLQ message not received")
	}

	var count int

	err = db.QueryRow(ctx,
		"SELECT count(*) FROM trips WHERE driver_id = $1",
		driverID,
	).Scan(&count)

	if err != nil || count != 1 {
		t.Fatalf("count=%d err=%v", count, err)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		"http://localhost:8080/api/v1/trips/"+tripID.String()+"/finish",
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("finish status=%d", resp.StatusCode)
	}

	nextCommandID := uuid.New()

	publish(makeCommand(nextCommandID))

	nextTripID := waitTrip(nextCommandID)

	if nextTripID == tripID {
		t.Fatal("expected a new trip")
	}

	t.Log("Kafka, PostgreSQL, duplicate and DLQ checks passed")
}
