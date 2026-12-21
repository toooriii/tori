package container

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/toooriii/tori/internal/config"
	"github.com/toooriii/tori/internal/consumer/tripcommands"
	"github.com/toooriii/tori/internal/gateway/push"
	grpcTransport "github.com/toooriii/tori/internal/grpc"
	grpcCreate "github.com/toooriii/tori/internal/grpc/trip/create"
	grpcFinish "github.com/toooriii/tori/internal/grpc/trip/finish"
	grpcGet "github.com/toooriii/tori/internal/grpc/trip/get"
	grpcAdd "github.com/toooriii/tori/internal/grpc/trip/position/add"
	grpcList "github.com/toooriii/tori/internal/grpc/trip/position/list"
	grpcWatch "github.com/toooriii/tori/internal/grpc/trip/position/watch"
	createHandler "github.com/toooriii/tori/internal/http/trip/create"
	finishHandler "github.com/toooriii/tori/internal/http/trip/finish"
	getHandler "github.com/toooriii/tori/internal/http/trip/get"
	positionAddHandler "github.com/toooriii/tori/internal/http/trip/position/add"
	positionListHandler "github.com/toooriii/tori/internal/http/trip/position/list"
	"github.com/toooriii/tori/internal/infra/kafka"
	"github.com/toooriii/tori/internal/infra/postgres"
	"github.com/toooriii/tori/internal/infra/postgres/transaction"
	idemRepo "github.com/toooriii/tori/internal/repository/idempotency"
	outboxRepo "github.com/toooriii/tori/internal/repository/outbox"
	posRepo "github.com/toooriii/tori/internal/repository/position"
	commandRepo "github.com/toooriii/tori/internal/repository/processedcommand"
	tripRepo "github.com/toooriii/tori/internal/repository/trip"
	positionStream "github.com/toooriii/tori/internal/stream/positions"
	createUC "github.com/toooriii/tori/internal/usecase/trip/create"
	finishUC "github.com/toooriii/tori/internal/usecase/trip/finish"
	getUC "github.com/toooriii/tori/internal/usecase/trip/get"
	positionAddUC "github.com/toooriii/tori/internal/usecase/trip/position/add"
	positionListUC "github.com/toooriii/tori/internal/usecase/trip/position/list"
	outboxWorker "github.com/toooriii/tori/internal/worker/outbox"
	"github.com/toooriii/tori/internal/worker/positions"
)

type Container struct {
	Log         *slog.Logger
	Pool        *pgxpool.Pool
	Tx          *transaction.Manager
	PositionHub *positionStream.Hub

	CreateTrip         *createHandler.Handler
	GetTrip            *getHandler.Handler
	FinishTrip         *finishHandler.Handler
	CreateTripPosition *positionAddHandler.Handler
	ListTripPositions  *positionListHandler.Handler

	Ping      func(ctx context.Context) error
	Positions *positions.Component

	PushClient *push.Client
	GRPCServer *grpcTransport.Server
	Producer   *kafka.Producer
	Consumer   *kafka.Consumer
	Outbox     *outboxWorker.Publisher
}

type tickerAdapter struct {
	t *time.Ticker
}

func (a tickerAdapter) C() <-chan time.Time { return a.t.C }
func (a tickerAdapter) Stop()               { a.t.Stop() }

func newTicker(d time.Duration) positions.Ticker {
	return tickerAdapter{t: time.NewTicker(d)}
}

func New(ctx context.Context, cfg config.Config, log *slog.Logger) (*Container, error) {
	pool, err := postgres.NewPool(ctx, cfg.Database)
	if err != nil {
		return nil, err
	}

	tx := transaction.New(pool, pgx.ReadCommitted)

	trips := tripRepo.New(tx)
	idem := idemRepo.New(tx)
	positionsRepo := posRepo.New(tx)
	processedCommands := commandRepo.New(tx)
	outboxEvents := outboxRepo.New(tx)

	pushClient, err := push.New(
		cfg.Positions.PushGRPCAddr,
		cfg.Positions.PushTimeout,
		cfg.Positions.Retry,
		cfg.Positions.RateLimitRPS,
		cfg.Positions.RateLimitBurst,
		cfg.Positions.Breaker,
	)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("push client: %w", err)
	}

	positionsComponent, err := positions.New(
		cfg.Positions,
		trips,
		pushClient,
		log,
		newTicker,
	)
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, fmt.Errorf("positions component: %w", err)
	}

	producer, err := kafka.NewProducer(
		cfg.Kafka.Brokers,
		cfg.Kafka.EventsTopic,
		log,
		cfg.Positions.Retry,
	)
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, fmt.Errorf("kafka producer: %w", err)
	}

	outboxPublisher, err := outboxWorker.New(
		outboxEvents,
		tx,
		producer,
		cfg.Outbox,
		cfg.Positions.Retry,
		log,
	)
	if err != nil {
		producer.Close()
		_ = pushClient.Close()
		pool.Close()

		return nil, fmt.Errorf("outbox publisher: %w", err)
	}

	create := createUC.New(trips, idem, tx)

	commandUC := createUC.NewCommand(
		create,
		processedCommands,
	)

	commandHandler := tripcommands.New(commandUC)

	consumer, err := kafka.NewConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.CommandsTopic,
		cfg.Kafka.ConsumerGroup,
		cfg.Kafka.DLQTopic,
		commandHandler,
		producer,
		log,
	)
	if err != nil {
		producer.Close()
		_ = pushClient.Close()
		pool.Close()

		return nil, fmt.Errorf("kafka consumer: %w", err)
	}

	hub := positionStream.New(32)

	get := getUC.New(trips)

	finish := finishUC.New(
		trips,
		tx,
		outboxEvents,
		hub,
	)

	posAdd := positionAddUC.New(
		positionsRepo,
		tx,
		positionsComponent,
		hub,
	)

	posList := positionListUC.New(trips, positionsRepo)

	return &Container{
		Log:                log,
		Pool:               pool,
		Tx:                 tx,
		CreateTrip:         createHandler.New(create),
		GetTrip:            getHandler.New(get),
		FinishTrip:         finishHandler.New(finish),
		CreateTripPosition: positionAddHandler.New(posAdd),
		ListTripPositions:  positionListHandler.New(posList),
		Ping:               pool.Ping,
		Positions:          positionsComponent,
		PushClient:         pushClient,
		Producer:           producer,
		Consumer:           consumer,
		PositionHub:        hub,
		Outbox:             outboxPublisher,
		GRPCServer: grpcTransport.New(
			grpcCreate.New(create),
			grpcGet.New(get),
			grpcFinish.New(finish),
			grpcAdd.New(posAdd),
			grpcList.New(posList),
			grpcWatch.New(get, hub),
		),
	}, nil
}

func (c *Container) Close() {
	if c.Consumer != nil {
		c.Consumer.Close()
	}

	if c.Producer != nil {
		c.Producer.Close()
	}

	if c.PushClient != nil {
		if err := c.PushClient.Close(); err != nil {
			c.Log.Error("close push client", "error", err)
		}
	}

	if c.Pool != nil {
		c.Pool.Close()
	}
}
