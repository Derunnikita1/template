package container

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"

	"github.com/Derunnikita1/template/internal/config"
	"github.com/Derunnikita1/template/internal/consumer/tripcommands"
	pushgateway "github.com/Derunnikita1/template/internal/gateway/push"
	grpctrip "github.com/Derunnikita1/template/internal/grpc/trip"
	grpcadd "github.com/Derunnikita1/template/internal/grpc/trip/addposition"
	grpccreate "github.com/Derunnikita1/template/internal/grpc/trip/create"
	grpcfinish "github.com/Derunnikita1/template/internal/grpc/trip/finish"
	grpcget "github.com/Derunnikita1/template/internal/grpc/trip/get"
	grpclist "github.com/Derunnikita1/template/internal/grpc/trip/listpositions"
	watchhandler "github.com/Derunnikita1/template/internal/grpc/trip/watchpositions"
	positionlisthandler "github.com/Derunnikita1/template/internal/http/position/list"
	positionsavehandler "github.com/Derunnikita1/template/internal/http/position/save"
	"github.com/Derunnikita1/template/internal/http/server"
	createhandler "github.com/Derunnikita1/template/internal/http/trip/create"
	finishhandler "github.com/Derunnikita1/template/internal/http/trip/finish"
	gethandler "github.com/Derunnikita1/template/internal/http/trip/get"
	"github.com/Derunnikita1/template/internal/infra/kafka"
	"github.com/Derunnikita1/template/internal/infra/postgres"
	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
	"github.com/Derunnikita1/template/internal/infra/resilience"
	"github.com/Derunnikita1/template/internal/infra/telemetry"
	triprepository "github.com/Derunnikita1/template/internal/repository/trip"
	positionlistuc "github.com/Derunnikita1/template/internal/usecase/position/list"
	positionsaveuc "github.com/Derunnikita1/template/internal/usecase/position/save"
	"github.com/Derunnikita1/template/internal/usecase/position/watch"
	createuc "github.com/Derunnikita1/template/internal/usecase/trip/create"
	finishuc "github.com/Derunnikita1/template/internal/usecase/trip/finish"
	getuc "github.com/Derunnikita1/template/internal/usecase/trip/get"
	"github.com/Derunnikita1/template/internal/worker/outbox"
	positionworker "github.com/Derunnikita1/template/internal/worker/positions"
)

const serviceVersion = "4.0.0"

type App struct {
	outboxWorker    *outbox.Worker
	positionHub     *watch.Hub
	grpcServer      *grpc.Server
	grpcHealth      *health.Server
	grpcAddr        string
	consumer        *kafka.Consumer
	publisher       *kafka.Publisher
	server          *http.Server
	pool            *pgxpool.Pool
	positionWorkers *positionworker.Pool
	pushGateway     *pushgateway.Gateway
	telemetry       *telemetry.Provider
	shutdownTimeout time.Duration
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now().UTC()
}

type uuidGenerator struct{}

func (uuidGenerator) New() uuid.UUID {
	return uuid.New()
}

func New(ctx context.Context, cfg config.Config) (_ *App, startupErr error) {
	telemetryProvider, err := telemetry.New(ctx, telemetry.Config{
		ServiceName: cfg.OTelServiceName,
		Version:     serviceVersion,
		LogLevel:    cfg.LogLevel,
		Sampler:     cfg.OTelTracesSampler,
	})
	if err != nil {
		return nil, fmt.Errorf("initialize telemetry: %w", err)
	}

	defer func() {
		if startupErr != nil {
			shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
			defer cancel()
			_ = telemetryProvider.Shutdown(shutdownCtx)
		}
	}()
	brokerMetrics, err := telemetry.NewMessagingRPC(telemetryProvider.Meter.Meter("trip-service/lab4"))
	if err != nil {
		return nil, err
	}
	pool, err := postgres.NewPool(ctx, postgres.Config{
		URL: cfg.DatabaseURL, MaxConns: cfg.DatabaseMaxConns, MinConns: cfg.DatabaseMinConns,
		MaxConnLifetime: cfg.DatabaseMaxConnLifetime, ConnectTimeout: cfg.DatabaseConnectTimeout,
	}, telemetryProvider.Meter.Meter("github.com/Derunnikita1/template/database"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if startupErr != nil {
			pool.Close()
		}
	}()
	repository := triprepository.New(pool)
	countCtx, cancel := context.WithTimeout(ctx, cfg.DatabaseQueryTimeout)
	activeTrips, err := repository.CountActive(countCtx)
	cancel()
	if err != nil {
		return nil, err
	}
	telemetryProvider.Metrics.SetActiveTrips(activeTrips)

	resilienceMetrics, err := telemetry.NewResilience(telemetryProvider.Meter.Meter("trip-service/lab5"))
	if err != nil {
		return nil, err
	}
	policy := resilience.Policy{Attempts: cfg.RetryAttempts, Initial: cfg.BackoffInitial, Max: cfg.BackoffMax, Multiplier: cfg.BackoffMultiplier, Jitter: cfg.BackoffJitter}
	bucket := resilience.NewBucket(cfg.PushRate, cfg.PushBurst, time.Now)
	breaker := resilience.NewBreaker(resilience.BreakerConfig{
		Failures: cfg.BreakerFailures, Successes: cfg.BreakerSuccesses, Cooldown: cfg.BreakerCooldown,
	}, time.Now, resilienceMetrics.BreakerTransition)
	txManager := transaction.NewManager(pool)
	clock := systemClock{}
	ids := uuidGenerator{}
	tracer := telemetryProvider.Tracer.Tracer("trip-service/integrations")
	pushGateway, err := pushgateway.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout, brokerMetrics, tracer, telemetryProvider.Logger)
	if err != nil {
		return nil, err
	}
	defer func() {
		if startupErr != nil {
			_ = pushGateway.Close()
		}
	}()
	positionWorkers, err := positionworker.New(
		repository,
		pushgateway.WithResilience(pushGateway, policy, bucket, breaker, resilienceMetrics),
		telemetryProvider.Metrics,
		positionworker.NewSystemTickerFactory(),
		telemetryProvider.Tracer.Tracer("github.com/Derunnikita1/template/worker/positions"),
		telemetryProvider.Logger,
		positionworker.Config{
			CheckInterval:  cfg.PositionCheckInterval,
			StaleAfter:     cfg.PositionStaleAfter,
			Workers:        cfg.PositionWorkers,
			QueueSize:      cfg.PositionQueueSize,
			RequestTimeout: cfg.PushRequestTimeout,
		},
	)
	if err != nil {
		return nil, err
	}
	publisher, err := kafka.NewPublisher(cfg.BrokerBrokers, cfg.BrokerTimeout, brokerMetrics, tracer)
	if err != nil {
		return nil, err
	}
	defer func() {
		if startupErr != nil {
			publisher.Close()
		}
	}()
	hub := watch.NewHub(cfg.PositionStreamBuffer)
	publisher.ConfigureRetry(policy, resilienceMetrics.Retry)
	outboxWorker := outbox.New(pool, publisher, resilienceMetrics, outbox.Config{Topic: cfg.TripEventsTopic, Timeout: cfg.BrokerTimeout + cfg.DatabaseQueryTimeout, Interval: cfg.OutboxPoll, Batch: cfg.OutboxBatch, Policy: policy}, telemetryProvider.Logger)
	events := completionEvents{hub: hub, events: kafka.NewOutbox(pool)}
	createUseCase := createuc.New(repository, repository, txManager, telemetryProvider.Metrics, clock, ids, telemetryProvider.Logger)
	getUseCase := getuc.New(repository)
	finishUseCase := finishuc.New(repository, repository, txManager, telemetryProvider.Metrics, clock, telemetryProvider.Logger, events)
	positionSaveUseCase := positionsaveuc.New(repository, txManager, telemetryProvider.Metrics, clock, positionWorkers, hub)
	positionListUseCase := positionlistuc.New(repository)

	handler := server.NewHandler(
		createhandler.New(createUseCase, telemetryProvider.Logger),
		gethandler.New(getUseCase, telemetryProvider.Logger),
		finishhandler.New(finishUseCase, telemetryProvider.Logger),
		positionsavehandler.New(positionSaveUseCase, telemetryProvider.Logger),
		positionlisthandler.New(positionListUseCase, telemetryProvider.Logger),
		pool,
		server.Config{QueryTimeout: cfg.DatabaseQueryTimeout},
	)

	commandUseCase := createuc.NewCommand(createUseCase, repository, cfg.DatabaseQueryTimeout)
	commandHandler := tripcommands.New(commandUseCase, publisher, cfg.TripCommandsDLQTopic, brokerMetrics, tracer, telemetryProvider.Logger)
	consumer, err := kafka.NewConsumer(cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup, cfg.BrokerTimeout,
		commandHandler, brokerMetrics, telemetryProvider.Logger)
	if err != nil {
		return nil, err
	}
	grpcServer, grpcHealth := newGRPC(&grpctrip.Service{
		Creator: grpccreate.New(createUseCase), Getter: grpcget.New(getUseCase), Finisher: grpcfinish.New(finishUseCase),
		PositionAdder: grpcadd.New(positionSaveUseCase), PositionLister: grpclist.New(positionListUseCase),
		PositionWatcher: watchhandler.New(watch.New(hub, getUseCase, cfg.DatabaseQueryTimeout)),
	}, telemetryProvider, brokerMetrics)

	return &App{
		outboxWorker: outboxWorker,
		positionHub:  hub,
		grpcServer:   grpcServer, grpcHealth: grpcHealth, grpcAddr: cfg.GRPCAddr,
		consumer: consumer, publisher: publisher,
		server: &http.Server{
			Addr:              cfg.HTTPAddr,
			Handler:           server.NewRouter(handler, telemetryProvider.Logger, telemetryProvider.Metrics),
			ReadTimeout:       cfg.HTTPReadTimeout,
			ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
			WriteTimeout:      cfg.HTTPWriteTimeout,
			IdleTimeout:       cfg.HTTPIdleTimeout,
		},
		pool:            pool,
		positionWorkers: positionWorkers,
		pushGateway:     pushGateway,
		telemetry:       telemetryProvider,
		shutdownTimeout: cfg.ShutdownTimeout,
	}, nil
}

func (a *App) Run(ctx context.Context) error {
	// All components can be cleaned up even if the gRPC address is already in use.
	consumerCtx, stopConsumer := context.WithCancel(context.WithoutCancel(ctx))
	defer stopConsumer()
	workCtx, abortConsumer := context.WithCancel(context.WithoutCancel(ctx))
	defer abortConsumer()
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		a.consumer.Run(consumerCtx, workCtx)
	}()

	outboxDone := make(chan struct{})
	go func() { defer close(outboxDone); a.outboxWorker.Run(consumerCtx) }()
	runErr := a.serve(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.shutdownTimeout)
	defer cancel()
	stopAbort := context.AfterFunc(shutdownCtx, abortConsumer)
	defer stopAbort()
	grpcDone := make(chan error, 1)
	go func() { grpcDone <- a.shutdownGRPC(shutdownCtx) }()
	serverErr := a.server.Shutdown(shutdownCtx)
	if serverErr != nil {
		serverErr = errors.Join(serverErr, a.server.Close())
	}
	grpcErr := <-grpcDone

	stopConsumer()
	a.positionWorkers.StopScanner()
	workersErr := a.positionWorkers.Shutdown(shutdownCtx)
	<-consumerDone
	<-outboxDone
	pushErr := a.pushGateway.Close()
	a.publisher.Close()
	a.pool.Close()
	telemetryErr := a.telemetry.Shutdown(shutdownCtx)
	if shutdownCtx.Err() != nil {
		a.telemetry.Logger.Warn("shutdown deadline exceeded", "err", shutdownCtx.Err())
	}
	a.telemetry.Logger.Info("service stopped")

	return errors.Join(runErr, serverErr, grpcErr, workersErr, pushErr, telemetryErr)
}

func (a *App) serve(ctx context.Context) error {
	listener, err := new(net.ListenConfig).Listen(ctx, "tcp", a.grpcAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	if err := a.positionWorkers.Start(context.WithoutCancel(ctx)); err != nil {
		_ = listener.Close()
		return err
	}

	a.telemetry.Logger.Info("service started", "http.addr", a.server.Addr, "grpc.addr", a.grpcAddr)
	serverErrors := make(chan error, 2)
	go func() {
		err := a.server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serverErrors <- err
	}()
	go func() { serverErrors <- a.grpcServer.Serve(listener) }()

	select {
	case <-ctx.Done():
		a.telemetry.Logger.Info("shutdown started")
		return nil
	case err := <-serverErrors:
		return err
	}
}
