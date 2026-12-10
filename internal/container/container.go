package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/murmyauuu/template/api"
	"github.com/murmyauuu/template/internal/config"
	"github.com/murmyauuu/template/internal/consumer/tripcommands"
	pushgateway "github.com/murmyauuu/template/internal/gateway/push"
	rpcserver "github.com/murmyauuu/template/internal/grpc/server"
	rpctrip "github.com/murmyauuu/template/internal/grpc/trip"
	"github.com/murmyauuu/template/internal/grpc/trip/watchpositions"
	httpx "github.com/murmyauuu/template/internal/http"
	"github.com/murmyauuu/template/internal/http/domainerror"
	"github.com/murmyauuu/template/internal/http/middleware"
	tripcreate "github.com/murmyauuu/template/internal/http/trip/create"
	tripfinish "github.com/murmyauuu/template/internal/http/trip/finish"
	tripget "github.com/murmyauuu/template/internal/http/trip/get"
	positioncreate "github.com/murmyauuu/template/internal/http/trip/position/create"
	positionlist "github.com/murmyauuu/template/internal/http/trip/position/list"
	"github.com/murmyauuu/template/internal/infra/kafka"
	"github.com/murmyauuu/template/internal/infra/postgres"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
	"github.com/murmyauuu/template/internal/infra/telemetry"
	"github.com/murmyauuu/template/internal/repository/trip"
	uccreate "github.com/murmyauuu/template/internal/usecase/trip/create"
	ucfinish "github.com/murmyauuu/template/internal/usecase/trip/finish"
	ucget "github.com/murmyauuu/template/internal/usecase/trip/get"
	ucpositioncreate "github.com/murmyauuu/template/internal/usecase/trip/position/create"
	ucpositionlist "github.com/murmyauuu/template/internal/usecase/trip/position/list"
	"github.com/murmyauuu/template/internal/worker/positions"
)

type Container struct {
	Server   *http.Server
	GRPC     *rpcserver.Server
	Logger   *slog.Logger
	Shutdown func(context.Context) error
}

type backgroundJobs struct {
	stopScan      func(context.Context) error
	stopWorkers   func(context.Context) error
	closeQueue    func()
	cancelWorkers context.CancelFunc
	closeGateway  func()
}

func (b *backgroundJobs) stop(ctx context.Context) error {
	var err error
	// Сканер останавливается первым: после него в очередь больше не поступает
	// задач. Затем закрываем очередь и даем воркерам доработать уже взятое.
	err = errors.Join(err, b.stopScan(ctx))
	b.closeQueue()
	err = errors.Join(err, b.stopWorkers(ctx))
	b.cancelWorkers()
	b.closeGateway()
	return err
}

func newRouter(s api.ServerInterface, logger *slog.Logger, meter metric.Meter) *chi.Mux {
	router := chi.NewRouter()
	// Tracing (otelhttp) → Logging → Metrics → Recover → handler. Recover стоит
	// ближе всего к хендлеру: при panic он превращает её в обычный 500, поэтому
	// метрики, лог и статус спана успевают увидеть итоговый код ответа.
	router.Use(middleware.Tracing)
	router.Use(middleware.Logging(logger))
	router.Use(middleware.Metrics(meter))
	router.Use(middleware.Recover(logger))

	api.HandlerWithOptions(s, api.ChiServerOptions{
		BaseRouter:       router,
		ErrorHandlerFunc: domainerror.ErrorHandler,
	})
	return router
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	logger, shutdown, err := telemetry.Setup(ctx, telemetry.Config{
		ServiceName: cfg.Telemetry.ServiceName,
		Endpoint:    cfg.Telemetry.Endpoint,
		Protocol:    cfg.Telemetry.Protocol,
		Sampler:     cfg.Telemetry.Sampler,
		SamplerArg:  cfg.Telemetry.SamplerArg,
		LogLevel:    cfg.LogLevel,
	})
	if err != nil {
		return nil, fmt.Errorf("setup telemetry: %w", err)
	}

	pool, err := postgres.Open(ctx, cfg.Database)
	if err != nil {
		_ = shutdown(ctx)
		return nil, fmt.Errorf("open database: %w", err)
	}

	tx := transaction.NewTxManager(pool, cfg.Database.QueryTimeout)
	repo := trip.NewRepository(pool, cfg.Database.QueryTimeout)
	history := trip.NewHistoryRepository(pool, cfg.Database.QueryTimeout)
	idempotency := trip.NewIdempotencyRepository(pool, cfg.Database.QueryTimeout)

	meter := otelMeter()
	metrics := telemetry.NewTripMetrics(meter)

	createUC := uccreate.New(repo, tx, history, idempotency, cfg.IdempotencyTTL, metrics, logger)
	getUC := ucget.New(repo)
	watch := watchpositions.New()
	positionCreateUC := ucpositioncreate.New(repo, tx, metrics, watch)
	positionListUC := ucpositionlist.New(repo)

	queue := positions.NewQueue(cfg.Positions.QueueSize, metrics, logger)
	gateway, err := newPushGateway(cfg, logger, meter)
	if err != nil {
		pool.Close()
		_ = shutdown(ctx)
		return nil, fmt.Errorf("build Push gateway: %w", err)
	}
	var publisher ucfinish.CompletedPublisher
	var consumer *tripcommands.Consumer
	closeProducer := func() {}
	if len(cfg.Kafka.Brokers) != 0 {
		producer, err := kafka.NewProducer(cfg.Kafka.Brokers, cfg.Kafka.EventsTopic, meter)
		if err != nil {
			gateway.Close()
			pool.Close()
			_ = shutdown(ctx)
			return nil, fmt.Errorf("build Kafka producer: %w", err)
		}
		publisher, closeProducer = producer, producer.Close
		consumer, err = tripcommands.New(cfg.Kafka.Brokers, cfg.Kafka.CommandsTopic, cfg.Kafka.ConsumerGroup, cfg.Kafka.CommandsDLQTopic,
			uccreate.NewCommandUsecase(createUC, repo), logger, meter)
		if err != nil {
			closeProducer()
			gateway.Close()
			pool.Close()
			_ = shutdown(ctx)
			return nil, fmt.Errorf("build Kafka consumer: %w", err)
		}
	}
	finishUC := ucfinish.New(repo, tx, history, metrics, logger, publisher, watch)
	grpcServer, err := rpcserver.New(&rpctrip.Service{
		Create: createUC, Get: getUC, Finish: finishUC,
		Add: positionCreateUC, List: positionListUC, Queue: queue, Watch: watch,
	}, logger, meter)
	if err != nil {
		if consumer != nil {
			consumer.Close()
		}
		closeProducer()
		gateway.Close()
		pool.Close()
		_ = shutdown(ctx)
		return nil, fmt.Errorf("build gRPC server: %w", err)
	}

	stopConsumer := func(context.Context) error { return nil }
	if consumer != nil {
		consumeCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer cancelWork()
			consumer.Run(consumeCtx, workCtx)
		}()
		stopConsumer = func(ctx context.Context) error {
			cancel()
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				cancelWork()
				return ctx.Err()
			}
		}
	}

	scanner := positions.NewScanner(
		repo, queue, cfg.Positions.StaleAfter,
		positions.NewTicker(cfg.Positions.CheckInterval),
		telemetry.NewScannerTracer(), logger,
	)
	workers := positions.NewPool(
		queue, gateway, metrics, telemetry.NewWorkerTracer(),
		logger, cfg.Positions.Workers, cfg.Positions.PushTimeout,
	)

	workerCtx, cancelWorkers := context.WithCancel(context.WithoutCancel(ctx))
	workers.Start(workerCtx)
	scanCtx, cancelScan := context.WithCancel(ctx)
	scanner.Start(scanCtx)
	background := &backgroundJobs{
		stopScan: func(shutdownCtx context.Context) error {
			cancelScan()
			return scanner.Stop(shutdownCtx)
		},
		stopWorkers:   workers.Stop,
		closeQueue:    queue.Close,
		cancelWorkers: cancelWorkers,
		closeGateway:  gateway.Close,
	}

	createHandler := &tripcreate.Handler{Usecase: createUC, Logger: logger}
	getHandler := &tripget.Handler{Usecase: getUC, Logger: logger}
	finishHandler := &tripfinish.Handler{Usecase: finishUC, Logger: logger}
	positionCreateHandler := &positioncreate.Handler{Usecase: positionCreateUC, Queue: queue, Logger: logger}
	positionListHandler := &positionlist.Handler{Usecase: positionListUC, Logger: logger}

	composite := &server{
		create:         createHandler,
		get:            getHandler,
		finish:         finishHandler,
		positionCreate: positionCreateHandler,
		positionList:   positionListHandler,
		pool:           pool,
		queryTimeout:   cfg.Database.QueryTimeout,
		logger:         logger,
	}

	router := newRouter(composite, logger, meter)

	srv := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           router,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
	}

	c := &Container{Server: srv, GRPC: grpcServer, Logger: logger, Shutdown: func(ctx context.Context) error {
		watch.Close()
		grpcStopped := make(chan error, 1)
		go func() { grpcStopped <- grpcServer.Shutdown(ctx) }()
		consumerStopped := make(chan error, 1)
		go func() { consumerStopped <- stopConsumer(ctx) }()
		err := srv.Shutdown(ctx)
		if err != nil {
			err = errors.Join(err, srv.Close())
		}
		err = errors.Join(err, <-grpcStopped, <-consumerStopped)
		err = errors.Join(err, background.stop(ctx))
		closeProducer()
		pool.Close()
		// Коллектор может быть недоступен: это не должно срывать остановку сервиса.
		if telemetryErr := shutdown(ctx); telemetryErr != nil {
			logger.WarnContext(ctx, "telemetry shutdown failed", "error", telemetryErr)
		}
		return err
	}}
	return c, nil
}

type server struct {
	create         *tripcreate.Handler
	get            *tripget.Handler
	finish         *tripfinish.Handler
	positionCreate *positioncreate.Handler
	positionList   *positionlist.Handler
	pool           *pgxpool.Pool
	queryTimeout   time.Duration
	logger         *slog.Logger
}

func (s *server) CreateTrip(w http.ResponseWriter, r *http.Request, params api.CreateTripParams) {
	s.create.CreateTrip(w, r, params)
}

func (s *server) GetTrip(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	s.get.GetTrip(w, r, tripID)
}

func (s *server) FinishTrip(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	s.finish.FinishTrip(w, r, tripID)
}

func (s *server) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	s.positionCreate.CreateTripPosition(w, r, tripID)
}

func (s *server) ListTripPositions(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	s.positionList.ListTripPositions(w, r, tripID)
}

func (s *server) Health(w http.ResponseWriter, r *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, "application/json", api.HealthResponse{Status: api.Ok})
}

func (s *server) Ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.queryTimeout)
	defer cancel()
	if err := s.pool.Ping(ctx); err != nil {
		s.logger.WarnContext(r.Context(), "database readiness check failed", "error", err)
		httpx.WriteJSON(w, http.StatusServiceUnavailable, "application/json", api.HealthResponse{Status: api.Unavailable})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, "application/json", api.HealthResponse{Status: api.Ok})
}

type pushConnection interface {
	positions.PushGateway
	Close()
}

func newPushGateway(cfg config.Config, logger *slog.Logger, meter metric.Meter) (pushConnection, error) {
	if cfg.GRPC.PushAddr != "" {
		gateway, err := pushgateway.NewGRPC(cfg.GRPC.PushAddr, cfg.Positions.PushTimeout, logger, meter)
		if err != nil {
			return nil, err
		}
		return gateway, nil
	}
	return pushgateway.New(cfg.Positions.PushURL, cfg.Positions.PushTimeout), nil
}

func otelMeter() metric.Meter {
	return otel.Meter("trip-service")
}
