package positions

import (
	"context"
	"log/slog"
	"time"
)

type Ticker interface {
	C() <-chan time.Time
	Stop()
}

type realTicker struct {
	ticker *time.Ticker
}

func NewTicker(interval time.Duration) Ticker {
	return &realTicker{ticker: time.NewTicker(interval)}
}

func (t *realTicker) C() <-chan time.Time { return t.ticker.C }
func (t *realTicker) Stop()               { t.ticker.Stop() }

type noopCheckTracer struct{}

func (noopCheckTracer) Start(ctx context.Context) (context.Context, func(string)) {
	return ctx, func(string) {}
}
func (noopCheckTracer) Link(context.Context) Link { return Link{} }

// Scanner раз в тик забирает из базы готовый список поездок и кладёт их в
// очередь. Состояние поездок в памяти не хранится: между тиками источник
// правды — база данных.
type Scanner struct {
	repo       StaleRepository
	queue      *Queue
	staleAfter time.Duration
	ticker     Ticker
	tracer     CheckTracer
	logger     *slog.Logger
	done       chan struct{}
}

func NewScanner(repo StaleRepository, queue *Queue, staleAfter time.Duration, ticker Ticker, tracer CheckTracer, logger *slog.Logger) *Scanner {
	if tracer == nil {
		tracer = noopCheckTracer{}
	}
	return &Scanner{
		repo: repo, queue: queue, staleAfter: staleAfter,
		ticker: ticker, tracer: tracer, logger: logger, done: make(chan struct{}),
	}
}

func (s *Scanner) Start(ctx context.Context) {
	go s.loop(ctx)
}

func (s *Scanner) loop(ctx context.Context) {
	defer close(s.done)
	defer s.ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.ticker.C():
			s.tick(ctx)
		}
	}
}

func (s *Scanner) tick(ctx context.Context) {
	checkCtx, finish := s.tracer.Start(ctx)
	result := ResultSuccess
	defer func() { finish(result) }()

	trips, err := s.repo.StaleTrips(checkCtx, s.staleAfter)
	if err != nil {
		result = ResultError
		if s.logger != nil {
			s.logger.WarnContext(checkCtx, "stale trip selection failed", "error", err)
		}
		return
	}
	link := s.tracer.Link(checkCtx)
	for _, trip := range trips {
		s.queue.TryAdd(checkCtx, Job{
			TripID: trip.Id, DriverID: trip.DriverId,
			LastActivity: trip.LastActivity, Link: link,
		})
	}
}

func (s *Scanner) Stop(ctx context.Context) error {
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
