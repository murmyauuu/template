package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type noopTracer struct{}

func (noopTracer) Start(ctx context.Context, _, _ string, _ byte, _ bool) (context.Context, func(string)) {
	return ctx, func(string) {}
}

// Pool — фиксированное число воркеров на всё время жизни сервиса. Задачи не
// создают горутин: каждая обрабатывается одним из уже работающих воркеров.
type Pool struct {
	queue   *Queue
	gateway PushGateway
	metrics Metrics
	tracer  Tracer
	logger  *slog.Logger
	count   int
	timeout time.Duration

	wg   sync.WaitGroup
	done chan struct{}
}

func NewPool(queue *Queue, gateway PushGateway, metrics Metrics, tracer Tracer, logger *slog.Logger, count int, timeout time.Duration) *Pool {
	if tracer == nil {
		tracer = noopTracer{}
	}
	if count < 1 {
		count = 1
	}
	return &Pool{
		queue: queue, gateway: gateway, metrics: metrics, tracer: tracer,
		logger: logger, count: count, timeout: timeout, done: make(chan struct{}),
	}
}

// Start запускает воркеров. Контекст должен жить до закрытия очереди: на
// остановку сервиса компонент закрывает очередь, а не отменяет этот контекст.
func (p *Pool) Start(ctx context.Context) {
	for range p.count {
		p.wg.Add(1)
		go p.loop(ctx)
	}
	go func() {
		p.wg.Wait()
		close(p.done)
	}()
}

func (p *Pool) loop(ctx context.Context) {
	defer p.wg.Done()
	p.metrics.WorkersActiveAdd(ctx, 1)
	defer p.metrics.WorkersActiveAdd(ctx, -1)
	for {
		job, ok := p.queue.Take(ctx)
		if !ok {
			return
		}
		result := p.handle(ctx, job)
		p.metrics.PushRequest(ctx, result)
	}
}

func (p *Pool) handle(ctx context.Context, job Job) (result string) {
	defer p.queue.Remove(job.TripID)

	// Координата могла прийти, пока задача лежала в очереди.
	if !p.queue.Active(job.TripID) {
		return ResultCancelled
	}

	jobCtx, finishSpan := p.tracer.Start(ctx, job.Link.TraceID, job.Link.SpanID, job.Link.TraceFlags, job.Link.IsRemote)
	defer func() { finishSpan(result) }()
	jobCtx, cancel := context.WithTimeout(jobCtx, p.timeout)
	defer cancel()

	start := time.Now()
	err := p.gateway.RequestPosition(jobCtx, job.DriverID, job.TripID)
	p.metrics.PushDuration(jobCtx, time.Since(start), resultFor(err))
	if err != nil {
		if p.logger != nil {
			p.logger.WarnContext(jobCtx, "push request failed", "trip_id", job.TripID, "error", err)
		}
		return ResultError
	}
	return ResultSuccess
}

func resultFor(err error) string {
	if err != nil {
		return ResultError
	}
	return ResultSuccess
}

// Stop ждёт, пока воркеры разберут закрытую очередь, но не дольше переданного
// контекста. Очередь закрывает владелец компонента до вызова Stop.
func (p *Pool) Stop(ctx context.Context) error {
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
