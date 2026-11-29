package positions

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	ResultQueued    = "queued"
	ResultDuplicate = "duplicate"
	ResultDropped   = "dropped"
)

// Link описывает спан проверки, с которым воркер свяжет обработку задачи.
// Поля примитивными типами держат otel вне пакета воркеров.
type Link struct {
	TraceID    string
	SpanID     string
	TraceFlags byte
	IsRemote   bool
}

type Job struct {
	TripID       uuid.UUID
	DriverID     uuid.UUID
	LastActivity time.Time
	Link         Link
}

// Metrics отделяет метрики пула от SDK телеметрии.
type Metrics interface {
	StaleCheck(ctx context.Context, result string)
	QueueSizeAdd(ctx context.Context, delta int64)
	PushRequest(ctx context.Context, result string)
	PushDuration(ctx context.Context, duration time.Duration, result string)
	WorkersActiveAdd(ctx context.Context, delta int64)
}

// Queue — ограниченная очередь с дедупликацией. Канал хранит задачи, а map под
// мьютексом — поездки, которые сейчас в очереди. Проверка и добавление делаются
// в одной критической секции, поэтому один тик не поставит поездку дважды.
type Queue struct {
	jobs    chan Job
	active  map[uuid.UUID]struct{}
	mu      sync.Mutex
	metrics Metrics
	logger  *slog.Logger
}

func NewQueue(capacity int, metrics Metrics, logger *slog.Logger) *Queue {
	return &Queue{
		jobs:    make(chan Job, capacity),
		active:  make(map[uuid.UUID]struct{}),
		metrics: metrics,
		logger:  logger,
	}
}

// TryAdd не блокируется на полной очереди: задача дропается и останется без
// свежих координат, поэтому попадёт в выборку на следующем тике.
func (q *Queue) TryAdd(ctx context.Context, job Job) string {
	q.mu.Lock()
	if _, exists := q.active[job.TripID]; exists {
		q.mu.Unlock()
		q.metrics.StaleCheck(ctx, ResultDuplicate)
		return ResultDuplicate
	}
	select {
	case q.jobs <- job:
		q.active[job.TripID] = struct{}{}
		q.mu.Unlock()
		q.metrics.QueueSizeAdd(ctx, 1)
		q.metrics.StaleCheck(ctx, ResultQueued)
		return ResultQueued
	default:
		q.mu.Unlock()
		q.metrics.StaleCheck(ctx, ResultDropped)
		if q.logger != nil {
			q.logger.WarnContext(ctx, "position queue is full, task dropped", "trip_id", job.TripID)
		}
		return ResultDropped
	}
}

// Take ждёт задачу или выход по контексту. Закрытый канал тоже является сигналом:
// воркер завершается, а не крутится на потоке нулевых значений.
func (q *Queue) Take(ctx context.Context) (Job, bool) {
	select {
	case <-ctx.Done():
		return Job{}, false
	case job, ok := <-q.jobs:
		if !ok {
			return Job{}, false
		}
		q.metrics.QueueSizeAdd(ctx, -1)
		return job, true
	}
}

// Active сообщает, что поездка всё ещё ждёт обработки. Воркер проверяет его
// перед запросом в Push Service: координата могла прийти, пока задача лежала
// в канале.
func (q *Queue) Active(tripID uuid.UUID) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	_, exists := q.active[tripID]
	return exists
}

// Remove убирает поездку из дедупликации — при отмене по координате или после
// обработки задачи.
func (q *Queue) Remove(tripID uuid.UUID) {
	q.mu.Lock()
	delete(q.active, tripID)
	q.mu.Unlock()
}

func (q *Queue) Close() {
	close(q.jobs)
}
