package positions

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

const (
	ResultSuccess   = "success"
	ResultError     = "error"
	ResultCancelled = "cancelled"
)

var (
	ErrPushTransport = errors.New("push transport error")
	ErrPushClient    = errors.New("push client rejected the request")
	ErrPushServer    = errors.New("push server is unavailable")
)

// CheckTracer создаёт спан одного цикла проверки и отдаёт его идентификаторы
// для связи со спанами обработки задач.
type CheckTracer interface {
	Start(ctx context.Context) (context.Context, func(result string))
	Link(ctx context.Context) Link
}

// StaleRepository объявлен в пакете-потребителе: сканер не зависит от
// конкретной реализации репозитория.
type StaleRepository interface {
	StaleTrips(ctx context.Context, staleAfter time.Duration) ([]domaintrip.StaleTrip, error)
}

// Tracer создаёт спан обработки задачи со ссылкой на спан проверки сканера.
type Tracer interface {
	Start(ctx context.Context, traceID, spanID string, flags byte, remote bool) (context.Context, func(result string))
}

// PushGateway объявлен в пакете-потребителе: воркеры зависят от этого
// контракта, а не от конкретного HTTP-клиента.
type PushGateway interface {
	RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
}
