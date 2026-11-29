package positions

import (
	"context"
	"errors"

	"github.com/google/uuid"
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

// Tracer создаёт спан обработки задачи со ссылкой на спан проверки сканера.
type Tracer interface {
	Start(ctx context.Context, traceID, spanID string, flags byte, remote bool) (context.Context, func(result string))
}

// PushGateway объявлен в пакете-потребителе: воркеры зависят от этого
// контракта, а не от конкретного HTTP-клиента.
type PushGateway interface {
	RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
}
