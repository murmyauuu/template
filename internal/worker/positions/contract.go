package positions

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

var (
	ErrPushTransport = errors.New("push transport error")
	ErrPushClient    = errors.New("push client rejected the request")
	ErrPushServer    = errors.New("push server is unavailable")
)

// PushGateway объявлен в пакете-потребителе: воркеры зависят от этого
// контракта, а не от конкретного HTTP-клиента.
type PushGateway interface {
	RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error
}
