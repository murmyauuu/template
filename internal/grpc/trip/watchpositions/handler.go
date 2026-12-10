package watchpositions

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
	"github.com/murmyauuu/template/internal/grpc/trip/get"
)

const finishDrainTimeout = 2 * time.Second

func (h *Hub) Handle(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer, trips get.Usecase) error {
	id, err := conversion.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return err
	}
	ctx := stream.Context()
	// Регистрируем подписку до чтения статуса, чтобы не пропустить параллельный finish.
	sub := h.subscribe(ctx, id)
	if sub == nil {
		return status.Error(codes.Unavailable, "сервис останавливается")
	}
	defer h.unsubscribe(id, sub)
	value, err := trips.Execute(sub.ctx, id)
	if sub.ctx.Err() != nil {
		return sub.end(ctx)
	}
	if err != nil {
		return err
	}
	if value.Status == domaintrip.StatusCompleted {
		return domaintrip.ErrTripCompleted
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}
	return sub.serve(stream)
}

func (s *subscription) serve(stream tripv1.TripService_WatchTripPositionsServer) error {
	// У потока один отправитель. Завершение RPC разблокирует Send при
	// исчерпанном окне gRPC, поэтому обработчик может вернуть статус сразу.
	sent := make(chan error, 1)
	go func() { sent <- s.send(stream) }()
	var sendErr error
	select {
	case sendErr = <-sent:
	case <-s.ctx.Done():
	case <-s.finished:
		sendErr = s.drain(sent)
	}
	if s.ctx.Err() != nil {
		return s.end(stream.Context())
	}
	return sendErr
}

func (s *subscription) drain(sent <-chan error) error {
	timer := time.NewTimer(finishDrainTimeout)
	defer timer.Stop()
	select {
	case err := <-sent:
		return err
	case <-s.ctx.Done():
		return nil
	case <-timer.C:
		return status.Error(codes.ResourceExhausted, "подписчик не принял буфер до завершения поездки")
	}
}

func (s *subscription) end(streamCtx context.Context) error {
	if errors.Is(context.Cause(s.ctx), errSlowSubscriber) {
		return status.Error(codes.ResourceExhausted, errSlowSubscriber.Error())
	}
	return streamCtx.Err()
}

func (s *subscription) send(stream tripv1.TripService_WatchTripPositionsServer) error {
	for {
		select {
		case <-s.ctx.Done():
			return nil
		case position, ok := <-s.positions:
			if !ok || s.ctx.Err() != nil {
				return nil
			}
			if err := stream.Send(conversion.Position(position)); err != nil {
				return err
			}
		}
	}
}
