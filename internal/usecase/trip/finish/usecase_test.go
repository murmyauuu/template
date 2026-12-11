package finish_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	gomock "go.uber.org/mock/gomock"

	tripdomain "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/finish"
)

type publisherFunc func(context.Context, tripdomain.Trip) error

func (f publisherFunc) PublishTripCompleted(ctx context.Context, value tripdomain.Trip) error {
	return f(ctx, value)
}

type positionFeedFunc func(uuid.UUID)

func (positionFeedFunc) AcquireUpdate(context.Context, uuid.UUID) (func(), error) {
	return func() {}, nil
}

func (f positionFeedFunc) Finish(id uuid.UUID) { f(id) }

func TestFinishPublishesAfterCommitAndReturnsSuccessOnPublishError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	history := NewMockhistoryRepository(ctrl)
	metrics := NewMocktripMetrics(ctrl)
	metrics.EXPECT().TripCompleted(gomock.Any())
	metrics.EXPECT().TripDeactivated(gomock.Any())

	id := uuid.New()
	requestCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var committed, notified, published bool
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	publisher := publisherFunc(func(ctx context.Context, value tripdomain.Trip) error {
		published = true
		if ctx.Err() != nil {
			t.Fatalf("отмена клиента после коммита прервала публикацию: %v", ctx.Err())
		}
		if !committed || value.Id != id || value.Status != tripdomain.StatusCompleted || value.FinishedAt == nil {
			t.Fatalf("публикация до коммита или некорректная поездка: %v", value)
		}
		if !notified {
			t.Fatal("подписки открыты на момент публикации события")
		}
		return errors.New("broker unavailable")
	})
	uc := finish.New(repo, tx, history, metrics, logger, publisher, positionFeedFunc(func(tripID uuid.UUID) {
		if !committed || tripID != id {
			t.Fatalf("закрытие подписок до коммита или для другой поездки: %s", tripID)
		}
		notified = true
	}))

	active := tripdomain.Trip{Id: id, Status: tripdomain.StatusActive, StartedAt: time.Now()}
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		err := fn(ctx)
		committed = err == nil
		cancel()
		return err
	})
	repo.EXPECT().Get(gomock.Any(), id).Return(active, nil)
	repo.EXPECT().SaveFinish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, value tripdomain.Trip) (tripdomain.Trip, error) {
		if value.Status != tripdomain.StatusCompleted || value.FinishedAt == nil {
			t.Fatalf("domain transition was not applied: %+v", value)
		}
		return value, nil
	})
	history.EXPECT().Append(gomock.Any(), id, gomock.Any(), tripdomain.StatusCompleted, gomock.Any()).Return(nil)

	got, err := uc.Execute(requestCtx, id)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Status != tripdomain.StatusCompleted {
		t.Fatalf("status = %v", got.Status)
	}
	if !published || !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("публикация = %t, логи = %s", published, logs.String())
	}
}

func TestFinishAlreadyCompleted(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	history := NewMockhistoryRepository(ctrl)
	metrics := NewMocktripMetrics(ctrl)

	uc := finish.New(repo, tx, history, metrics, nil, nil, nil)

	id := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	repo.EXPECT().Get(gomock.Any(), id).Return(tripdomain.Trip{Id: id, Status: tripdomain.StatusCompleted}, nil)

	_, err := uc.Execute(context.Background(), id)
	if !errors.Is(err, tripdomain.ErrTripCompleted) {
		t.Fatalf("expected ErrTripCompleted, got %v", err)
	}
}

func TestFinishNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	history := NewMockhistoryRepository(ctrl)

	uc := finish.New(repo, tx, history, nil, nil, nil, nil)

	id := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	repo.EXPECT().Get(gomock.Any(), id).Return(tripdomain.Trip{}, tripdomain.ErrTripNotFound)

	_, err := uc.Execute(context.Background(), id)
	if !errors.Is(err, tripdomain.ErrTripNotFound) {
		t.Fatalf("expected ErrTripNotFound, got %v", err)
	}
}

func TestFinishNoEventWhenTransactionFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	history := NewMockhistoryRepository(ctrl)
	metrics := NewMocktripMetrics(ctrl) // без EXPECT: вызов метрики провалит тест
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))

	uc := finish.New(repo, tx, history, metrics, logger, publisherFunc(func(context.Context, tripdomain.Trip) error {
		t.Fatal("публикация после ошибки транзакции")
		return nil
	}), positionFeedFunc(func(uuid.UUID) {
		t.Fatal("закрытие подписок после ошибки транзакции")
	}))

	id := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		if err := fn(ctx); err != nil {
			return err
		}
		return errors.New("commit failed")
	})
	repo.EXPECT().Get(gomock.Any(), id).Return(tripdomain.Trip{Id: id, Status: tripdomain.StatusActive, StartedAt: time.Now()}, nil)
	repo.EXPECT().SaveFinish(gomock.Any(), gomock.Any()).Return(tripdomain.Trip{Id: id, Status: tripdomain.StatusCompleted}, nil)
	history.EXPECT().Append(gomock.Any(), id, gomock.Any(), tripdomain.StatusCompleted, gomock.Any()).Return(nil)

	if _, err := uc.Execute(context.Background(), id); err == nil {
		t.Fatal("expected error")
	}
	if logs.Len() != 0 {
		t.Fatalf("business log written after failed transaction: %s", logs.String())
	}
}
