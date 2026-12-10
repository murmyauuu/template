package create_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	gomock "go.uber.org/mock/gomock"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/position/create"
)

type positionFeedFunc func(domaintrip.Position)

func (positionFeedFunc) AcquireUpdate(context.Context, uuid.UUID) (func(), error) {
	return func() {}, nil
}

func (f positionFeedFunc) Publish(position domaintrip.Position) { f(position) }

func TestCreatePositionSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	metrics := NewMockpositionMetrics(ctrl)
	metrics.EXPECT().PositionSaved(gomock.Any())

	tripID := uuid.New()
	recordedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	in := create.Input{
		TripId:      tripID,
		Coordinates: domaintrip.Coordinates{Latitude: 59.93, Longitude: 30.33},
		RecordedAt:  recordedAt,
	}
	saved := domaintrip.Position{Id: 42, TripId: tripID, Coordinates: in.Coordinates, RecordedAt: recordedAt}
	var committed, notified bool
	uc := create.New(repo, tx, metrics, positionFeedFunc(func(position domaintrip.Position) {
		if !committed || position != saved {
			t.Fatalf("уведомление до коммита или с другой координатой: %+v", position)
		}
		notified = true
	}))

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		err := fn(ctx)
		committed = err == nil
		return err
	})
	repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, value domaintrip.Position) (domaintrip.Position, error) {
		if value.TripId != tripID || value.RecordedAt != recordedAt {
			t.Fatalf("unexpected position: %+v", value)
		}
		saved.TripId = value.TripId
		return saved, nil
	})

	got, err := uc.Execute(context.Background(), in)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Position.Id != saved.Id || got.Position.TripId != tripID {
		t.Fatalf("output = %+v", got)
	}
	if !notified {
		t.Fatal("координата не передана подписчикам")
	}
}

func TestCreatePositionValidationError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	metrics := NewMockpositionMetrics(ctrl) // без EXPECT: вызов метрики провалит тест
	uc := create.New(repo, tx, metrics, nil)

	_, err := uc.Execute(context.Background(), create.Input{
		TripId:      uuid.New(),
		Coordinates: domaintrip.Coordinates{Latitude: 91, Longitude: 30},
		RecordedAt:  time.Now().UTC().Add(-time.Minute),
	})
	var ve domaintrip.ValidationError
	if !errors.As(err, &ve) || ve.Field != "coordinates.latitude" {
		t.Fatalf("err = %v, want coordinates.latitude", err)
	}
}

func TestCreatePositionRepositoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	metrics := NewMockpositionMetrics(ctrl) // без EXPECT
	uc := create.New(repo, tx, metrics, nil)

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).Return(domaintrip.Position{}, errors.New("db down"))

	_, err := uc.Execute(context.Background(), create.Input{
		TripId:      uuid.New(),
		Coordinates: domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		RecordedAt:  time.Now().UTC().Add(-time.Minute),
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCreatePositionNoMetricWhenTransactionFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	metrics := NewMockpositionMetrics(ctrl) // без EXPECT
	uc := create.New(repo, tx, metrics, positionFeedFunc(func(domaintrip.Position) {
		t.Fatal("уведомление после ошибки транзакции")
	}))

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).Return(errors.New("commit failed"))

	_, err := uc.Execute(context.Background(), create.Input{
		TripId:      uuid.New(),
		Coordinates: domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		RecordedAt:  time.Now().UTC().Add(-time.Minute),
	})
	if err == nil {
		t.Fatal("expected error")
	}
}
