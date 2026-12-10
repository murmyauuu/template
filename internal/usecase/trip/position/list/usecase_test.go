package list_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	gomock "go.uber.org/mock/gomock"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

func TestListPositionsSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	uc := list.New(repo)
	tripID := uuid.New()
	positions := []domaintrip.Position{
		{Id: 1, TripId: tripID, Coordinates: domaintrip.Coordinates{Latitude: 1, Longitude: 2}},
		{Id: 2, TripId: tripID, Coordinates: domaintrip.Coordinates{Latitude: 3, Longitude: 4}},
	}

	repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, domaintrip.PositionFilter{}).Return(positions, nil)
	got, err := uc.Execute(context.Background(), list.Input{TripId: tripID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got.Positions) != 2 || got.Positions[0].Id != 1 || got.Positions[1].Id != 2 {
		t.Fatalf("output = %+v", got)
	}
}

func TestListPositionsEmptyRoute(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	uc := list.New(repo)
	tripID := uuid.New()

	repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, domaintrip.PositionFilter{}).Return([]domaintrip.Position{}, nil)
	got, err := uc.Execute(context.Background(), list.Input{TripId: tripID})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got.Positions) != 0 {
		t.Fatalf("positions = %+v, want empty", got.Positions)
	}
}

func TestListPositionsNotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	repo := NewMocktripRepository(ctrl)
	uc := list.New(repo)
	tripID := uuid.New()

	repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, domaintrip.PositionFilter{}).Return(nil, domaintrip.ErrTripNotFound)
	_, err := uc.Execute(context.Background(), list.Input{TripId: tripID})
	if !errors.Is(err, domaintrip.ErrTripNotFound) {
		t.Fatalf("err = %v, want ErrTripNotFound", err)
	}
}
