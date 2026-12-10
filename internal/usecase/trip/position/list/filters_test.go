package list_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

func TestListPositionsFilterUsesUTCCopies(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tripID := uuid.New()
	zone := time.FixedZone("UTC+3", 3*60*60)
	from := time.Date(2026, time.December, 1, 12, 0, 0, 123, zone)
	to := from.Add(time.Hour)
	originalFrom, originalTo := from, to
	ctx := context.Background()
	repo.EXPECT().ListPositionsFiltered(ctx, tripID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, filter domaintrip.PositionFilter) ([]domaintrip.Position, error) {
			if filter.From == &from || filter.To == &to {
				t.Fatal("границы фильтра должны быть независимыми копиями")
			}
			if filter.From == nil || filter.To == nil || !filter.From.Equal(from) || !filter.To.Equal(to) {
				t.Fatalf("моменты времени изменились: %+v", filter)
			}
			if filter.From.Location() != time.UTC || filter.To.Location() != time.UTC || filter.Limit != 3 {
				t.Fatalf("фильтр не нормализован: %+v", filter)
			}
			return []domaintrip.Position{{Id: 1, TripId: tripID}}, nil
		},
	)
	out, err := list.New(repo).Execute(ctx, list.Input{
		TripId: tripID,
		Filter: domaintrip.PositionFilter{From: &from, To: &to, Limit: 3},
	})
	if err != nil || len(out.Positions) != 1 || out.Positions[0].Id != 1 {
		t.Fatalf("результат = %+v, ошибка = %v", out, err)
	}
	if from != originalFrom || to != originalTo {
		t.Fatal("входные границы изменились")
	}
}

func TestListPositionsRejectsReversedRange(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	from := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(-time.Nanosecond)
	_, err := list.New(repo).Execute(context.Background(), list.Input{
		TripId: uuid.New(), Filter: domaintrip.PositionFilter{From: &from, To: &to},
	})
	var validation domaintrip.ValidationError
	if !errors.As(err, &validation) || validation.Field != "from" {
		t.Fatalf("ошибка = %v, нужна ошибка валидации поля from", err)
	}
}

func TestListPositionsRejectsNegativeLimit(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	_, err := list.New(repo).Execute(context.Background(), list.Input{
		TripId: uuid.New(), Filter: domaintrip.PositionFilter{Limit: -1},
	})
	var validation domaintrip.ValidationError
	if !errors.As(err, &validation) || validation.Field != "limit" {
		t.Fatalf("ошибка = %v, нужна ошибка валидации поля limit", err)
	}
}

func TestListPositionsCapsPositiveLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		want  int
	}{
		{name: "без ограничения", limit: 0, want: 0},
		{name: "одна точка", limit: 1, want: 1},
		{name: "верхняя граница", limit: 10000, want: 10000},
		{name: "превышение", limit: 10001, want: 10000},
		{name: "максимальный int", limit: int(^uint(0) >> 1), want: 10000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tripID := uuid.New()
			repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, domaintrip.PositionFilter{Limit: tc.want}).Return(nil, nil)
			input := list.Input{TripId: tripID, Filter: domaintrip.PositionFilter{Limit: tc.limit}}
			if _, err := list.New(repo).Execute(context.Background(), input); err != nil {
				t.Fatalf("ошибка = %v", err)
			}
			if input.Filter.Limit != tc.limit {
				t.Fatal("входное ограничение изменилось")
			}
		})
	}
}

func TestListPositionsAcceptsOptionalAndEqualBounds(t *testing.T) {
	bound := time.Date(2026, time.December, 1, 12, 0, 0, 123, time.UTC)
	for _, tc := range []struct {
		name   string
		filter domaintrip.PositionFilter
	}{
		{name: "только from", filter: domaintrip.PositionFilter{From: &bound}},
		{name: "только to", filter: domaintrip.PositionFilter{To: &bound}},
		{name: "равные границы", filter: domaintrip.PositionFilter{From: &bound, To: &bound}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMocktripRepository(ctrl)
			tripID := uuid.New()
			repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, tc.filter).Return([]domaintrip.Position{}, nil)
			if _, err := list.New(repo).Execute(context.Background(), list.Input{TripId: tripID, Filter: tc.filter}); err != nil {
				t.Fatalf("ошибка = %v", err)
			}
		})
	}
}

func TestListPositionsPreservesRepositoryError(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tripID := uuid.New()
	want := errors.New("ошибка чтения координат")
	repo.EXPECT().ListPositionsFiltered(gomock.Any(), tripID, domaintrip.PositionFilter{}).Return(nil, want)
	got, err := list.New(repo).Execute(context.Background(), list.Input{TripId: tripID})
	if !errors.Is(err, want) || len(got.Positions) != 0 {
		t.Fatalf("результат = %+v, ошибка = %v", got, err)
	}
}
