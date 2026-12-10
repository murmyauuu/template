//go:build integration

package trip

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

func TestListPositionsQueryFromIsInclusive(t *testing.T) {
	tripID := uuid.New()
	from := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	query, args, err := listPositionsQuery(tripID, domaintrip.PositionFilter{From: &from})
	if err != nil {
		t.Fatalf("сборка SQL: %v", err)
	}
	want := "SELECT id, trip_id, latitude, longitude, recorded_at FROM trip_positions WHERE trip_id = $1 AND recorded_at >= $2 ORDER BY recorded_at ASC, id ASC"
	if query != want || !reflect.DeepEqual(args, []any{tripID.String(), from}) {
		t.Fatalf("SQL = %s, параметры = %#v", query, args)
	}
}

func TestListPositionsQueryToIsInclusive(t *testing.T) {
	tripID := uuid.New()
	to := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	query, args, err := listPositionsQuery(tripID, domaintrip.PositionFilter{To: &to})
	if err != nil {
		t.Fatalf("сборка SQL: %v", err)
	}
	want := "SELECT id, trip_id, latitude, longitude, recorded_at FROM trip_positions WHERE trip_id = $1 AND recorded_at <= $2 ORDER BY recorded_at ASC, id ASC"
	if query != want || !reflect.DeepEqual(args, []any{tripID.String(), to}) {
		t.Fatalf("SQL = %s, параметры = %#v", query, args)
	}
}

func TestListPositionsQueryLimitIsParameter(t *testing.T) {
	tripID := uuid.New()
	from := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	query, args, err := listPositionsQuery(tripID, domaintrip.PositionFilter{From: &from, To: &to, Limit: 7})
	if err != nil {
		t.Fatalf("сборка SQL: %v", err)
	}
	want := "SELECT id, trip_id, latitude, longitude, recorded_at FROM trip_positions WHERE trip_id = $1 AND recorded_at >= $2 AND recorded_at <= $3 ORDER BY recorded_at ASC, id ASC LIMIT $4"
	if query != want || !reflect.DeepEqual(args, []any{tripID.String(), from, to, 7}) {
		t.Fatalf("SQL = %s, параметры = %#v", query, args)
	}
}

func TestListPositionsQueryZeroFilterIsUnlimited(t *testing.T) {
	tripID := uuid.New()
	query, args, err := listPositionsQuery(tripID, domaintrip.PositionFilter{})
	if err != nil {
		t.Fatalf("сборка SQL: %v", err)
	}
	want := "SELECT id, trip_id, latitude, longitude, recorded_at FROM trip_positions WHERE trip_id = $1 ORDER BY recorded_at ASC, id ASC"
	if query != want || !reflect.DeepEqual(args, []any{tripID.String()}) {
		t.Fatalf("SQL = %s, параметры = %#v", query, args)
	}
}

func TestRepositoryListPositionsFilters(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	other := newActiveTrip(t, pool, repo)
	ctx := context.Background()
	from := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	tie := from.Add(time.Minute)
	to := from.Add(2 * time.Minute)
	after := savePosition(t, pool, repo, trip.Id, to.Add(time.Minute))
	firstTie := savePosition(t, pool, repo, trip.Id, tie)
	before := savePosition(t, pool, repo, trip.Id, from.Add(-time.Minute))
	upper := savePosition(t, pool, repo, trip.Id, to)
	secondTie := savePosition(t, pool, repo, trip.Id, tie)
	lower := savePosition(t, pool, repo, trip.Id, from)
	savePosition(t, pool, repo, other.Id, tie)
	emptyFrom := to.Add(time.Hour)
	afterLower := from.Add(time.Nanosecond)
	for _, tc := range []struct {
		name   string
		filter domaintrip.PositionFilter
		ids    []int64
	}{
		{name: "полный список", ids: []int64{before.Id, lower.Id, firstTie.Id, secondTie.Id, upper.Id, after.Id}},
		{name: "от включительно", filter: domaintrip.PositionFilter{From: &from}, ids: []int64{lower.Id, firstTie.Id, secondTie.Id, upper.Id, after.Id}},
		{name: "от на наносекунду позже точки", filter: domaintrip.PositionFilter{From: &afterLower}, ids: []int64{firstTie.Id, secondTie.Id, upper.Id, after.Id}},
		{name: "до включительно", filter: domaintrip.PositionFilter{To: &to}, ids: []int64{before.Id, lower.Id, firstTie.Id, secondTie.Id, upper.Id}},
		{name: "обе границы", filter: domaintrip.PositionFilter{From: &from, To: &to}, ids: []int64{lower.Id, firstTie.Id, secondTie.Id, upper.Id}},
		{name: "равные границы", filter: domaintrip.PositionFilter{From: &tie, To: &tie}, ids: []int64{firstTie.Id, secondTie.Id}},
		{name: "ограничение", filter: domaintrip.PositionFilter{Limit: 2}, ids: []int64{before.Id, lower.Id}},
		{name: "ограничение после фильтра", filter: domaintrip.PositionFilter{From: &from, To: &to, Limit: 2}, ids: []int64{lower.Id, firstTie.Id}},
		{name: "пустая выборка", filter: domaintrip.PositionFilter{From: &emptyFrom}, ids: []int64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := repo.ListPositionsFiltered(ctx, trip.Id, tc.filter)
			if err != nil {
				t.Fatalf("список координат: %v", err)
			}
			ids := make([]int64, 0, len(got))
			for _, position := range got {
				ids = append(ids, position.Id)
				if position.TripId != trip.Id || position.RecordedAt.Location() != time.UTC {
					t.Fatalf("координата другой поездки или не в UTC: %+v", position)
				}
			}
			if got == nil || !reflect.DeepEqual(ids, tc.ids) {
				t.Fatalf("ID = %v, ожидались %v; список = %+v", ids, tc.ids, got)
			}
		})
	}
}

func TestRepositoryListPositionsFiltersDistinguishMissingTrip(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	from := time.Now().UTC()
	filter := domaintrip.PositionFilter{From: &from, To: &from, Limit: 1}
	got, err := repo.ListPositionsFiltered(context.Background(), trip.Id, filter)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("пустой маршрут = %+v, ошибка = %v", got, err)
	}
	_, err = repo.ListPositionsFiltered(context.Background(), uuid.New(), filter)
	if !errors.Is(err, domaintrip.ErrTripNotFound) {
		t.Fatalf("ошибка = %v, ожидалась ErrTripNotFound", err)
	}
}
