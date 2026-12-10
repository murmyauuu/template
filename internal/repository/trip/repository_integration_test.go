//go:build integration

package trip

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
)

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(func() { pool.Close() })
	return pool
}

func TestRepositoryCreateAndGet(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)

	tr := domaintrip.Trip{
		Id:         uuid.New(),
		UserId:     uuid.New(),
		DriverId:   uuid.New(),
		StartPoint: domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		EndPoint:   domaintrip.Coordinates{Latitude: 3, Longitude: 4},
		Price:      100,
		Status:     domaintrip.StatusActive,
		StartedAt:  time.Now().UTC().Truncate(time.Microsecond),
	}
	created, err := repo.Create(context.Background(), tr)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.Id != tr.Id {
		t.Fatal("id mismatch")
	}

	got, err := repo.Get(context.Background(), tr.Id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != domaintrip.StatusActive {
		t.Fatalf("status = %v", got.Status)
	}

	// cleanup
	ctx := context.Background()
	_, _ = pool.Exec(ctx, "DELETE FROM trips WHERE id = $1", tr.Id)
}

func TestRepositoryFinish(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)

	tr := domaintrip.Trip{
		Id:         uuid.New(),
		UserId:     uuid.New(),
		DriverId:   uuid.New(),
		StartPoint: domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		EndPoint:   domaintrip.Coordinates{Latitude: 3, Longitude: 4},
		Price:      100,
		Status:     domaintrip.StatusActive,
		StartedAt:  time.Now().UTC().Truncate(time.Microsecond),
	}
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, "DELETE FROM trips WHERE id = $1", tr.Id)
	})
	if _, err := repo.Create(ctx, tr); err != nil {
		t.Fatalf("create: %v", err)
	}

	first, err := repo.Get(ctx, tr.Id)
	if err != nil {
		t.Fatalf("get first: %v", err)
	}
	// Вторая копия той же активной поездки имитирует параллельный finish.
	stale, err := repo.Get(ctx, tr.Id)
	if err != nil {
		t.Fatalf("get second: %v", err)
	}
	finishedAt := time.Now().UTC().Truncate(time.Microsecond)
	if err := first.Finish(finishedAt); err != nil {
		t.Fatalf("domain finish: %v", err)
	}
	if err := stale.Finish(finishedAt); err != nil {
		t.Fatalf("domain finish on stale copy: %v", err)
	}

	finished, err := repo.SaveFinish(ctx, first)
	if err != nil {
		t.Fatalf("save finish: %v", err)
	}
	if finished.Status != domaintrip.StatusCompleted {
		t.Fatalf("status = %v", finished.Status)
	}
	if _, err := repo.SaveFinish(ctx, stale); !errors.Is(err, domaintrip.ErrTripCompleted) {
		t.Fatalf("expected ErrTripCompleted on concurrent finish, got %v", err)
	}
}

func TestRepositoryTransactionRollback(t *testing.T) {
	pool := openTestPool(t)
	tx := transaction.NewTxManager(pool, 5*time.Second)
	ctx := context.Background()

	tripID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, "DELETE FROM trip_status_history WHERE trip_id = $1", tripID)
		_, _ = pool.Exec(ctx, "DELETE FROM trips WHERE id = $1", tripID)
	})

	err := tx.Do(ctx, func(ctx context.Context) error {
		exec := transaction.ExecutorFromContext(ctx, pool)
		if _, err := exec.Exec(ctx,
			"INSERT INTO trips (id, user_id, driver_id, start_latitude, start_longitude, end_latitude, end_longitude, price, status, started_at) VALUES ($1,$2,$3,1,2,3,4,10,'active',now())",
			tripID, userID, driverID); err != nil {
			return err
		}
		if _, err := exec.Exec(ctx,
			"INSERT INTO trip_status_history (trip_id, from_status, to_status, changed_at) VALUES ($1, NULL, 'active', now())",
			tripID); err != nil {
			return err
		}
		var insideTrips, insideHistory int
		if err := exec.QueryRow(ctx, "SELECT count(*) FROM trips WHERE id = $1", tripID).Scan(&insideTrips); err != nil {
			return err
		}
		if err := exec.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id = $1", tripID).Scan(&insideHistory); err != nil {
			return err
		}
		if insideTrips != 1 || insideHistory != 1 {
			return fmt.Errorf("expected rows inside transaction, got trips=%d history=%d", insideTrips, insideHistory)
		}
		return errors.New("force rollback")
	})
	if err == nil {
		t.Fatal("expected error")
	}

	var tripsCount, historyCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE id = $1", tripID).Scan(&tripsCount); err != nil {
		t.Fatalf("check rolled back trip: %v", err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id = $1", tripID).Scan(&historyCount); err != nil {
		t.Fatalf("check rolled back history: %v", err)
	}
	if tripsCount != 0 || historyCount != 0 {
		t.Fatalf("rows survived rollback: trips=%d history=%d", tripsCount, historyCount)
	}
}

func TestRepositoryGetNotFound(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)

	_, err := repo.Get(context.Background(), uuid.New())
	if err != domaintrip.ErrTripNotFound {
		t.Fatalf("expected ErrTripNotFound, got %v", err)
	}
}

func TestRepositoryTripLastPositionAt(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	created := newActiveTrip(t, pool, repo)
	if created.LastPositionAt != nil {
		t.Fatalf("created LastPositionAt = %v, want nil", created.LastPositionAt)
	}

	recordedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	savePosition(t, pool, repo, created.Id, recordedAt)
	savePosition(t, pool, repo, created.Id, recordedAt.Add(-time.Minute))

	ctx := context.Background()
	got, err := repo.Get(ctx, created.Id)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastPositionAt == nil || *got.LastPositionAt != recordedAt {
		t.Fatalf("fetched LastPositionAt = %v, want %v", got.LastPositionAt, recordedAt)
	}

	// Завершение получает актуальное время из БД даже для ранее загруженной поездки.
	if err := created.Finish(time.Now()); err != nil {
		t.Fatal(err)
	}
	finished, err := repo.SaveFinish(ctx, created)
	if err != nil {
		t.Fatal(err)
	}
	if finished.LastPositionAt == nil || *finished.LastPositionAt != recordedAt {
		t.Fatalf("finished LastPositionAt = %v, want %v", finished.LastPositionAt, recordedAt)
	}
}

func newActiveTrip(t *testing.T, pool *pgxpool.Pool, repo *Repository) domaintrip.Trip {
	return newTripStartedAt(t, pool, repo, time.Now())
}

func newTripStartedAt(t *testing.T, pool *pgxpool.Pool, repo *Repository, startedAt time.Time) domaintrip.Trip {
	t.Helper()
	value, err := domaintrip.NewTrip(
		uuid.New(), uuid.New(), uuid.New(),
		domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		domaintrip.Coordinates{Latitude: 3, Longitude: 4},
		100, startedAt,
	)
	if err != nil {
		t.Fatalf("build trip: %v", err)
	}
	created, err := repo.Create(context.Background(), value)
	if err != nil {
		t.Fatalf("create trip: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DELETE FROM trips WHERE id = $1", created.Id)
	})
	return created
}

func savePosition(t *testing.T, pool *pgxpool.Pool, repo *Repository, tripID uuid.UUID, recordedAt time.Time) domaintrip.Position {
	t.Helper()
	value, err := domaintrip.NewPosition(
		tripID, domaintrip.Coordinates{Latitude: 59.93, Longitude: 30.33}, recordedAt, time.Now(),
	)
	if err != nil {
		t.Fatalf("build position: %v", err)
	}
	tx := transaction.NewTxManager(pool, 5*time.Second)
	var saved domaintrip.Position
	err = tx.Do(context.Background(), func(ctx context.Context) error {
		var err error
		saved, err = repo.SavePosition(ctx, value)
		return err
	})
	if err != nil {
		t.Fatalf("save position: %v", err)
	}
	return saved
}

func lastPositionAt(t *testing.T, pool *pgxpool.Pool, tripID uuid.UUID) sql.NullTime {
	t.Helper()
	var value sql.NullTime
	if err := pool.QueryRow(context.Background(), "SELECT last_position_at FROM trips WHERE id = $1", tripID).Scan(&value); err != nil {
		t.Fatalf("read last_position_at: %v", err)
	}
	return value
}

func TestRepositorySavePosition(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	recordedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)

	saved := savePosition(t, pool, repo, trip.Id, recordedAt)
	if saved.Id == 0 || saved.TripId != trip.Id || !saved.RecordedAt.Equal(recordedAt) {
		t.Fatalf("saved position = %+v", saved)
	}
	last := lastPositionAt(t, pool, trip.Id)
	if !last.Valid || !last.Time.Equal(recordedAt) {
		t.Fatalf("last_position_at = %+v, want %v", last, recordedAt)
	}
	var count int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM trip_positions WHERE trip_id = $1", trip.Id).Scan(&count); err != nil {
		t.Fatalf("count positions: %v", err)
	}
	if count != 1 {
		t.Fatalf("positions = %d, want 1", count)
	}
}

func TestRepositoryLatePositionDoesNotRewind(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	newer := time.Now().UTC().Add(-30 * time.Second).Truncate(time.Microsecond)
	older := newer.Add(-10 * time.Minute)

	savePosition(t, pool, repo, trip.Id, newer)
	savePosition(t, pool, repo, trip.Id, older)

	last := lastPositionAt(t, pool, trip.Id)
	if !last.Valid || !last.Time.Equal(newer) {
		t.Fatalf("last_position_at = %+v, want %v", last, newer)
	}
}

func TestRepositorySavePositionRollback(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	recordedAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	value, err := domaintrip.NewPosition(
		trip.Id, domaintrip.Coordinates{Latitude: 59.93, Longitude: 30.33}, recordedAt, time.Now(),
	)
	if err != nil {
		t.Fatalf("build position: %v", err)
	}
	tx := transaction.NewTxManager(pool, 5*time.Second)
	err = tx.Do(context.Background(), func(ctx context.Context) error {
		if _, err := repo.SavePosition(ctx, value); err != nil {
			return err
		}
		return errors.New("force rollback")
	})
	if err == nil {
		t.Fatal("expected error")
	}

	var count int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM trip_positions WHERE trip_id = $1", trip.Id).Scan(&count); err != nil {
		t.Fatalf("count positions: %v", err)
	}
	if count != 0 {
		t.Fatalf("position survived rollback: %d", count)
	}
	if last := lastPositionAt(t, pool, trip.Id); last.Valid {
		t.Fatalf("last_position_at survived rollback: %v", last.Time)
	}
}

func TestRepositoryStaleTrips(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	now := time.Now().UTC()
	older := newTripStartedAt(t, pool, repo, now.Add(-3*time.Hour))
	newer := newTripStartedAt(t, pool, repo, now.Add(-2*time.Hour))
	fresh := newTripStartedAt(t, pool, repo, now.Add(-30*time.Second))
	completed := newTripStartedAt(t, pool, repo, now.Add(-3*time.Hour))
	finishedAt := now.Add(-time.Hour)
	if _, err := repo.SaveFinish(context.Background(), domaintrip.Trip{
		Id:         completed.Id,
		Status:     domaintrip.StatusCompleted,
		FinishedAt: &finishedAt,
	}); err != nil {
		t.Fatalf("finish trip: %v", err)
	}
	withPosition := newTripStartedAt(t, pool, repo, now.Add(-3*time.Hour))
	savePosition(t, pool, repo, withPosition.Id, now.Add(-10*time.Second))

	got, err := repo.StaleTrips(context.Background(), time.Minute)
	if err != nil {
		t.Fatalf("stale trips: %v", err)
	}
	if len(got) != 2 || got[0].Id != older.Id || got[1].Id != newer.Id {
		t.Fatalf("stale trips = %+v, want [%s %s]", got, older.Id, newer.Id)
	}
	seen := make(map[uuid.UUID]bool, len(got))
	for _, item := range got {
		seen[item.Id] = true
		if item.DriverId == uuid.Nil || item.LastActivity.IsZero() {
			t.Fatalf("incomplete stale trip: %+v", item)
		}
	}
	for _, absent := range []uuid.UUID{fresh.Id, completed.Id, withPosition.Id} {
		if seen[absent] {
			t.Fatalf("trip %s must not be selected", absent)
		}
	}
}

func TestRepositoryStaleTripsUsesIndex(t *testing.T) {
	pool := openTestPool(t)
	ctx := context.Background()
	seedStart := time.Now().UTC()
	const columns = "(id, user_id, driver_id, start_latitude, start_longitude, end_latitude, end_longitude, price, status, started_at)"
	freshRows := "SELECT gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1, 2, 3, 4, 10, 'active', now() FROM generate_series(1, 2000)"
	oldRows := "SELECT gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 1, 2, 3, 4, 10, 'active', now() - interval '1 hour' FROM generate_series(1, 20)"
	for _, rows := range []string{freshRows, oldRows} {
		if _, err := pool.Exec(ctx, "INSERT INTO trips "+columns+" "+rows); err != nil {
			t.Fatalf("seed trips: %v", err)
		}
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, "DELETE FROM trips WHERE created_at >= $1", seedStart)
	})
	if _, err := pool.Exec(ctx, "ANALYZE trips"); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	explain := "EXPLAIN (ANALYZE) SELECT id, driver_id, COALESCE(last_position_at, started_at) FROM trips " +
		"WHERE status = 'active' AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => 60) " +
		"ORDER BY COALESCE(last_position_at, started_at) ASC, id ASC"
	rows, err := pool.Query(ctx, explain)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan explain: %v", err)
		}
		plan.WriteString(line)
		plan.WriteString("\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate explain: %v", err)
	}
	if !strings.Contains(plan.String(), "trips_stale_polling_idx") || strings.Contains(plan.String(), "Seq Scan on trips") {
		t.Fatalf("unexpected plan:\n%s", plan.String())
	}
}

func TestRepositoryListPositions(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	trip := newActiveTrip(t, pool, repo)
	ctx := context.Background()

	empty, err := repo.ListPositions(ctx, trip.Id)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty route = %+v, err = %v", empty, err)
	}

	now := time.Now().UTC()
	savePosition(t, pool, repo, trip.Id, now.Add(-time.Minute).Truncate(time.Microsecond))
	savePosition(t, pool, repo, trip.Id, now.Add(-2*time.Minute).Truncate(time.Microsecond))

	got, err := repo.ListPositions(ctx, trip.Id)
	if err != nil {
		t.Fatalf("list positions: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("positions = %d, want 2", len(got))
	}
	if !got[0].RecordedAt.Before(got[1].RecordedAt) {
		t.Fatalf("order = %v then %v", got[0].RecordedAt, got[1].RecordedAt)
	}

	if _, err := repo.ListPositions(ctx, uuid.New()); err != domaintrip.ErrTripNotFound {
		t.Fatalf("expected ErrTripNotFound, got %v", err)
	}
}
