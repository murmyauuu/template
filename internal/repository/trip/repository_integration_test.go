//go:build integration

package trip

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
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

func newActiveTrip(t *testing.T, pool *pgxpool.Pool, repo *Repository) domaintrip.Trip {
	t.Helper()
	value, err := domaintrip.NewTrip(
		uuid.New(), uuid.New(), uuid.New(),
		domaintrip.Coordinates{Latitude: 1, Longitude: 2},
		domaintrip.Coordinates{Latitude: 3, Longitude: 4},
		100, time.Now(),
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
