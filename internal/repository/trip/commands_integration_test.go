//go:build integration

package trip

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

type commandMetrics struct{}

func (commandMetrics) TripCreated(context.Context)   {}
func (commandMetrics) TripActivated(context.Context) {}

func TestCommandIdempotencyAndRollback(t *testing.T) {
	pool := openTestPool(t)
	repo := NewRepository(pool, 5*time.Second)
	tx := transaction.NewTxManager(pool, 5*time.Second)
	history := NewHistoryRepository(pool, 5*time.Second)
	uc := create.NewCommandUsecase(create.New(repo, tx, history, nil, 0, commandMetrics{}, nil), repo)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	driverID, commandID := uuid.New(), uuid.New()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DELETE FROM trips WHERE driver_id = $1", driverID); err != nil {
			t.Error(err)
		}
	})
	input := create.Input{UserId: uuid.New(), DriverId: driverID, Price: -1}
	if _, err := uc.Execute(ctx, commandID, input); err == nil {
		t.Fatal("принята команда с отрицательной ценой")
	}
	input.Price = 100
	type outcome struct {
		out create.Output
		err error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() {
			out, err := uc.Execute(ctx, commandID, input)
			results <- outcome{out, err}
		}()
	}
	var fresh []domaintrip.Trip
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.out.Fresh {
			fresh = append(fresh, got.out.Trip)
		}
	}
	if len(fresh) != 1 {
		t.Fatalf("создано %d поездок", len(fresh))
	}
	var stored uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID).Scan(&stored); err != nil || stored != fresh[0].Id {
		t.Fatalf("сохранённая связь command_id: trip_id = %s, ошибка = %v", stored, err)
	}
	busyCommandID := uuid.New()
	if _, err := uc.Execute(ctx, busyCommandID, input); !errors.Is(err, domaintrip.ErrDriverBusy) {
		t.Fatalf("ожидалась занятость водителя, получено %v", err)
	}
	var claimed bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", busyCommandID).Scan(&claimed); err != nil || claimed {
		t.Fatalf("запись после rollback: %t, ошибка = %v", claimed, err)
	}
}
