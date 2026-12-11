package create_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/murmyauuu/template/internal/usecase/trip/create"
)

type commandClaimFunc func(context.Context, uuid.UUID, uuid.UUID) (bool, error)

func (f commandClaimFunc) ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	return f(ctx, commandID, tripID)
}

func TestDuplicateCommandSkipsTripCreation(t *testing.T) {
	ctrl := gomock.NewController(t)
	tx := NewMocktxManager(ctrl)
	commandID := uuid.New()
	var inTransaction bool
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		inTransaction = true
		defer func() { inTransaction = false }()
		return fn(ctx)
	})
	commands := commandClaimFunc(func(_ context.Context, got, tripID uuid.UUID) (bool, error) {
		if !inTransaction || got != commandID || tripID == uuid.Nil {
			t.Fatal("ожидалась попытка записать command_id внутри транзакции")
		}
		return false, nil
	})
	uc := create.New(nil, tx, nil, nil, time.Hour, nil, nil)
	out, err := create.NewCommandUsecase(uc, commands).Execute(context.Background(), commandID, create.Input{})
	if err != nil || out.Fresh {
		t.Fatalf("повтор команды: результат = %+v, ошибка = %v", out, err)
	}
}
