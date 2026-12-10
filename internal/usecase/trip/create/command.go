package create

import (
	"context"

	"github.com/google/uuid"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

type commandRepository interface {
	ClaimCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
}

type CommandUsecase struct {
	create   *Usecase
	commands commandRepository
}

func NewCommandUsecase(create *Usecase, commands commandRepository) *CommandUsecase {
	return &CommandUsecase{create: create, commands: commands}
}

func (u *CommandUsecase) Execute(ctx context.Context, commandID uuid.UUID, in Input) (Output, error) {
	if commandID == uuid.Nil {
		return Output{}, domaintrip.ValidationError{Field: "command_id", Reason: "ожидался ненулевой UUID"}
	}
	return u.create.execute(ctx, in, nil, func(ctx context.Context, tripID uuid.UUID) (bool, error) {
		return u.commands.ClaimCommand(ctx, commandID, tripID)
	})
}
