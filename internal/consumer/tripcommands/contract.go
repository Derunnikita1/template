package tripcommands

import (
	"context"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Derunnikita1/template/internal/usecase/trip/create"
)

//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type creator interface {
	Execute(ctx context.Context, commandID uuid.UUID, input create.Input) (bool, error)
}

type publisher interface {
	Publish(ctx context.Context, record *kgo.Record) error
}

type metrics interface {
	Command(ctx context.Context, result string)
}
