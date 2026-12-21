package addposition

import (
	"context"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	saveuc "github.com/Derunnikita1/template/internal/usecase/position/save"
)

//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test

type useCase interface {
	Execute(ctx context.Context, input saveuc.Input) (domaintrip.Position, error)
}
