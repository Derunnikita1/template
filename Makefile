GOEXE := $(shell go env GOEXE)

.PHONY: generate migrate migrate-down run test test-integration lint build

ifneq (,$(wildcard .env))
include .env
export
endif

generate:
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-include-operation-ids createTrip,getTrip,finishTrip,createTripPosition,listTripPositions,health,ready \
		-o internal/generated/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml
	go build -o .cache/protoc-gen-go$(GOEXE) google.golang.org/protobuf/cmd/protoc-gen-go
	go build -o .cache/protoc-gen-go-grpc$(GOEXE) google.golang.org/grpc/cmd/protoc-gen-go-grpc
	protoc -I contracts/proto \
		--plugin=protoc-gen-go=.cache/protoc-gen-go$(GOEXE) \
		--plugin=protoc-gen-go-grpc=.cache/protoc-gen-go-grpc$(GOEXE) \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go_opt=Mpush/v1/push.proto=github.com/Derunnikita1/template/internal/generated/push/v1 \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		--go-grpc_opt=Mpush/v1/push.proto=github.com/Derunnikita1/template/internal/generated/push/v1 \
		trip/v1/trip_service.proto push/v1/push.proto
	go generate ./internal/usecase/... ./internal/http/... ./internal/worker/... ./internal/grpc/... ./internal/consumer/...

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

migrate-down:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" down

run:
	go run ./cmd/trip-service

test:
	go test -race -count=2 -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

test-integration:
	go test -race -count=2 -tags=integration ./internal/repository/... ./internal/consumer/... ./internal/worker/outbox/...

lint:
	golangci-lint run ./...

build:
	go build -o bin/trip-service ./cmd/trip-service
