GO ?= go
PROTOC ?= protoc

# Локальное окружение читают только цели, запускающие сервис или миграции.
RUNTIME_GOALS := run migrate migrate-down migrate-status
ifneq ($(filter $(RUNTIME_GOALS),$(MAKECMDGOALS)),)
ifneq ($(filter-out $(RUNTIME_GOALS),$(MAKECMDGOALS)),)
$(error Запускайте сервис и миграции отдельно от остальных целей)
endif
endif
include .env.example
ifneq ($(filter $(RUNTIME_GOALS),$(MAKECMDGOALS)),)
-include .env
endif
export

.PHONY: generate build run test test-integration lint migrate migrate-down migrate-status

generate:
	$(GO) tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	$(GO) generate ./...
	mkdir -p internal/generated
	$(PROTOC) -I contracts/proto \
		--plugin=protoc-gen-go="$(shell $(GO) tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$(shell $(GO) tool -n protoc-gen-go-grpc)" \
		--go_out=internal/generated --go_opt=paths=source_relative \
		"--go_opt=Mpush/v1/push.proto=github.com/murmyauuu/template/internal/generated/push/v1;pushv1" \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		"--go-grpc_opt=Mpush/v1/push.proto=github.com/murmyauuu/template/internal/generated/push/v1;pushv1" \
		contracts/proto/trip/v1/trip_service.proto contracts/proto/push/v1/push.proto

build:
	$(GO) build -o bin/trip-service ./cmd/trip-service

run:
	$(GO) run ./cmd/trip-service

test:
	$(GO) test -race -covermode=atomic -coverprofile=coverage.out -coverpkg=./internal/domain/...,./internal/usecase/... ./...
	@$(GO) tool cover -func=coverage.out | tail -n 1

test-integration:
	$(GO) test -tags integration -race ./...

lint:
	golangci-lint run

migrate:
	$(GO) tool goose -dir migrations postgres "$$DATABASE_URL" up

migrate-down:
	$(GO) tool goose -dir migrations postgres "$$DATABASE_URL" down

migrate-status:
	$(GO) tool goose -dir migrations postgres "$$DATABASE_URL" status
