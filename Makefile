# Run `make help` to list targets.
SHELL := /bin/bash
.DEFAULT_GOAL := help

APP        ?= template
VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
GOLANGCI   ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
SQLC_IMAGE ?= sqlc/sqlc:1.31.1
# The race detector needs cgo (a C compiler); enable it only when one is available.
RACE       ?= $(shell command -v gcc >/dev/null 2>&1 && echo "-race")

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: env
env: ## Create .env from .env.example (if missing)
	@test -f .env || cp .env.example .env

## ---------- dev ----------
.PHONY: run
run: env ## Run the API locally (needs `make infra-up`)
	go run ./cmd/api

.PHONY: build
build: ## Build binaries into ./bin
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/api ./cmd/api
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/migrate ./cmd/migrate

.PHONY: test
test: ## Run unit tests (with the race detector when gcc is available)
	CGO_ENABLED=$(if $(RACE),1,0) go test $(RACE) -count=1 ./...

.PHONY: cover
cover: ## Run tests with coverage report
	CGO_ENABLED=$(if $(RACE),1,0) go test $(RACE) -coverprofile=coverage.out ./... && go tool cover -func=coverage.out | tail -1

.PHONY: lint
lint: ## Run golangci-lint
	$(GOLANGCI) run ./...

.PHONY: fmt
fmt: ## Format code (gofumpt + goimports), like `spotless:apply`
	$(GOLANGCI) fmt ./...

.PHONY: tidy
tidy: ## go mod tidy
	go mod tidy

## ---------- database ----------
.PHONY: sqlc
sqlc: ## Generate type-safe query code from db/queries (docker)
	docker run --rm -u $$(id -u):$$(id -g) -v $(CURDIR):/src -w /src $(SQLC_IMAGE) generate

.PHONY: migrate-create
migrate-create: ## Create a migration: make migrate-create name=add_users
	@test -n "$(name)" || (echo "usage: make migrate-create name=<name>" && exit 1)
	go run ./cmd/migrate create $(name)

.PHONY: migrate-up migrate-down migrate-status
migrate-up: env ## Apply all migrations
	go run ./cmd/migrate up
migrate-down: env ## Roll back the last migration
	go run ./cmd/migrate down
migrate-status: env ## Show migration status
	go run ./cmd/migrate status

## ---------- docker ----------
.PHONY: infra-up
infra-up: env ## Start postgres, redis, kafka (+ UIs)
	docker compose up -d --wait postgres redis kafka
	docker compose up -d redis-insight kafka-ui

.PHONY: infra-down
infra-down: ## Stop infrastructure (keeps volumes)
	docker compose --profile app down

.PHONY: up
up: env ## Run everything in docker, including the app
	docker compose --profile app up -d --build

.PHONY: docker-build
docker-build: ## Build the production image
	docker build --build-arg VERSION=$(VERSION) -t $(APP):$(VERSION) .
