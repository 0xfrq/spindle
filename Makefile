GO ?= go
BIN_DIR ?= bin
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
CONSOLE_DIR ?= console

# Local test infrastructure (override to point at your own services).
SPINDLE_TEST_DATABASE_URL ?= postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable
SPINDLE_TEST_NATS_URL ?= nats://127.0.0.1:4222
SPINDLE_TEST_REDIS_URL ?= redis://127.0.0.1:6379/0
export SPINDLE_TEST_DATABASE_URL
export SPINDLE_TEST_NATS_URL
export SPINDLE_TEST_REDIS_URL

.PHONY: help build build-console test test-unit test-integration test-race vet fmt fmt-check lint console console-dev run-api run-scheduler run-worker docker-build compose-up compose-down clean

help: ## List available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

build: ## Build all Go binaries into bin/
	$(GO) build -o $(BIN_DIR)/ ./cmd/...

build-console: ## Type-check and build the web console into console/dist
	cd $(CONSOLE_DIR) && npm ci --no-audit --no-fund && npm run build

test: test-unit test-integration ## Run unit and integration tests

test-unit: ## Run fast unit tests (no external services)
	$(GO) test ./internal/... ./pkg/...

test-integration: ## Run integration tests against real PostgreSQL, NATS and Redis
	$(GO) test -count=1 ./tests/integration/...

test-race: ## Run all tests with the race detector
	$(GO) test -race -count=1 ./internal/... ./pkg/... ./tests/integration/...

vet: ## Run go vet on all packages
	$(GO) vet ./...

fmt: ## Format Go sources
	$(GO) fmt ./...

fmt-check: ## Fail if any Go source is not gofmt-clean
	@files=$$(gofmt -l cmd internal pkg tests migrations); if [ -n "$$files" ]; then echo "Unformatted files:"; echo "$$files"; exit 1; fi

lint: fmt-check vet ## Run formatting check and vet

console: build-console ## Alias for build-console

console-dev: ## Run the Vite dev server (proxies /api to http://localhost:8080)
	cd $(CONSOLE_DIR) && npm run dev

run-api: ## Run the API process locally (expects PostgreSQL, NATS, Redis)
	$(GO) run ./cmd/spindle-api

run-scheduler: ## Run the scheduler process locally
	$(GO) run ./cmd/spindle-scheduler

run-worker: ## Run a demo worker locally
	SPINDLE_WORKER_GRPC_ADDR=127.0.0.1:9090 $(GO) run ./cmd/spindle-worker

docker-build: ## Build the Go and console container images
	docker build -f deployments/docker/Dockerfile.backend -t spindle:latest .
	docker build -f deployments/docker/Dockerfile.console -t spindle-console:latest .

compose-up: ## Start the Compose stack (requires Docker)
	cd deployments/compose && docker compose up -d --build

compose-down: ## Stop the Compose stack
	cd deployments/compose && docker compose down

clean: ## Remove build output
	rm -rf $(BIN_DIR) console/dist
