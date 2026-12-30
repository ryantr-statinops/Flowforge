.PHONY: help setup proto lint test test-race test-bench test-e2e coverage demo build docker-build docker-up docker-down clean

SHELL := /bin/bash
GO_FILES := $(shell find engine -name '*.go' 2>/dev/null)
PYTHON_FILES := $(shell find sdk/python -name '*.py' 2>/dev/null)

help: ## Show this help message
	@echo "Flowforge Development & Build Automation"
	@echo "Usage: make [target]"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

setup: ## Install local dependencies and tooling
	@echo "==> Setting up Go and Python (uv) tooling..."
	@which go > /dev/null || (echo "Go is not installed. Please install Go 1.23+"; exit 1)
	@which uv > /dev/null || (echo "uv is not installed. Install via: curl -LsSf https://astral.sh/uv/install.sh | sh"; exit 1)
	@if [ -d "sdk/python" ]; then cd sdk/python && uv sync --extra dev; fi

proto: ## Generate Go and Python gRPC/Protobuf bindings
	@echo "==> Generating Go and Python protobuf bindings..."
	@which protoc > /dev/null || (echo "protoc is not installed"; exit 1)
	@mkdir -p engine/internal/pb sdk/python/src/flowforge/proto
	@protoc -I proto \
		--go_out=engine/internal/pb --go_opt=paths=source_relative \
		--go-grpc_out=engine/internal/pb --go-grpc_opt=paths=source_relative \
		proto/flowforge/v1/*.proto
	@cd sdk/python && uv run python -m grpc_tools.protoc -I ../../proto \
		--python_out=src/flowforge/proto \
		--grpc_python_out=src/flowforge/proto \
		../../proto/flowforge/v1/*.proto

lint: ## Run linters on Go and Python code
	@echo "==> Running linters..."
	@if which golangci-lint > /dev/null && [ -d "engine" ]; then cd engine && golangci-lint run --config=../.golangci.yml ./...; fi
	@if [ -d "sdk/python" ]; then cd sdk/python && uv run ruff check . ../../tests && uv run ruff format --check . ../../tests; fi

test: ## Run unit tests
	@echo "==> Running unit tests..."
	@if [ -d "engine" ]; then cd engine && go test -v ./...; fi
	@if [ -d "tests/python" ]; then cd sdk/python && uv run pytest ../../tests/python; fi

test-race: ## Run Go tests with race detection
	@echo "==> Running Go race detector..."
	@if [ -d "engine" ]; then cd engine && go test -race -v ./...; fi

test-bench: ## Run Go benchmarks
	@echo "==> Running Go micro-benchmarks..."
	@if [ -d "engine" ]; then cd engine && go test -benchmem -bench=. ./...; fi

coverage: ## Enforce coverage gates (Go packages >= 85%; Python total >= 85% plus module floors)
	@echo "==> Checking Go coverage gates..."
	@bash tests/scripts/check_go_coverage.sh
	@echo "==> Checking Python coverage gates..."
	@cd sdk/python && uv run --extra quant pytest ../../tests/python -q --cov-report=json:coverage.json
	@python3 tests/scripts/check_python_coverage.py sdk/python/coverage.json

test-e2e: build ## Build engine binary and run distributed Python-Go E2E tests
	@echo "==> Running distributed E2E integration tests..."
	@cd sdk/python && uv run pytest ../../tests/e2e/test_e2e_distributed.py -v

demo: ## Run the five-minute showcase demo
	@echo "==> Running showcase demo..."
	@cd examples/showcase_demo && uv run --project ../../sdk/python python run_demo.py

build: ## Build Go engine binary
	@echo "==> Building Flowforge engine binary..."
	@mkdir -p bin
	@if [ -d "engine/cmd/engine" ]; then cd engine && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../bin/flowforge-engine ./cmd/engine; fi

docker-build: ## Build all Docker container images
	@echo "==> Building Docker images..."
	@docker compose build

docker-up: ## Start the full container stack (Engine, Worker, Postgres)
	@echo "==> Starting container stack in background..."
	@docker compose up -d

docker-down: ## Stop and remove all containers
	@echo "==> Stopping container stack..."
	@docker compose down

docker-logs: ## Follow logs from running containers
	@docker compose logs -f

clean: ## Clean build artifacts and temporary files
	@echo "==> Cleaning build artifacts..."
	@rm -rf bin/ dist/ build/ *.db *.db-journal *.db-wal storage/ tmp/
	@find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	@find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
