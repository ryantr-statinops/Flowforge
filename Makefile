.PHONY: help setup lint test test-race test-bench build docker-build docker-up docker-down clean

SHELL := /bin/bash
GO_FILES := $(shell find engine -name '*.go' 2>/dev/null)
PYTHON_FILES := $(shell find sdk/python -name '*.py' 2>/dev/null)

help: ## Show this help message
	@echo "Flowforge Development & Build Automation"
	@echo "Usage: make [target]"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

setup: ## Install local dependencies and tooling
	@echo "==> Setting up Go and Python tooling..."
	@which go > /dev/null || (echo "Go is not installed. Please install Go 1.23+"; exit 1)
	@which python3 > /dev/null || (echo "Python 3 is not installed. Please install Python 3.12+"; exit 1)
	@if [ -d "sdk/python" ]; then python3 -m pip install --upgrade pip build ruff mypy pytest; fi

lint: ## Run linters on Go and Python code
	@echo "==> Running linters..."
	@if which golangci-lint > /dev/null && [ -d "engine" ]; then golangci-lint run ./engine/...; fi
	@if which ruff > /dev/null && [ -d "sdk/python" ]; then ruff check sdk/python/ && ruff format --check sdk/python/; fi

test: ## Run unit tests
	@echo "==> Running unit tests..."
	@if [ -d "engine" ]; then go test -v ./engine/...; fi
	@if [ -d "sdk/python" ]; then pytest sdk/python/tests; fi

test-race: ## Run Go tests with race detection
	@echo "==> Running Go race detector..."
	@if [ -d "engine" ]; then go test -race -v ./engine/...; fi

test-bench: ## Run Go benchmarks
	@echo "==> Running Go micro-benchmarks..."
	@if [ -d "engine" ]; then go test -benchmem -bench=. ./engine/...; fi

build: ## Build Go engine binary
	@echo "==> Building Flowforge engine binary..."
	@mkdir -p bin
	@if [ -d "engine" ]; then CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/flowforge-engine ./engine/cmd/engine; fi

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
