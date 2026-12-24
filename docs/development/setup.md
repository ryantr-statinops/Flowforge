# Development Environment Setup

This document outlines the step-by-step instructions for establishing a local development environment for engineering, building, and testing **Flowforge**.

---

## 1. Prerequisites & System Requirements

Flowforge is developed and verified on Linux (Ubuntu 22.04+, Debian 12+, Arch Linux) and macOS (Darwin ARM64 / Apple Silicon). Windows is supported via WSL2 (Windows Subsystem for Linux).

Required toolchains:
* **Go:** version `1.26` or newer
* **Python:** version `3.12` or newer
* **Protocol Buffers:** `protoc` version `25.0+`
* **Git:** version `2.40+`

---

## 2. Go Toolchain Setup

### 2.1 Install Go
Follow the official instructions at [golang.org/dl](https://golang.org/dl/) or use your system package manager:

```bash
# Verify Go version
go version
# Expected: go version go1.26.x linux/amd64 (or darwin/arm64)
```

### 2.2 Install Go Linters and Protoc Plugins
Install `golangci-lint` and the Go Protobuf code generation plugins:

```bash
# Install golangci-lint
curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(go env GOPATH)/bin v2.16.0

# Install Go protobuf plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Ensure GOPATH/bin is in your PATH
export PATH=$PATH:$(go env GOPATH)/bin
```

---

## 3. Python SDK Environment Setup

Flowforge standardizes on **`uv`** (Rust-based Python package and environment manager) for ultra-fast dependency resolution.

### 3.1 Install `uv` & Sync Environment
```bash
# Install uv (if not already installed)
curl -LsSf https://astral.sh/uv/install.sh | sh

# Navigate to Python SDK directory and sync all dev dependencies
cd Flowforge/sdk/python
uv sync --extra dev
```

### 3.2 Optional Quantitative Dependencies
To install Rust-backed data processing and quantitative libraries (`polars`, `pyarrow`, `duckdb`, `deltalake`, `numpy`, `scipy`, `ta-lib`, `vectorbt`, `quantstats`) for local quantitative research:

```bash
uv sync --extra dev --extra quant
```

> **Note (`ta-lib`):** `ta-lib` requires the underlying C library (`libta-lib`) at the OS level if a pre-built wheel is unavailable for your platform (e.g. install `ta-lib` via `brew install ta-lib` on macOS or build `ta-lib` C sources on Linux before running `uv sync --extra quant`).

---

## 4. Protocol Buffers Compiler Setup

Flowforge uses gRPC for high-speed, multiplexed communication between the Go Coordinator and distributed Python Workers.

### 4.1 Install `protoc`
* **Ubuntu / Debian:**
  ```bash
  sudo apt-get update && sudo apt-get install -y protobuf-compiler
  ```
* **macOS (Homebrew):**
  ```bash
  brew install protobuf
  ```
* **Verify Installation:**
  ```bash
  protoc --version
  # Expected: libprotoc 25.x or newer
  ```

### 4.2 Rebuilding Protobuf Stubs
The canonical contract is `proto/flowforge/v1/engine.proto`. The Go server currently uses a JSON codec over gRPC; regenerate stubs only if you change that workflow:

```bash
# Generate Go code
protoc --go_out=. --go_opt=paths=source_relative \
       --go-grpc_out=. --go-grpc_opt=paths=source_relative \
       engine/api/proto/execution.proto

# Generate Python code
python3 -m grpc_tools.protoc -I engine/api/proto \
       --python_out=sdk/python/flowforge/proto \
       --grpc_python_out=sdk/python/flowforge/proto \
       engine/api/proto/execution.proto
```

---

## 5. Local Database Setup

Flowforge supports two persistence backends:

1. **File WAL (Default for Local Development):**
   * Zero-configuration standalone mode. The coordinator writes `flowforge.wal.jsonl` under `FLOWFORGE_ARTIFACT_DIR` (default `.flowforge/artifacts`).
2. **PostgreSQL (Optional for Cluster Emulation):**
   * You can spin up a local PostgreSQL 16 container via Docker:
     ```bash
     docker run --name flowforge-postgres \
       -e POSTGRES_DB=flowforge \
       -e POSTGRES_USER=flowforge \
       -e POSTGRES_PASSWORD=flowforge_secret \
       -p 5432:5432 -d postgres:16-alpine
     ```
   * Set the driver and connection string environment variables:
     ```bash
     export FLOWFORGE_DB_DRIVER=postgres
     export FLOWFORGE_DB_DSN="postgres://flowforge:flowforge_secret@localhost:5432/flowforge?sslmode=disable"
     ```

---

## 6. Dockerized Development Environment

If you prefer not to install Go and Python toolchains locally, or need to test the multi-process cluster end-to-end, use the unified Docker Compose stack:

```bash
# Start Engine, PostgreSQL, and Worker containers
docker compose up -d

# Check health and status
docker compose ps

# Follow logs from Engine and Worker
docker compose logs -f engine worker

# Tear down environment and volumes
docker compose down -v
```

You can also use the shorthand targets provided in the `Makefile`:
```bash
make docker-build  # Build all container images
make docker-up     # Launch the stack in background
make docker-logs   # Stream logs
make docker-down   # Stop stack
```

---

## 7. Verifying Environment Health

Run the following commands to confirm that your local environment is fully configured:

```bash
# 1. Check Go formatting and linting
gofmt -s -l .
golangci-lint run

# 2. Check Python formatting and types
ruff check sdk/python/
mypy --strict sdk/python/flowforge/

# 3. Execute Go tests with race detection
go test -v -race ./...

# 4. Execute Python tests
pytest sdk/python/tests/
```
