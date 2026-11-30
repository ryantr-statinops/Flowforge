# Testing & Benchmarking Guide

Flowforge enforces rigorous verification standards. Because the engine is engineered for low latency, zero allocations on hot paths, and multi-worker concurrency, tests are executed under strict conditions including memory profiling and race detection.

---

## 1. Testing Hierarchy

Flowforge testing is divided into four distinct layers:

```
[ Layer 4: Benchmarks ]      Macro-latency vs Airflow, 100K node graph benchmarks
[ Layer 3: End-to-End ]      Real coordinator + worker processes executing complete DAGs
[ Layer 2: Integration ]     gRPC streaming tests, lease expiration, database persistence
[ Layer 1: Unit Tests ]      Pure DSA graph algorithms, Kahn sort, AST code normalizer
```

---

## 2. Go Unit Testing & Race Detection

All Go packages must pass the Go runtime race detector (`-race`). Data races or unprotected concurrent state mutations will fail CI immediately.

### 2.1 Running Go Tests
```bash
# Run all Go tests with race detection enabled
go test -v -race ./...

# Run tests with coverage profiling
go test -v -race -coverprofile=coverage.out ./...
go tool cover -html=coverage.out -o coverage.html

# Run tests for a specific package (e.g., Graph Core)
go test -v -race ./internal/graph/...
```

### 2.2 Coverage Thresholds
* **`internal/graph` (DSA Core):** $\ge 95\%$ branch coverage
* **`internal/scheduler`:** $\ge 90\%$ branch coverage
* **`internal/lease`:** $\ge 85\%$ branch coverage
* **Global Engine Target:** $\ge 85\%$ overall coverage

---

## 3. Go Micro-Benchmarking

The graph core must satisfy strict execution time and allocation constraints. Benchmarks measure throughput and allocations per operation (`-benchmem`).

### 3.1 Running Benchmarks
```bash
# Run all benchmarks with allocation statistics
go test -bench=. -benchmem ./internal/graph/...

# Run a specific benchmark (e.g., 100K nodes topological sort)
go test -bench=BenchmarkTopoSort100K -benchmem ./internal/graph/

# Compare benchmarks across git commits using benchstat
go test -bench=. -count=5 ./internal/graph/ > old.txt
# (make code edits)
go test -bench=. -count=5 ./internal/graph/ > new.txt
benchstat old.txt new.txt
```

### 3.2 Target Benchmark Thresholds
* **`BenchmarkTopoSort10K`:** $< 25\text{ms}$ per operation, zero heap allocations per task node.
* **`BenchmarkTopoSort100K`:** $< 250\text{ms}$ per operation.
* **`BenchmarkCycleDetection`:** $< 50\text{ms}$ per operation on dense 10,000-edge graphs.
* **`BenchmarkReactiveDecrement`:** $< 15\text{ns}$ per edge traversal ($O(1)$ hot path).

---

## 4. Python SDK Testing

The Python SDK includes unit tests for decorators, AST hashing, JSON serialization, and the zero-infra `local_runner`.

### 4.1 Running Python Tests
```bash
# Activate virtual environment
source .venv/bin/activate

# Run all unit tests
pytest sdk/python/tests/ -v

# Run with coverage report
pytest sdk/python/tests/ -v --cov=flowforge --cov-report=term-missing

# Run a specific test module
pytest sdk/python/tests/test_ast_hasher.py -v
```

### 4.2 Key Python Test Suites
* **`test_decorators.py`:** Validates `@task` and `@workflow` edge discovery and parameter binding.
* **`test_ast_hasher.py`:** Validates that comments, docstring edits, and formatting tweaks do not alter the code AST SHA-256 digest.
* **`test_local_runner.py`:** Executes multi-task DAGs in-process, verifying that output values stream correctly between dependencies.

---

## 5. Integration & Fault Injection Testing

Integration tests verify distributed behavior, network degradation, and worker crash recovery.

### 5.1 Worker Failover Verification
Integration tests simulate sudden worker terminations:
1. Coordinator launches and listens on `localhost:50051`.
2. Worker 1 and Worker 2 register and receive leases for 10 concurrent tasks.
3. Test sends `SIGKILL` to Worker 1.
4. Test asserts:
   * Coordinator detects lease timeout within 15 seconds.
   * Expired tasks transition from `LEASED` to `RETRYING` to `READY`.
   * Worker 2 picks up the orphaned tasks and completes the workflow successfully.

---

## 6. Containerized End-to-End Testing

For comprehensive regression testing in an isolated network replicating production conditions:

```bash
# 1. Spin up the test environment
docker compose up -d --build

# 2. Trigger end-to-end integration test runner inside worker container
docker compose exec worker pytest /app/sdk/python/tests/e2e/

# 3. Clean up test containers and ephemeral volumes
docker compose down -v
```

---

## 7. Continuous Integration (CI) Checks

Run the full local verification script before submitting a pull request:

```bash
# 1. Verify Go styling and linter
gofmt -s -l . && golangci-lint run --strict

# 2. Run Go test suite
go test -v -race ./...

# 3. Verify Python formatting and type annotations
ruff check sdk/python/ && ruff format --check sdk/python/
mypy --strict sdk/python/flowforge/

# 4. Run Python test suite
pytest sdk/python/tests/
```
