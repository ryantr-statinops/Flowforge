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

Enforced in CI by `tests/scripts/check_go_coverage.sh` (also `make coverage`):

| Package | Gate |
|---|---|
| `internal/api` | $\ge 85\%$ statements |
| `internal/storage` | $\ge 85\%$ statements |
| `internal/scheduler` | $\ge 85\%$ statements |
| `internal/cache` | $\ge 85\%$ statements |

The `storage` gate requires `FLOWFORGE_TEST_POSTGRES_DSN` pointing at a
reachable PostgreSQL (CI provisions a `postgres:16-alpine` service); without
it only the WAL half of the package is measured and the gate cannot pass.

Python gates are enforced by `tests/scripts/check_python_coverage.py` against a
`coverage.json` report: total $\ge 85\%$, plus per-module floors
(`io/columnar.py` $\ge 90\%$, `io/database.py` $\ge 80\%$,
`worker/sandbox.py` $\ge 90\%$, `worker/agent.py` $\ge 80\%$,
`cli.py` $\ge 90\%$). Run both gates locally with:

```bash
make coverage
# Go only:
bash tests/scripts/check_go_coverage.sh
# Python only (quant extra so columnar/database code is measured):
cd sdk/python && uv run --extra quant pytest ../../tests/python --cov-report=json:coverage.json
python3 tests/scripts/check_python_coverage.py sdk/python/coverage.json
```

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
pytest tests/python/ -v

# Run with coverage report
pytest tests/python/ -v --cov=flowforge --cov-report=term-missing

# Run a specific test module
pytest tests/python/test_sdk_core.py -v
```

### 4.2 Key Python Test Suites
* **`test_decorators.py`:** Validates `@task` and `@workflow` edge discovery and parameter binding.
* **`test_ast_hasher.py`:** Validates that comments, docstring edits, and formatting tweaks do not alter the code AST SHA-256 digest.
* **`test_local_runner.py`:** Executes multi-task DAGs in-process, verifying that output values stream correctly between dependencies.

---

## 5. Integration & Fault Injection Testing

Integration tests verify distributed behavior, network degradation, and worker crash recovery.

### 5.1 Chaos Drills

Failure scenarios are scripted as distributed E2E tests in
`tests/e2e/test_e2e_distributed.py` (real engine binary + real Python
workers) plus deterministic scheduler-level tests in
`engine/internal/scheduler/chaos_test.go`.

| Scenario | Test | Expected outcome |
|---|---|---|
| Worker process killed mid-task (`SIGKILL`) | `test_worker_killed_mid_task_fails_over` | Session disconnect preempts the lease; a backup worker completes the workflow |
| Graceful preemption failover | `test_multi_worker_preemption_failover` | Task is requeued and finished by the second worker |
| Lease expiry with retries remaining | `TestManagerLeaseExpirySchedulesRetry` | Lease is reaped, retry is scheduled after backoff, second attempt completes; `leases_expired`/`tasks_retried` metrics increment |
| Late SUCCESS report after terminal expiry | `TestManagerLateReportAfterTerminalExpiryIsIgnored` | Report is ignored without error; workflow stays `FAILED` |
| Coordinator restart from WAL (pending task) | `test_wal_restart_recovers_pending_workflow` | Workflow is recovered from the WAL and completes once a worker connects |
| Coordinator restart from WAL (running task) | `test_wal_restart_recovers_running_workflow` | Task is redispatched after restart and completes |
| Coordinator restart from PostgreSQL | `test_postgres_restart_recovers_pending_workflow` | Same recovery via PostgreSQL; skipped unless `FLOWFORGE_TEST_POSTGRES_DSN` is set (CI provides a service) |
| Terminal workflow after WAL restart | `test_terminal_workflow_stays_terminal_after_wal_restart` | Status stays `COMPLETED`, task stays `COMPLETED`, nothing is redispatched |
| Cancel a running task | `test_cancel_running_task` | Workflow transitions to `CANCELLED` and stays there |
| Trace ID propagation | `test_trace_id_propagates_from_submit_to_logs` | Submit response, workflow snapshot, and every streamed log chunk carry the same trace ID |

Run the drills:

```bash
make build
cd sdk/python && uv run pytest ../../tests/e2e/test_e2e_distributed.py -v
cd engine && go test -race ./internal/scheduler/ -run 'TestManagerLeaseExpiry|TestManagerLateReport'
```

Lease-expiry retry is verified at scheduler level rather than end-to-end
because the Python worker executes leases sequentially on its session loop:
a real retry attempt can itself expire while the worker is still busy with
the first attempt, which would make the E2E outcome timing-dependent.

---

## 6. Containerized End-to-End Testing

For comprehensive regression testing in an isolated network replicating production conditions:

```bash
# 1. Spin up the test environment
docker compose up -d --build

# 2. Trigger end-to-end integration test runner inside worker container
docker compose exec worker pytest /app/tests/e2e/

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
pytest tests/python/
```
