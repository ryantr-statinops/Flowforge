# Debugging, Profiling & Diagnostics Guide

This guide provides practical troubleshooting techniques, debugging procedures, and performance profiling instructions for engineers developing **Flowforge**.

---

## 1. Structured Logging Configuration

Flowforge standardizes on Go's standard library `log/slog` package for structured, machine-readable JSON logging.

### 1.1 Setting Log Levels
Configure log verbosity via the `FLOWFORGE_LOG_LEVEL` environment variable:
* `DEBUG`: Detailed indegree decrements, gRPC lease grants, and cache evaluation outcomes.
* `INFO` (Default): Workflow submission, task start/finish events, and worker registrations.
* `WARN`: Retrying failed tasks, missed heartbeats within tolerance.
* `ERROR`: Critical worker disconnects, cycle rejections, unrecoverable database errors.

```bash
# Enable verbose debug logs
export FLOWFORGE_LOG_LEVEL=DEBUG
./dist/flowforge-coordinator
```

---

## 2. Performance Profiling with Go `pprof`

When investigating performance bottlenecks or memory allocations under high-throughput workloads (e.g., 10,000 tasks/sec), enable the built-in `pprof` HTTP diagnostic endpoint.

### 2.1 Enable Profiling Server
Start the coordinator with profiling enabled:
```bash
export FLOWFORGE_ENABLE_PPROF=true
export FLOWFORGE_PPROF_PORT=6060
./dist/flowforge-coordinator
```

### 2.2 Capturing CPU & Memory Profiles
```bash
# Capture 30-second CPU profile
go tool pprof http://localhost:6060/debug/pprof/profile?seconds=30

# Inspect heap memory allocations
go tool pprof http://localhost:6060/debug/pprof/heap

# Launch interactive web UI visualization
go tool pprof -http=:8080 http://localhost:6060/debug/pprof/profile
```

---

## 3. Interactive Debugging with Delve (`dlv`)

Use [Delve](https://github.com/go-delve/delve) to step through Go Coordinator execution, inspect goroutines, and evaluate mutex state.

### 3.1 Install Delve
```bash
go install github.com/go-delve/delve/cmd/dlv@latest
```

### 3.2 Debugging Coordinator Startup
```bash
# Start Delve debugging session
dlv debug ./engine/cmd/coordinator

# In Delve prompt:
(dlv) break internal/scheduler/scheduler.go:OnTaskComplete
(dlv) continue
(dlv) print ctx.remainingIndegrees
(dlv) next
```

---

## 4. Debugging Python Workers & Task Sandboxes

By default, Python worker daemons spawn separate subprocesses to execute user task entrypoints. To make debugging seamless:

### 4.1 In-Process Synchronous Execution Mode
Set `FLOWFORGE_WORKER_SYNC=1` to force the worker daemon to execute tasks within the main thread, allowing standard Python debuggers (`pdb`, `ipdb`, or VSCode breakpoints) to pause execution:

```bash
export FLOWFORGE_WORKER_SYNC=1
python3 -m flowforge.worker.daemon --coordinator localhost:50051
```

### 4.2 Using `breakpoint()`
Insert `breakpoint()` directly inside your `@task` function. When `FLOWFORGE_WORKER_SYNC=1` is set, the terminal drops into an interactive PDB session immediately when the task executes:

```python
@task
def calculate_factors(data_path: str) -> str:
    breakpoint()  # Drops into interactive PDB shell
    ...
```

---

## 5. Inspecting Database State

Inspect local SQLite database state to diagnose unassigned leases or orphaned tasks:

```bash
# Open local development SQLite database
sqlite3 flowforge_dev.db

# View active task states
SELECT task_id, status, priority, critical_rank, attempt_count FROM tasks;

# Check active leases and expiration times
SELECT lease_id, task_instance_id, worker_id, expires_at FROM task_leases;

# Check recent audit lineage events
SELECT task_id, task_merkle_hash, duration_ms, created_at FROM lineage_events ORDER BY created_at DESC LIMIT 5;
```

---

## 6. Reproducing Errors via Lineage Replay

When a task fails or produces unexpected calculations on a remote worker node, extract its `lineage_id` from the logs or database and replay it locally:

```bash
# Inspect inputs, parameters, and code hash of the failed task
flowforge replay --lineage lin_88f921ab04 --inspect

# Download upstream input artifacts and execute the task in a local container
flowforge replay --lineage lin_88f921ab04 --debug
```
