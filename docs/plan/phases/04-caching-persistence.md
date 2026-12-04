# Phase 04: Smart Caching & Persistent State

## 1. Objectives & Scope

The objective of **Phase 04** is to eliminate duplicate computations and guarantee state durability across coordinator restarts:
1. Implement the Merkle DAG cryptographic hasher in Go to compute deterministic task hashes.
2. Build the database state engine supporting SQLite (standalone) and PostgreSQL (distributed).
3. Implement the S3/MinIO content-addressed artifact mover to stream, store, and deduplicate task outputs.
4. Build the CLI failure inspector and replay utility (`flowforge replay --run-id <ID> --inspect`).

---

## 2. File Tree & Component Deliverables

```text
engine/
├── internal/
│   ├── cache/
│   │   ├── hasher.go             # Merkle DAG cryptographic hash calculator
│   │   └── registry.go           # In-memory + persistent cache lookup table
│   ├── state/
│   │   ├── db.go                 # Database interface definition
│   │   ├── sqlite.go             # SQLite driver implementation
│   │   └── postgres.go           # PostgreSQL driver implementation
│   └── storage/
│       ├── storage.go            # Artifact storage interface (Put, Get, Exists)
│       ├── local_fs.go           # Local filesystem storage driver
│       └── s3.go                 # MinIO / AWS S3 storage driver
└── cmd/
    └── flowforge/
        └── main.go               # Flowforge CLI entrypoint (submit, replay, status)
```

---

## 3. Granular Task Checklist

- [x] **Task 4.1: Merkle DAG Hasher (`merkle.go`)**
  - [x] Implement `ComputeNodeHash(astHash, paramsJSON, upstreamArtifacts, envTag)`.
  - [x] Canonicalize parameter JSON formatting and sort keys.
  - [x] Sort parent artifact hashes to guarantee deterministic digest output.

- [x] **Task 4.2: In-Memory & Cache Registry (`merkle.go`)**
  - [x] Query cache table prior to task dispatch.
  - [x] If hash match exists: mark task `CACHED` in $< 1\text{ms}$, resolve downstream indegrees immediately.
  - [x] On task completion: record output artifact hashes and persist to cache index.

- [x] **Task 4.3: State Storage Engine (`repo.go`, `postgres.go`)**
  - [x] Run automatic migrations creating `workflows`, `tasks`, `artifacts`, `task_checkpoints` (plus zero-CGo `FileWALStore` for standalone mode).
  - [x] Implement atomic state transition updates.
  - [x] Implement coordinator state re-hydration on startup (`Manager.Recover`).

- [x] **Task 4.4: Content-Addressed Artifact Storage (`sdk/python/src/flowforge/io/storage.py`)**
  - [x] Upload task output files to content-addressed keys (`LocalArtifactStore` and `S3ArtifactStore`).
  - [x] Verify checksum on upload and download.

- [x] **Task 4.5: CLI Tool & Observability (`cli.py`)**
  - [x] Implement `flowforge status`, `lineage`, `logs`, `cache`, and `backfill`.
  - [x] Implement `flowforge replay <workflow_id> [--task <id>] [--inspect]` to inspect provenance and re-run tasks locally.

---

## 4. Test Matrix & Edge Cases

| Test Case Name | Scenario | Expected Outcome |
|---|---|---|
| `test_identical_workflow_cached` | Submit identical workflow twice | Second run completes in $< 50\text{ms}$ with 100% tasks marked `CACHED` |
| `test_selective_downstream_invalidation` | Modify parameter of task 3 in 5-task chain | Tasks 1-2 marked `CACHED`; tasks 3-5 recomputed |
| `test_coordinator_crash_recovery` | Kill coordinator process mid-workflow | Restarting coordinator resumes active workflow from DB state without corruption |
| `test_artifact_lineage_traceability` | Query lineage table for completed run | Full provenance tree returned with matching cryptographic hashes |

---

## 5. Definition of Done (DoD)

1. Re-running an unchanged workflow skips 100% of tasks and resolves in under 50 milliseconds.
2. Parameter changes accurately trigger selective branch recomputation while keeping unaffected branches cached.
3. Coordinator crash and restart preserves running workflow state.
4. `flowforge replay` CLI command successfully prints provenance audit logs for any run.
