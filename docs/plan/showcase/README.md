# Showcase & Career Roadmap

This directory tracks the work that turns Flowforge from a completed engineering milestone into a public portfolio project for data engineering roles. The five implementation phases in [phases/](../phases/README.md) are complete; this track focuses on packaging, demos, data-engineering depth, operational reliability, reproducible benchmarks, and storytelling.

---

## 1. Positioning

The strongest story this repository can tell is: "I did not only use an orchestrator; I built one and ran real data pipelines on it."

For data engineering recruiters, the differentiating evidence is:

- A real pipeline that runs end to end with one command.
- Correct handling of incremental runs, backfills, retries, and data quality.
- Observable failure behavior: worker crash, lease expiry, coordinator restart.
- Reproducible benchmark numbers against a familiar tool such as Airflow.
- Clear documentation of trade-offs, not only feature claims.

---

## 2. Current Strengths

- Five completed phases with specs, ADRs, phase worklogs, and architecture diagrams.
- Go control plane with a pure-DSA graph core, reactive scheduler, lease registry, Merkle cache, WAL and PostgreSQL persistence.
- Python SDK and worker with decorators, AST hashing, partitions, quality gates, local runner, and gRPC worker.
- Distributed Go + Python E2E tests, Docker Compose stack, CI, GoReleaser, and Conventional Commits.
- Measured performance: 100K-node critical path in about 4 ms, zero-allocation ready heap, 0.13 ms reactive dispatch for a 50-task DAG, and a warm 50-task run in 3.43 ms with full cache hits.

---

## 3. P0 - Release Packaging

Goal: the repository looks shipped, not work in progress.

- [x] Create the `v0.1.0` git tag and a GitHub Release that follows `CHANGELOG.md`.
- [x] Add the real CI status badge to `README.md`.
- [x] Add issue and pull request templates under `.github/`.
- [x] Add `CONTRIBUTING.md` with setup, test, lint, and commit conventions.
- [x] Verify `docker compose up -d` starts PostgreSQL, the engine, and a worker, and document the verified commands.
- [x] Enable branch protection on `main`.

---

## 4. P1 - Five-Minute End-to-End Demo

Goal: a reviewer can see value before reading code.

- [x] Build one reproducible pipeline on a real dataset, for example NYC Taxi or crypto OHLCV: ingest, clean, features, backtest, quality gate.
- [x] Provide `make demo` or `flowforge demo` that runs the pipeline with no manual setup.
- [x] Record a short GIF or asciinema cast and place it at the top of `README.md`.
- [x] Show the warm run hitting the Merkle cache and finishing dramatically faster than the cold run.
- [x] Demonstrate partition backfill, a failing quality gate, and artifact lineage in the same demo or a second short demo.

---

## 5. P2 - Data Engineering Depth

Goal: demonstrate data engineering judgment, not only infrastructure skill.

- [x] Define and document incremental-run semantics: rerunning a partition must not duplicate data.
- [x] Add realistic quality gates (null rate, schema drift, row-count thresholds) with a report of the outcome.
- [x] Implement configurable retry, timeout, and SLA policies, and show a task failing and retrying.
- [x] Run a real multi-partition backfill and keep the logs as evidence.
- [x] Extend connectors with Delta Lake or Iceberg support, or document the supported path through DuckDB.
- [x] Export lineage as text, JSON, or DOT, and include an example in the docs.

---

## 6. P3 - Operational Reliability

Goal: answer the question "what happens when a worker dies?" with evidence.

Detailed execution plan: [p3-operational-reliability.md](p3-operational-reliability.md) (tracked in GitHub Issue #9).

- [x] Expose Prometheus metrics and publish a sample Grafana dashboard.
- [x] Use structured logs with a trace ID propagated from the engine to the worker.
- [x] Script failure scenarios: worker killed mid-task, lease expiry, coordinator restart from WAL or PostgreSQL.
- [x] Raise Go coverage to the 85% gate: `api` 41.4%, `storage` 1.5%, `scheduler` 69.8%, `cache` 80.7%.
- [x] Raise Python coverage: total 80%, lowest `io/columnar.py` 41%, `io/database.py` 55%, `worker/sandbox.py` 63%.
- [x] Run `golangci-lint` in CI and locally before merging.

---

## 7. P4 - Reproducible Benchmarks

Goal: every performance claim can be re-measured by a reviewer.

- [x] Publish the benchmark script, environment, iterations, and p50/p99 results.
- [ ] Compare Flowforge and Airflow on the same 50-task workload, machine, and configuration *(deferred; `airflow_dag.py` prepared, live Airflow container run to be added later)*.
- [x] Record cold run, warm cache run, and control-plane memory usage.
- [x] Keep the methodology in `benchmarks/airflow_comparison/README.md`.

---

## 8. P5 - Storytelling

Goal: make the work legible outside the repository.

- [x] Rewrite `README.md` as a case study: problem, design, trade-offs, measurements, lessons learned.
- [x] Write two or three blog posts: the Go DAG scheduler, Merkle caching for data pipelines, gRPC leases and preemption.
- [ ] Record a 3-5 minute demo video *(script prepared in `docs/plan/showcase/demo-script.md`; manual screen recording pending)*.
- [ ] Pin the repository on the GitHub profile and add two or three defensible numbers to the CV and LinkedIn *(summary metrics prepared in `docs/plan/showcase/demo-script.md`; manual profile update pending)*.

---

## 9. Two-Week Sequence

If time is limited, execute in this order:

1. Release tag and one-command demo (P0, P1).
2. One real pipeline with cache, backfill, and quality gates (P2).
3. One recorded worker failover scenario (P3).
4. Reproducible benchmark, one blog post, and a demo video (P4, P5).

---

## 10. Success Criteria

- A new user can clone the repository, run one command, and see a pipeline succeed.
- A reviewer can find a release, CI status, tests, and docs without asking.
- Every performance claim links to a reproducible measurement.
- Failure behavior is demonstrated, not only described.
- The README explains why the design exists, not only what it contains.

---

## 11. Non-Goals

- A heavy web dashboard: the REST API, CLI, and lineage output are sufficient for V1.
- Multi-tenant RBAC or enterprise features.
- A Kubernetes operator.
- Feature breadth without evidence: prefer one complete pipeline over five unfinished connectors.

---

## 12. Related Documentation

- [Implementation phases](../phases/README.md)
- [Engineering roadmap](../roadmap.md)
- [Documentation hub](../../README.md)
