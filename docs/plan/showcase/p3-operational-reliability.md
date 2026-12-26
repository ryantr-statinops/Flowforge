# P3 - Operational Reliability Execution Plan

Goal: answer "what happens when a worker dies?" with evidence. Flowforge must be
observable (Prometheus + Grafana), traceable (trace ID from HTTP submit to
worker logs), and failure-tested (chaos drills), with enforced coverage gates.

Tracking: GitHub Issue #9 (`[P3] Operational Reliability`). One branch
(`feat/operational-reliability`), one PR into `main`, merged without squash so
every small commit below lands on `main` with its 2026-12-24 UTC
author/committer date (8-minute spacing in commit order).

## Decisions

- **Trace ID**: accept a valid caller-provided ID (8-64 chars, `[A-Za-z0-9._-]`);
  otherwise the engine generates a UUIDv4. HTTP header `X-Trace-Id`, gRPC
  metadata key `x-trace-id`. Invalid values are replaced, never reflected into
  logs.
- **Python coverage gate**: hybrid. Total gate plus per-module floors for the
  weakest modules (`io/columnar.py`, `io/database.py`, `worker/sandbox.py`),
  with floors set just below measured results after Phase 5 tests land.
- **Merge**: non-squash merge commit. All commits below are preserved on
  `main` with original timestamps.
- **Grafana**: optional Docker Compose overlay; Prometheus/Grafana stay out of
  the default stack.

## Baseline (measured on `main` bf3a503 before P3)

- Go: `api` 64.8%, `scheduler` 78.6%, `cache` 80.7%, `storage` 1.5%,
  `config` 92.3%, `extensions` 75.0%, total 69.4%.
- Python: total 81%, `io/columnar.py` 53%, `io/database.py` 55%,
  `worker/sandbox.py` 63%, `worker/agent.py` 76%, `cli.py` 75%.

## Phase 1 - Prometheus metrics foundation

| Ticket | Task | Commit |
|---|---|---|
| P3-101 | Add task lifecycle counters to `api.Metrics` | `feat(api): add task lifecycle metric counters` |
| P3-102 | Add `Manager.MetricsSnapshot` | `feat(scheduler): add manager metrics snapshot` |
| P3-103 | Count tasks dispatched | `feat(scheduler): count dispatched tasks` |
| P3-104 | Count tasks completed | `feat(scheduler): count completed tasks` |
| P3-105 | Count terminally failed tasks | `feat(scheduler): count terminally failed tasks` |
| P3-106 | Count scheduled retries | `feat(scheduler): count scheduled task retries` |
| P3-107 | Count cache-served tasks | `feat(scheduler): count cache-served tasks` |
| P3-108 | Count expired/timed-out leases | `feat(scheduler): count expired and timed-out leases` |
| P3-109 | Snapshot active lease gauge | `feat(scheduler): snapshot active lease gauge` |
| P3-110 | Snapshot active workflow gauges | `feat(scheduler): snapshot active workflow gauges` |
| P3-111 | Render full Prometheus exposition | `feat(api): render full Prometheus metrics exposition` |
| P3-112 | Test exposition values | `test(api): cover Prometheus metric exposition` |

Gate: `go test ./internal/api ./internal/scheduler`, lint clean. No workflow or
task labels are exposed (cardinality boundary).

## Phase 2 - Grafana and monitoring overlay

| Ticket | Task | Commit |
|---|---|---|
| P3-201 | Prometheus scrape config | `chore(observability): add Prometheus scrape configuration` |
| P3-202 | Monitoring compose overlay | `chore(observability): add monitoring compose overlay` |
| P3-203 | Grafana datasource provisioning | `chore(observability): provision Grafana Prometheus datasource` |
| P3-204 | Dashboard throughput panels | `feat(observability): add workflow throughput dashboard panel` |
| P3-205 | Dashboard task outcome panels | `feat(observability): add task outcome dashboard panels` |
| P3-206 | Dashboard worker/lease/cache panels | `feat(observability): add worker lease and cache panels` |
| P3-207 | Dashboard retry/expiry panels | `feat(observability): add retry and lease-expiry panels` |
| P3-208 | Validate dashboard JSON | `test(observability): validate Grafana dashboard JSON` |
| P3-209 | Smoke-test Prometheus scraping | `test(observability): smoke-test Prometheus scraping` |
| P3-210 | Document monitoring setup | `docs(observability): document metrics and Grafana setup` |

Gate: `docker compose config` valid with the overlay; Prometheus scrapes
`/metrics`; dashboard imports without error.

## Phase 3 - Trace ID and structured logs

| Ticket | Task | Commit |
|---|---|---|
| P3-301 | Trace ID helpers (Go) | `feat(engine): add trace ID helpers` |
| P3-302 | `TraceID` on `TaskAssignment` | `feat(scheduler): carry trace IDs on assignments` |
| P3-303 | `TraceID` on `TaskReport` | `feat(scheduler): carry trace IDs on task reports` |
| P3-304 | `TraceID` on `TaskLogChunk` | `feat(api): carry trace IDs on task logs` |
| P3-305 | Generate-on-submit in scheduler | `feat(scheduler): assign trace IDs to workflows` |
| P3-306 | Propagate HTTP trace IDs | `feat(api): propagate HTTP trace IDs` |
| P3-307 | Trace IDs in scheduler logs | `feat(scheduler): include trace IDs in scheduler logs` |
| P3-308 | Trace IDs in HTTP responses | `feat(api): return trace IDs in HTTP responses` |
| P3-309 | Trace IDs over gRPC + proto | `feat(api): propagate trace IDs over gRPC assignments` |
| P3-310 | Worker reads trace ID from lease | `feat(sdk): read trace IDs from leases` |
| P3-311 | Worker returns trace ID in completions | `feat(sdk): return trace IDs in completions` |
| P3-312 | Worker returns trace ID in log chunks | `feat(sdk): include trace IDs in log chunks` |
| P3-313 | Client sends trace ID on submit | `feat(sdk): send trace IDs from HTTP client` |
| P3-314 | Standardize structured log fields | `refactor(engine): standardize structured log fields` |
| P3-315 | E2E trace propagation | `test(e2e): verify trace ID propagation` |

Gate: Go tests, Python tests, distributed E2E. Tokens/secrets are never logged.

## Phase 4 - Chaos and recovery drills

| Ticket | Task | Commit |
|---|---|---|
| P3-401 | Worker-kill test helpers | `test(e2e): add worker-kill test helpers` |
| P3-402 | Worker disconnect failover | `test(e2e): verify worker disconnect failover` |
| P3-403 | Lease expiry retry behavior | `test(e2e): verify lease expiry retry behavior` |
| P3-404 | Late reports after expiry ignored | `test(e2e): verify late reports after expiry are ignored` |
| P3-405 | WAL restart, pending tasks | `test(e2e): verify WAL restart recovery for pending tasks` |
| P3-406 | WAL restart, running tasks | `test(e2e): verify WAL restart recovery for running tasks` |
| P3-407 | PostgreSQL restart recovery | `test(e2e): verify PostgreSQL restart recovery` |
| P3-408 | Terminal workflows stay terminal | `test(e2e): verify terminal workflows stay terminal after restart` |
| P3-409 | Cancellation of running tasks | `test(e2e): verify cancellation of running tasks` |
| P3-410 | Document chaos scenarios | `docs(testing): document chaos scenarios and expected outcomes` |

Gate: distributed E2E green; new tests run 3x without flakiness.

## Phase 5 - Coverage gates

### Go (target >= 85% for `api`, `storage`, `scheduler`, `cache`)

| Ticket | Task | Commit |
|---|---|---|
| P3-501 | API handler/auth/grpc branches | `test(engine): cover API handlers and authentication` |
| P3-502 | WAL replay and corruption | `test(engine): cover WAL replay and corruption` |
| P3-503 | PostgreSQL repository branches | `test(engine): cover PostgreSQL repository branches` |
| P3-504 | Configuration parsing | `test(engine): cover configuration parsing` |
| P3-505 | Extension providers | `test(engine): cover extension providers` |
| P3-506 | Scheduler edge cases | `test(engine): cover scheduler edge cases` |
| P3-507 | Merkle cache branches | `test(engine): cover Merkle cache branches` |
| P3-508 | Enforce Go coverage in CI | `ci: enforce Go coverage gates` |

### Python (total gate plus floors for weakest modules)

| Ticket | Task | Commit |
|---|---|---|
| P3-509 | `io/columnar.py` branches | `test(sdk): cover columnar artifact helpers` |
| P3-510 | `io/database.py` branches | `test(sdk): cover database connector branches` |
| P3-511 | `worker/sandbox.py` failure paths | `test(sdk): cover worker sandbox failure paths` |
| P3-512 | `worker/agent.py` reporting paths | `test(sdk): cover worker reporting paths` |
| P3-513 | CLI branches | `test(sdk): cover CLI command branches` |
| P3-514 | Enforce Python coverage in CI | `ci: enforce Python coverage gates` |

Gate: per-package/per-module report; no single total hides a weak package.

## Phase 6 - Close P3

| Ticket | Task | Commit |
|---|---|---|
| P3-601 | Tick completed lint gate | `docs(plan): check off completed lint gate` |
| P3-602 | Tick all P3 items | `docs(plan): check off P3 operational reliability` |
| P3-603 | Testing/coverage/chaos commands | `docs(testing): document coverage and chaos gates` |
| P3-604 | Changelog | `docs: record operational reliability additions` |

## Final verification

- `go test -race ./...`, `go vet ./...`, `golangci-lint run`
- `ruff check`, `ruff format --check`, `mypy --strict`, `pytest`
- `make test-e2e`, Docker smoke test, monitoring overlay smoke test
