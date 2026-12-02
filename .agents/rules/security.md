# Security, Sandbox & Verification Integrity Rules

These rules apply unconditionally to all agents and contributors modifying Flowforge.

## 1. Secrets & Configuration Hygiene

- Never commit `.env`, API tokens, private keys, TLS certificates, or live database credentials.
- Use `configs/flowforge.example.yaml` and environment variables (`FLOWFORGE_DB_DSN`, `FLOWFORGE_AUTH_TOKEN`) for sensitive configuration.
- Local development SQLite files (`*.db`, `*.db-wal`, `*.db-shm`) must remain untracked.

## 2. Worker Sandbox & Input Validation

- Python Worker task execution must run in isolated subprocess sandboxes (`executor.py`), never via `eval()` or unrestricted `exec()` inside the coordinator process.
- All incoming DAG JSON payloads must pass schema validation, topological verification, and cycle detection before entering the reactive scheduler.
- Canonical Merkle hash inputs (`Code AST`, `Params`, `Env`, `Upstream Artifacts`) must use deterministic serialization (`orjson` with `OPT_SORT_KEYS`) to prevent cache poisoning.

## 3. Verification Gate Integrity

- Never bypass, disable, or weaken `go test -race`, `golangci-lint`, `ruff`, or `mypy --strict` checks to force a green build.
- Do not relax 100K-node benchmark thresholds (`< 250ms`) or dispatch latency targets (`< 10ms`) without an explicit ADR update in `docs/specs/06-decisions-and-tradeoffs.md`.
