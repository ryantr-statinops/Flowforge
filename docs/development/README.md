# Flowforge Developer Portal

Welcome to the internal developer and contributor guide for **Flowforge**. This portal contains the necessary guides, technical conventions, and workflows for engineering, testing, debugging, and maintaining the core Go coordinator and Python SDK.

---

## 5-Minute Developer Quickstart

To verify your local development environment and run your first unit tests:

```bash
# 1. Clone the repository
git clone git@github.com:ryantr-statinops/Flowforge.git
cd Flowforge

# 2. Verify Go toolchain (requires Go 1.26+)
go version
go test -v ./...

# 3. Setup Python virtual environment (requires Python 3.12+)
python3 -m venv .venv
source .venv/bin/activate
pip install -e "./sdk/python[dev]"
pytest sdk/python/
```

---

## Development Guides Index

| Document | Title | Purpose |
|---|---|---|
| [**setup.md**](setup.md) | Development Environment | Toolchain requirements (Go, Python, `protoc`), linters, and local database setup. |
| [**testing.md**](testing.md) | Testing & Benchmarks | Instructions for executing unit tests, race detection (`-race`), integration tests, and 100K node benchmarks. |
| [**code-style.md**](code-style.md) | Code Style & Conventions | Formatting rules, lint configurations, Conventional Commits, and branch workflows. |
| [**architecture.md**](architecture.md) | Internal Code Architecture | Deep dive into codebase organization, module boundaries, call graphs, and concurrency locks. |
| [**release.md**](release.md) | Release & Versioning | Semantic versioning standards, release checklist, binary packaging, and PyPI wheel distribution. |
| [**debugging.md**](debugging.md) | Debugging & Profiling | Structured logging, `pprof` CPU/memory profiling, Delve debugging, and lineage error reproduction. |
| [**observability.md**](observability.md) | Observability | Prometheus metrics reference, optional Grafana/Prometheus monitoring overlay, and smoke test. |
| [**docs-writing.md**](docs-writing.md) | Documentation Authoring | Writing standards, Draw.io diagrams, SVG Dark/Light theming, and static site publication. |

---

## Common Development Commands

| Command | Purpose | Target Subsystem |
|---|---|---|
| `go test -v -race ./...` | Run Go test suite with data race detector | Go Coordinator (`engine/`) |
| `go test -bench=. -benchmem ./...` | Execute micro-benchmarks on graph traversal | Graph Engine |
| `golangci-lint run --strict` | Run static analysis and strict lint checks | Go Core |
| `pytest sdk/python/tests/` | Run Python SDK unit and runner tests | Python SDK (`sdk/`) |
| `ruff check . && ruff format --check .` | Verify Python formatting and style | Python SDK |
| `mypy --strict sdk/python/` | Strict static type checking for Python | Python SDK |
