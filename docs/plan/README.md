# Flowforge Implementation & Planning Governance

This directory outlines the phased development roadmap, engineering governance, and milestone delivery frameworks for **Flowforge**.

---

## Engineering Methodology

Flowforge adheres strictly to three development principles:

1. **Algorithms Before Abstractions:**
   * Foundational graph representations, cycle detection, topological sorting, and priority heaps must be fully implemented, rigorously unit-tested, and benchmarked before introducing networking, APIs, or database abstractions.
2. **Milestone-Driven Execution:**
   * Work is structured into five isolated, sequential phases. A phase is considered complete only when all criteria in its **Definition of Done (DoD)** are satisfied and verified through automated tests.
3. **Reproducible Performance Targets:**
   * Every major release milestone includes automated micro-benchmarks and macro-benchmarks measuring scheduling latency, memory footprint, and graph traversal throughput.

---

## Directory Organization

```
docs/plan/
├── README.md               # [You Are Here] Planning governance and methodology
├── roadmap.md              # High-level 5-Phase timeline and release targets
├── showcase/               # Showcase and career roadmap for public portfolio
│   └── README.md           # Release, demo, data depth, reliability, storytelling
└── phases/                 # Phase-by-phase execution worklogs and acceptance criteria
    ├── README.md           # Phase template, verification standards, and DoD framework
    ├── 01-graph-core-dsa.md# Sprint 1: Pure DSA graph core package
    ├── 02-python-sdk-api.md# Sprint 2: Python SDK & Go HTTP Ingestion Server
    ├── 03-distributed-workers.md # Sprint 3: gRPC streaming and distributed workers
    ├── 04-caching-persistence.md # Sprint 4: Merkle caching and database persistence
    └── 05-quant-flagship-demo.md # Sprint 5: E2E Quant pipeline & Airflow benchmarks
```

---

## Quality & Verification Gates

Before any milestone branch is merged into `main`:

| Gate | Tool / Command | Requirement |
|---|---|---|
| **Go Formatting** | `gofmt -s -w .` | 100% compliant, zero diff |
| **Go Linting** | `golangci-lint run --strict` | Zero warnings or linter errors |
| **Go Concurrency** | `go test -race -v ./...` | Zero data races detected |
| **Go Unit Coverage** | `go test -cover ./...` | Minimum 85% branch coverage on core logic |
| **Python Formatting** | `ruff format .` | 100% compliant |
| **Python Type Safety**| `mypy --strict .` | Zero type errors |
| **Benchmark Regression** | `go test -bench=. -benchmem` | 100K nodes topological sort must stay $< 250\text{ms}$ |
