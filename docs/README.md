# Flowforge Documentation Hub

Welcome to the comprehensive technical documentation for **Flowforge**, a zero-bloat, sub-second distributed Directed Acyclic Graph (DAG) execution engine featuring content-addressed caching.

---

## Documentation Architecture

The documentation suite is structured into two core domains:

```
docs/
├── README.md                      # [You Are Here] Central Navigation Hub
├── assets/                        # Architecture diagrams & Draw.io vector assets
│   ├── README.md                  # Asset directory overview and SVG inventory
│   ├── architecture.drawio        # High-level architecture source
│   ├── architecture-dark.svg      # Theme-aware dark architecture vector
│   ├── architecture-light.svg     # Theme-aware light architecture vector
│   ├── system-components.svg      # Subsystem component flow
│   ├── lifecycle-state-machines.svg # Workflow and task state machines
│   ├── merkle-caching-flow.svg    # Merkle hash vector and cache flow
│   ├── roadmap-phases.svg         # 5-phase execution roadmap pipeline
│   ├── sequence-callflow.svg      # E2E 17-step runtime call trace
│   └── container-network.svg      # Docker Compose network topology
│
├── specs/                         # Core System Specifications & Contracts
│   ├── README.md                  # Specifications overview and design invariants
│   ├── 01-project-overview.md     # Problem statement, scope, and comparison matrix
│   ├── 02-system-architecture.md  # 3-tier architecture, protocols, and state machines
│   ├── 03-dsa-and-scheduling.md   # Pure DSA graph algorithms and critical path
│   ├── 04-data-model-and-schema.md# Database entities, state transitions, and JSON spec
│   ├── 05-caching-and-lineage.md  # Merkle DAG hashing, zero-compute caching, and audit
│   └── 06-decisions-and-tradeoffs.md # Architecture Decision Records (ADRs)
│
├── plan/                          # Implementation Roadmap & Engineering Phases
│   ├── README.md                  # Planning governance and execution methodology
│   ├── roadmap.md                 # 5-Phase overall roadmap and timeline
│   ├── showcase/                  # Showcase and career roadmap for public portfolio
│   │   └── README.md              # Release, demo, data depth, reliability, storytelling
│   └── phases/                    # Detailed phase worklogs and Definition of Done
│       ├── README.md              # Phase execution standards and test matrices
│       ├── 01-graph-core-dsa.md   # Phase 01: Go Graph package and 100K benchmarks
│       ├── 02-python-sdk-api.md   # Phase 02: Python decorators and Ingestion API
│       ├── 03-distributed-workers.md # Phase 03: gRPC leasing and worker daemon
│       ├── 04-caching-persistence.md # Phase 04: Merkle cache and database persistence
│       └── 05-quant-flagship-demo.md # Phase 05: Quant research pipeline demo
│
└── development/                   # Internal Engineering & Contributor Portal
    ├── index.md                   # Developer portal overview & quickstart
    ├── setup.md                   # Toolchain setup (Go 1.26+, Python 3.12+, protoc)
    ├── testing.md                 # Testing hierarchy, benchmarks, and coverage
    ├── code-style.md              # Go/Python conventions, linting, and commits
    ├── architecture.md            # Codebase package map, call flows, and locks
    ├── release.md                 # Semantic versioning, packaging, and releases
    ├── debugging.md               # Logging, pprof profiling, Delve, and replay
    └── docs-writing.md            # Documentation standards and Draw.io guidelines
```

---

## Recommended Reading Paths

### Path A: For Architects & Systems Engineers
Understand how Flowforge achieves sub-10ms scheduling latency and single-binary efficiency:
1. [01 - Project Overview](specs/01-project-overview.md): The scheduling latency penalty of Airflow/Dagster and Flowforge's value proposition.
2. [02 - System Architecture](specs/02-system-architecture.md): 3-tier decoupling, gRPC bidirectional streaming, and lease lifecycle.
3. [03 - DSA & Scheduling](specs/03-dsa-and-scheduling.md): In-memory graph algorithms, Kahn's algorithm, and dynamic critical path analysis.
4. [06 - Decisions & Trade-offs](specs/06-decisions-and-tradeoffs.md): Why we chose in-memory reactive indegrees, single-binary Go, and PostgreSQL-backed leasing.

### Path B: For Quant Researchers & Data Engineers
Learn how workflows are authored, executed, and deterministically reproduced:
1. [01 - Project Overview](specs/01-project-overview.md): Target personas and ideal research workloads.
2. [04 - Data Model & Schema](specs/04-data-model-and-schema.md): Task and workflow definitions, JSON specifications, and lifecycle states.
3. [05 - Caching & Lineage](specs/05-caching-and-lineage.md): How code, parameter, and artifact hashing prevent redundant computations.

### Path C: For Contributors & Developers
Build, test, debug, and implement core engine milestones:
1. [Developer Portal](development/index.md): Local environment setup, test suites, and conventions.
2. [Plan Overview](plan/README.md): Engineering principles, code conventions, and testing standards.
3. [Roadmap](plan/roadmap.md): Milestone progress and release targets.
4. [Phase 01: Graph Core](plan/phases/01-graph-core-dsa.md): The starting milestone for building the pure DSA Go graph library.

---

## Subsystem Navigation Index

| Subsystem | Core Specifications | Relevant Implementation Phase |
|---|---|---|
| **Graph & Traversal Engine** | [specs/03-dsa-and-scheduling.md](specs/03-dsa-and-scheduling.md) | [Phase 01: Graph Core](plan/phases/01-graph-core-dsa.md) |
| **Python SDK & DSL** | [specs/02-system-architecture.md](specs/02-system-architecture.md), [specs/04-data-model-and-schema.md](specs/04-data-model-and-schema.md) | [Phase 02: Python SDK](plan/phases/02-python-sdk-api.md) |
| **Worker gRPC & Leasing** | [specs/02-system-architecture.md](specs/02-system-architecture.md) | [Phase 03: Distributed Workers](plan/phases/03-distributed-workers.md) |
| **Smart Caching & Merkle DAG** | [specs/05-caching-and-lineage.md](specs/05-caching-and-lineage.md) | [Phase 04: Caching & Persistence](plan/phases/04-caching-persistence.md) |
| **State Persistence & DB** | [specs/04-data-model-and-schema.md](specs/04-data-model-and-schema.md) | [Phase 04: Caching & Persistence](plan/phases/04-caching-persistence.md) |
| **Benchmark & Validation** | [specs/01-project-overview.md](specs/01-project-overview.md) | [Phase 05: Quant Flagship Demo](plan/phases/05-quant-flagship-demo.md) |
| **Developer & Contributor Guide** | [development/index.md](development/index.md), [development/setup.md](development/setup.md) | [development/testing.md](development/testing.md) |
