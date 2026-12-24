# Flowforge Specifications Suite

This directory contains the authoritative technical specifications, architectural contracts, data models, and design decisions governing **Flowforge**.

---

## Specification Documents Index

| Document | Title | Purpose |
|---|---|---|
| [**01-project-overview.md**](01-project-overview.md) | Project Overview & Scope | Defines the core scheduling bottleneck, product scope, comparison matrix, and target personas. |
| [**02-system-architecture.md**](02-system-architecture.md) | System Architecture & Protocols | Specifies the 3-tier decoupling (SDK $\to$ Coordinator $\to$ Workers), gRPC streaming, and lease lifecycle. |
| [**03-dsa-and-scheduling.md**](03-dsa-and-scheduling.md) | DSA Design & Core Algorithms | Details pure Go graph data structures, Kahn's algorithm, 3-color DFS, and Critical Path analysis. |
| [**04-data-model-and-schema.md**](04-data-model-and-schema.md) | Data Model & Schemas | Formalizes database entities, state transition invariants, and the canonical DAG JSON submission schema. |
| [**05-caching-and-lineage.md**](05-caching-and-lineage.md) | Smart Caching & Lineage | Formulates the cryptographic Merkle hash vector, zero-compute cache hits, and artifact provenance tracking. |
| [**06-decisions-and-tradeoffs.md**](06-decisions-and-tradeoffs.md) | Architecture Decision Records | Records foundational engineering choices (ADRs) and architectural trade-offs against alternatives. |

---

## Core System Invariants

Every subsystem implementation must preserve the following architectural invariants:

1. **Scheduling Reactivity ($O(1)$ Hot Path):**
   * Task completion must never trigger a global DAG re-traversal. Only immediate downstream dependents have their indegrees decremented.
   * If a dependent's indegree drops to zero, it enters the ready Priority Max-Heap in $O(\log K)$ time.
2. **Zero-Poll Dispatch:**
   * Workers never poll a database or intermediate queue. The Coordinator actively pushes tasks over persistent gRPC streams to idle workers within $< 10\text{ms}$.
3. **Single-Binary Control Plane:**
   * The Go Coordinator must run autonomously without mandatory external daemons (Redis, Celery, RabbitMQ). It relies solely on its in-memory reactive state and a zero-CGo file WAL (standalone) or PostgreSQL (cluster).
4. **Deterministic Merkle Invariance:**
   * Two identical tasks with the same AST code bytecode, canonical parameters, and upstream artifact hashes must yield the exact same Merkle hash and produce identical execution behavior.
5. **Fail-Closed Graph Validation:**
   * Any submitted DAG containing a cycle, disconnected reference, or invalid parameter must be rejected synchronously before execution begins, returning an actionable diagnostic trace.
