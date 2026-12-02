# Flowforge Agent Customizations

This directory stores project-specific instructions, rules, skills, and execution workflows for AI coding assistants working in Flowforge.

## Directory Structure

```text
.agents/
├── README.md                    # [You Are Here] Overview and usage guide
├── rules/                       # Mandatory project constraints loaded by agents
│   └── security.md              # Secret handling, sandbox isolation, and gate integrity
├── skills/                      # Domain-specific procedures loaded on demand
│   ├── commit-workflow/         # Small-commit planning, staging, and CI verification
│   ├── docker-workflow/         # Container builds, local compose, E2E, and failover tests
│   ├── docs-sync/               # Documentation standards and Draw.io transparent SVGs
│   ├── go-graph-dsa/            # Zero-allocation Go graph core and benchmark gates
│   ├── proto-grpc-sync/         # Go and Python gRPC/Protobuf contract regeneration
│   └── python-sdk-uv/           # uv workflow and Rust-backed Python ecosystem
└── workflows/                   # Multi-step engineering procedures
    └── phase-execution.md       # End-to-end phase implementation and commit workflow
```

## Relationship to Repository Docs

* **Global Agent Guidelines**: High-level tenets and language conventions live in [`AGENTS.md`](../AGENTS.md) at the repository root.
* **System Architecture & Specs**: Authoritative design documents and ADRs live in [`docs/specs/`](../docs/specs/README.md) and [`docs/development/`](../docs/development/README.md) rather than duplicating context inside `.agents/`.

## Skill Index

| Skill | Activation Scope |
|---|---|
| [`commit-workflow`](skills/commit-workflow/SKILL.md) | All repository implementation plans, commits, pushes, and CI checks |
| [`go-graph-dsa`](skills/go-graph-dsa/SKILL.md) | `engine/internal/graph/`, `engine/internal/scheduler/` |
| [`python-sdk-uv`](skills/python-sdk-uv/SKILL.md) | `sdk/python/`, quantitative research pipelines |
| [`proto-grpc-sync`](skills/proto-grpc-sync/SKILL.md) | `proto/`, `engine/api/proto/`, gRPC stubs |
| [`docs-sync`](skills/docs-sync/SKILL.md) | `README.md`, `docs/`, `docs/assets/` |
| [`docker-workflow`](skills/docker-workflow/SKILL.md) | `Dockerfile*`, `docker-compose.yml`, `.dockerignore`, E2E stack |
