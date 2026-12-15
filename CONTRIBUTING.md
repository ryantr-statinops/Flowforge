# Contributing to Flowforge

Thanks for contributing. This guide covers the local toolchain, quality gates, and commit conventions used in this repository.

---

## 1. Prerequisites

| Tool | Version | Purpose |
|---|---|---|
| Go | 1.26+ | Control plane engine |
| Python | 3.12+ | SDK and worker |
| uv | latest | Python dependency management |
| protoc | 3.x | gRPC contract generation |
| Docker + Compose | latest | Full-stack local environment |

---

## 2. Setup

```bash
git clone git@github.com:ryantr-statinops/Flowforge.git
cd Flowforge
make setup
make build
```

`make setup` installs Python dependencies through `uv sync --extra dev`. The Go module lives in `engine/` and has no external toolchain beyond the standard Go distribution.

---

## 3. Daily Commands

```bash
make help        # List every target
make proto       # Regenerate Go and Python gRPC bindings
make lint        # golangci-lint + ruff
make test        # Go tests + pytest
make test-race   # Go tests with the race detector
make test-bench  # Go micro-benchmarks
make test-e2e    # Build the engine and run distributed E2E tests
make docker-up   # Start PostgreSQL, engine, and worker
make docker-down # Stop the stack
```

---

## 4. Quality Gates

A change is ready for review only when all of the following pass locally:

- `gofmt -l .` returns no files.
- `golangci-lint run` reports zero issues.
- `go test -race ./...` passes.
- `ruff check` and `ruff format --check` pass.
- `mypy --strict` passes for the SDK.
- `pytest` passes.
- Documentation links still resolve when docs are touched.

The benchmark suite must not regress beyond the thresholds documented in `docs/plan/roadmap.md`.

---

## 5. Commit Conventions

This repository uses [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<scope>): <summary>
```

Allowed types: `feat`, `fix`, `perf`, `test`, `docs`, `chore`, `refactor`, `ci`.

Examples:

```
feat(engine): support PREEMPTED task requeue
fix(sdk): close subprocess pipes on preemption
docs(plan): add showcase and career roadmap
```

Rules:

- One logical change per commit; keep unrelated work separate.
- Use imperative, lowercase summaries without a trailing period.
- Do not introduce emojis or decorative icons in code, commits, or documentation.
- Never commit generated caches, virtual environments, or local databases.

---

## 6. Pull Requests

1. Branch from `main`.
2. Open a pull request using the repository template.
3. Describe the motivation, the change, and the verification performed.
4. Keep the PR focused; large refactors should be split into reviewable commits.
5. Merge only after CI is green and review is approved.

---

## 7. Documentation

- Architecture and protocol changes require updates in `docs/specs/`.
- Developer workflow changes belong in `docs/development/`.
- Completed roadmap work is checked off in `docs/plan/`.
- Follow the documentation standards in `docs/development/docs-writing.md`.

---

## 8. Reporting Issues

Use the GitHub issue templates for bug reports and feature requests. Include the commit, toolchain versions, reproduction steps, and relevant logs with secrets redacted.
