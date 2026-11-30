# Flowforge AI Agent & Engineering Guidelines

This document provides essential architectural constraints and conventions for AI assistants and contributors writing code in Flowforge.

## Core Tenets

1. **Sub-10ms Latency Target**: Every dispatch decision must complete in sub-millisecond in-memory time.
2. **Zero Unnecessary Heap Allocations**: Hot scheduling loops in Go (`engine/internal/graph`) must minimize allocations and avoid reflection.
3. **Strict Conventional Commits**: All commits must follow `feat:`, `fix:`, `docs:`, `test:`, `chore:`, `refactor:`, or `perf:`.
4. **No Emojis or Icons**: Do not introduce emojis or decorative unicode icons into code, commit messages, or documentation headings.

## Code Conventions

### Go Engine (`engine/`)
- Go version: 1.23+.
- Standard library first: Keep external dependencies minimal.
- Concurrency: Protect mutable graph state with granular `sync.RWMutex`.
- Linting: Code must pass `golangci-lint` without warnings.
- Errors: Use wrapped errors with `fmt.Errorf("context: %w", err)`.

### Python SDK (`sdk/python/`)
- Python version: 3.12+.
- Type hints: All public functions and classes must have complete type annotations.
- Linting and Formatting: Code must satisfy `ruff check` and `ruff format`.
- Strict typing: Must pass `mypy --strict`.

### Architecture Boundaries
- Do not mix execution logic: The Go Engine is the scheduler and control plane; Python is the client SDK and execution worker.
- Communication between Engine and Workers is strictly via gRPC contract defined in `proto/`.
