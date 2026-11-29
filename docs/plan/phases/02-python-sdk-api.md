# Phase 02: Python SDK & Control Plane API

## 1. Objectives & Scope

The objective of **Phase 02** is to establish developer ergonomics and the workflow submission protocol:
1. Provide an intuitive, idiomatic Python SDK (`flowforge`) using `@task` and `@workflow` decorators.
2. Implement an AST code normalizer that parses function bytecodes and strips non-functional variance (comments, docstrings).
3. Implement an in-process local runner allowing users to execute and debug workflows in `pytest` with zero external daemons.
4. Build the Go HTTP Ingestion Server to receive, validate against the JSON Schema, and reconstruct the graph using the Phase 01 engine.

---

## 2. File Tree & Component Deliverables

```text
sdk/python/
└── flowforge/
    ├── __init__.py
    ├── task.py               # @task decorator and TaskDefinition class
    ├── workflow.py           # @workflow decorator and DAG compilation engine
    ├── ast_hasher.py         # Function AST parser and bytecode normalizer
    ├── serializer.py         # JSON schema serializer matching specs/04
    ├── local_runner.py       # In-process execution runner for local unit tests
    └── client.py             # HTTP client for submitting workflows to Go Coordinator

engine/
├── cmd/
│   └── coordinator/
│       └── main.go           # HTTP REST entrypoint for workflow submission
└── internal/
    └── api/
        ├── handler.go        # HTTP request handlers (/v1/workflows)
        ├── validator.go      # JSON schema validation and graph builder adapter
        └── response.go       # Standard error and success JSON responses
```

---

## 3. Granular Task Checklist

- [ ] **Task 2.1: Python SDK Task & Workflow Decorators (`task.py`, `workflow.py`)**
  - [ ] Implement `@task(name, resources, cache, retries, timeout)` decorator.
  - [ ] Implement `@workflow(name, concurrency_limit)` decorator.
  - [ ] Support implicit dependency tracking via function return value passing.

- [ ] **Task 2.2: AST Code Normalizer & Hasher (`ast_hasher.py`)**
  - [ ] Parse target task function via `inspect.getsource()` and `ast.parse()`.
  - [ ] Strip comments, docstrings, and extraneous whitespace.
  - [ ] Generate deterministic SHA-256 hash of normalized AST bytecode.

- [ ] **Task 2.3: In-Process Local Runner (`local_runner.py`)**
  - [ ] Implement pure-Python topological execution runner.
  - [ ] Allow workflows to execute directly within standard `pytest` test suites without external services.

- [ ] **Task 2.4: JSON Schema Serialization (`serializer.py`)**
  - [ ] Compile Python DAG object into canonical JSON matching `docs/specs/04-data-model-and-schema.md`.

- [ ] **Task 2.5: Go Coordinator Ingestion API (`handler.go`, `validator.go`)**
  - [ ] Implement HTTP server (`POST /v1/workflows`, `GET /v1/workflows/{id}`).
  - [ ] Validate JSON schema against payload.
  - [ ] Reconstruct `graph.Graph` from JSON tasks and validate via Phase 01 `TopologicalSort()`.
  - [ ] Return descriptive HTTP 400 with cycle trace if a cycle exists.

---

## 4. Test Matrix & Edge Cases

| Test Case Name | Component | Expected Outcome |
|---|---|---|
| `test_decorator_dependency_inference` | Python SDK | Parent-child edges correctly recorded in DAG object |
| `test_ast_hasher_ignores_comments` | Python SDK | Modifying a docstring leaves the code AST hash unchanged |
| `test_local_runner_linear_execution` | Python SDK | Tasks execute in valid topological sequence and return outputs |
| `test_go_api_rejects_cyclic_workflow`| Go Ingestion | HTTP 400 Bad Request returned with diagnostic cycle path |
| `test_go_api_accepts_valid_dag` | Go Ingestion | HTTP 201 Created returned with generated `workflow_id` |

---

## 5. Definition of Done (DoD)

1. Python SDK package installable locally via `pip install -e ./sdk/python`.
2. Python test suite passes with `pytest` and achieves 100% type safety with `mypy --strict`.
3. Go HTTP server successfully starts and validates submitted DAG JSON payloads.
4. Cyclic workflows are rejected synchronously with exact cycle path traces.
