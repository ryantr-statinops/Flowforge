# Code Style & Engineering Conventions

Flowforge is a high-performance distributed systems project. To maintain long-term code quality, predictability, and runtime efficiency, all contributors must adhere strictly to these conventions.

---

## 1. Go Engineering Conventions

### 1.1 Formatting & Naming
* Always format code using `gofmt -s -w .`.
* **Variable & Struct Naming:** Use `MixedCaps` or `mixedCaps`. Never use snake_case or screaming caps.
* **Acronyms:** Keep acronyms uniformly capitalized (`NodeID`, `JSONSpec`, `DAGGraph`, `LeaseTTL`, `HTTPClient`).
* **Receiver Names:** Keep receiver names short and consistent across methods (e.g., `func (g *Graph) ...`, not `func (graph *Graph) ...`).

### 1.2 Zero-Allocation Hot Paths
Flowforge's reactive scheduler executes within the sub-millisecond range. In critical path code:
* **Pre-allocate slices and maps** with capacity when the size is known:
  ```go
  // Good: Pre-allocated capacity avoids multiple re-allocations
  order := make([]NodeID, 0, len(g.Nodes))
  inDegree := make(map[NodeID]int, len(g.Nodes))

  // Avoid: Dynamic slice growth on hot loops
  var order []NodeID
  ```
* **Avoid unnecessary interface boxing:** Use concrete struct pointers on scheduling loops.
* **Reuse struct allocations:** Pool temporary buffers where appropriate.

### 1.3 Error Handling & Sentinel Errors
* Never ignore errors (`_ = ...` is prohibited unless explicitly justified with a comment).
* Wrap context into errors using `fmt.Errorf("validating task %s: %w", taskID, err)`.
* Define clear sentinel errors for expected domain failures:
  ```go
  var (
      ErrCycleDetected     = errors.New("graph contains circular dependencies")
      ErrNodeNotFound      = errors.New("referenced node not found in graph")
      ErrLeaseExpired      = errors.New("task lease has expired")
  )
  ```

---

## 2. Python SDK Conventions

### 2.1 Formatting & Linting
* Flowforge uses **Ruff** for linting and formatting (line length: 88 characters).
  ```bash
  ruff check --fix .
  ruff format .
  ```

### 2.2 Strict Type Annotations
* All functions, classes, and public methods must include 100% type hints:
  ```python
  from typing import Any, Callable, Dict, List, Optional

  def task(
      name: Optional[str] = None,
      resources: Optional[Dict[str, Any]] = None,
      cache: bool = True,
      retries: int = 3,
  ) -> Callable[[Callable[..., Any]], TaskDefinition]: ...
  ```
* All code must pass `mypy --strict sdk/python/flowforge/` with zero warnings.

### 2.3 Documentation Strings
* Use Google-style docstrings for public SDK APIs, explaining parameter semantics, return values, and potential exceptions.

---

## 3. Git Commit Conventions (Conventional Commits)

All commit messages must follow the [Conventional Commits](https://www.conventionalcommits.org/) specification:

```text
<type>(<scope>): <short imperative summary>

[optional detailed body explaining context and rationale]

[optional footer referencing issue numbers: Closes #123]
```

### Commit Types
* `feat`: A new feature or user-facing functionality (e.g., `feat(scheduler): implement critical path ranking`).
* `fix`: A bug fix (e.g., `fix(cycle): resolve cycle path truncation on 2-node cycles`).
* `docs`: Documentation updates or additions (e.g., `docs(dev): add code-style conventions`).
* `test`: Adding missing tests or correcting existing tests.
* `refactor`: A code change that neither fixes a bug nor adds a feature.
* `perf`: A code change that improves execution speed or reduces allocations.
* `chore`: Maintenance tasks, dependencies, CI workflows, or lint configurations.

---

## 4. Branching & Pull Request Workflow

Flowforge follows a standard Git feature branch workflow:

1. **`main`:** Production-ready, fully tested, and releasable code.
2. **`dev`:** Active development integration branch.
3. **Feature Branches:** Branch off `dev` using the format:
   * `feat/<feature-name>` (e.g., `feat/kahn-topological-sort`)
   * `fix/<bug-description>` (e.g., `fix/lease-ttl-overflow`)
   * `docs/<doc-subject>` (e.g., `docs/add-adr-records`)
4. **Pull Requests:**
   * PRs must target `dev` (or `main` for hotfixes).
   * All CI checks (linting, tests, benchmarks) must be passing.
   * At least one code review approval is required before merging.
