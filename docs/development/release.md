# Release Lifecycle & Versioning Process

This document defines the release cadence, versioning principles, binary packaging procedures, and publication checklists for **Flowforge**.

---

## 1. Versioning Policy (SemVer 2.0.0)

Flowforge adheres strictly to [Semantic Versioning 2.0.0](https://semver.org/):

$$\text{v}\langle\text{MAJOR}\rangle.\langle\text{MINOR}\rangle.\langle\text{PATCH}\rangle$$

* **MAJOR:** Incompatible API breaks, significant alterations to the DAG JSON specification, or breaking changes in the gRPC protocol.
* **MINOR:** Backward-compatible new features (e.g., a new scheduling algorithm, additional storage driver, or new Python task decorator parameters).
* **PATCH:** Backward-compatible bug fixes, performance optimizations, or documentation corrections.

---

## 2. Pre-Release Verification Checklist

Before tagging any release, the release engineer must verify that all quality gates pass on a clean working tree:

- [ ] Working tree is clean: `git status` shows no unstaged or untracked files.
- [ ] Go formatting and strict linting pass: `gofmt -s -l .` and `golangci-lint run --strict`.
- [ ] Go test suite passes with zero race conditions: `go test -v -race ./...`.
- [ ] Micro-benchmarks satisfy latency thresholds: `go test -bench=. -benchmem ./internal/graph/...`.
- [ ] Python test suite passes with full type checking: `pytest sdk/python/` and `mypy --strict sdk/python/flowforge/`.
- [ ] Documentation cross-references are valid and up to date.

---

## 3. Release Step-by-Step Procedure

### 3.1 Step 1: Bump Version Numbers
Update the version string across both the Python SDK and Go Coordinator:
* **Python SDK:** Update `version` in `sdk/python/pyproject.toml` and `sdk/python/flowforge/__init__.py`.
* **Go Coordinator:** Update `Version` constant in `engine/cmd/coordinator/main.go`.

### 3.2 Step 2: Update Changelog
Append the release summary, new features, bug fixes, and contributor acknowledgments to `CHANGELOG.md`:

```markdown
## [v1.0.0] - 2026-11-30
### Added
- Pure DSA graph core with Kahn's topological sort and 3-color DFS cycle detection.
- Reactive in-memory scheduler with sub-10ms task dispatch over gRPC.
- Content-addressed Merkle DAG caching engine.
### Fixed
- Fixed cycle path truncation for 2-node mutual recursion.
```

### 3.3 Step 3: Git Tagging
Commit the version bump and create a signed, annotated Git tag:

```bash
git add pyproject.toml sdk/python/flowforge/__init__.py engine/cmd/coordinator/main.go CHANGELOG.md
git commit -m "chore(release): prepare release v1.0.0"
git tag -a v1.0.0 -m "Release v1.0.0"
git push origin main --tags
```

---

## 4. Build & Distribution Artifacts

### 4.1 Go Coordinator Multi-Architecture Binaries
Compile standalone, statically linked Go binaries for target platforms:

```bash
# Build for Linux x86_64
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags="-s -w -X main.Version=v1.0.0" \
  -o dist/flowforge-coordinator-linux-amd64 ./engine/cmd/coordinator

# Build for Linux ARM64
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -ldflags="-s -w -X main.Version=v1.0.0" \
  -o dist/flowforge-coordinator-linux-arm64 ./engine/cmd/coordinator

# Build for macOS Apple Silicon
GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 go build -ldflags="-s -w -X main.Version=v1.0.0" \
  -o dist/flowforge-coordinator-darwin-arm64 ./engine/cmd/coordinator
```

### 4.2 Python SDK Distribution (Wheel & Source)
Build the Python wheel and source distribution archives:

```bash
cd sdk/python
python3 -m build

# Output generated in sdk/python/dist/
# - flowforge-1.0.0-py3-none-any.whl
# - flowforge-1.0.0.tar.gz

# Verify package metadata
twine check dist/*
```

---

## 5. GitHub Release Creation

1. Navigate to `https://github.com/ryantr-statinops/Flowforge/releases/new`.
2. Select tag `v1.0.0`.
3. Paste the relevant section from `CHANGELOG.md`.
4. Attach the compiled coordinator binary tarballs and checksums (`sha256sum dist/* > checksums.txt`).
5. Publish release.
