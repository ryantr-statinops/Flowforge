# 04 - Smart Caching & Lineage Model

## 1. Introduction: Merkle DAGs for Data & Quant Research

In data science and quantitative research, iteration cycles are dominated by repetitive runs with minor code or hyperparameter modifications:
* An engineer tunes a factor calculation window or modifies a plotting script.
* In traditional orchestrators (Airflow/Dagster), either the entire pipeline must re-run from scratch, or developers must manually write fragile caching logic inside their task scripts.

Flowforge introduces native, engine-level **Content-Addressed Smart Caching** inspired by modern build systems like **Bazel, Nix, and Git**. 

Every task execution node forms a **Merkle Tree node**. If a node's code, parameters, environment, and upstream inputs remain unchanged, Flowforge skips execution entirely, returning previously generated artifacts in sub-milliseconds.

---

## 2. Task Content Hash Formulation

A task's execution hash ($\mathcal{H}_{\text{task}}$) is mathematically determined by a deterministic cryptographic SHA-256 digest over four distinct components:

$$\mathcal{H}_{\text{task}} = \text{SHA256} \left( \mathcal{H}_{\text{code}} \parallel \mathcal{H}_{\text{params}} \parallel \mathcal{H}_{\text{env}} \parallel \sum_{p \in \text{Parents}} \mathcal{H}_{\text{artifact}}(p) \right)$$

```
+--------------------------------------------------------------+
|                    Task Merkle Hash Vector                   |
+--------------------------------------------------------------+
| 1. Code AST Hash:      SHA256(Normalized Function Bytecode)  |
| 2. Parameter Hash:     SHA256(Canonical Sorted JSON Params)  |
| 3. Environment Hash:   SHA256(Docker Digest or Pkg Versions) |
| 4. Upstream Artifacts: Sorted SHA256 Hashes of Parent Outputs |
+--------------------------------------------------------------+
                               |
                               v
                       [ SHA-256 Engine ]
                               |
                               v
             Task Execution Hash: e3b0c44298fc1c14...
```

### Component Details
1. **$\mathcal{H}_{\text{code}}$ (Normalized Code AST):**
   * The Python SDK parses the target task function's Abstract Syntax Tree (AST), stripping non-functional changes (comments, docstrings, variable renaming if local).
   * Ensures that updating a comment or fixing a typo in documentation does not invalidate an expensive 2-hour backtest computation.
2. **$\mathcal{H}_{\text{params}}$ (Canonical Parameters):**
   * Serialized into canonical JSON with alphabetically sorted keys and float precision formatting.
3. **$\mathcal{H}_{\text{env}}$ (Environment Manifest):**
   * SHA-256 digest of the worker runtime environment (Python version + locked `requirements.txt` / Docker image SHA).
4. **$\mathcal{H}_{\text{artifact}}$ (Upstream Merkle Dependencies):**
   * The content hashes of all output artifacts produced by direct parent tasks.
   * If any upstream task produces a different output, the downstream hash changes automatically, cascading cache invalidation strictly to affected branches.

---

## 3. Zero-Compute Cache Evaluation Protocol

During workflow scheduling, cache evaluation occurs seamlessly in the Go Coordinator prior to worker dispatch:

```
                  [ Task Becomes Ready ]
                            |
                            v
              [ Calculate Task Merkle Hash ]
                            |
                            v
       [ Query Persistent Cache Index (DB / In-Memory) ]
                         /     \
                        /       \
             (Cache Hit)         (Cache Miss)
                    /             \
                   v               v
    +-----------------------+     +-----------------------+
    | Mark Status: CACHED   |     | Enqueue to Max-Heap   |
    | Fetch Artifact Pointer|     | Lease to Worker via   |
    | Decrement Dependents  |     | gRPC Stream           |
    +-----------------------+     +-----------------------+
```

* **Latency:** Cache hits resolve in $< 1\text{ms}$ in-memory, immediately triggering downstream dependency resolution without waking up worker processes.

---

## 4. Artifact Lineage Tracking & Provenance

Flowforge automatically records a tamper-evident audit log of all data flows. Every execution records a provenance record in the database:

### Lineage Record Schema
```json
{
  "lineage_id": "lin_88f921ab04",
  "workflow_id": "wf_quant_backtest_20261128_01",
  "task_id": "compute_volatility_factors",
  "merkle_hash": "a1b2c3d4e5f6789012345678abcdef1234567890abcdef1234567890abcdef12",
  "git_commit": "e81f82c",
  "execution_mode": "COMPUTED",
  "executed_by_worker": "worker-node-03",
  "duration_ms": 4821,
  "inputs": [
    {
      "name": "raw_trades",
      "source_task": "fetch_ohlcv_binance",
      "artifact_hash": "9f83c12...4a",
      "uri": "s3://flowforge-artifacts/raw/trades_20261128.parquet"
    }
  ],
  "outputs": [
    {
      "name": "volatility_metrics",
      "artifact_hash": "7b12d89...99",
      "uri": "s3://flowforge-artifacts/factors/vol_20261128.parquet",
      "size_bytes": 14285920
    }
  ],
  "created_at": "2026-11-28T10:47:00Z"
}
```

### Reproducibility Guarantee
Given a `lineage_id`, an engineer can run:
```bash
flowforge replay --lineage lin_88f921ab04 --inspect
```
The CLI displays the exact code commit, parameters, input datasets, and outputs, guaranteeing complete scientific reproducibility for financial auditing and ML research.

---

## 5. Storage Backend & Invalidation Policies

Flowforge supports a two-layer artifact caching architecture:

1. **Local NVMe Cache (Worker Tier):** Workers cache frequently accessed upstream artifacts locally on high-speed NVMe drives, avoiding repeated network downloads across tasks running on the same host.
2. **Shared Object Store (Cluster Tier):** Central repository using MinIO (S3-compatible) or network file systems (NFS) for cross-node artifact sharing.
3. **Eviction Policy:**
   * Least Recently Used (LRU) eviction when storage thresholds are reached.
   * Configurable TTL per workflow (e.g., retain raw data artifacts for 7 days; retain final backtest reports indefinitely).
