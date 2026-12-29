# Content-Addressed Merkle Caching for Data Pipelines

Re-running an entire data pipeline because one downstream parameter or quality gate changed wastes compute and slows iteration. Flowforge borrows Bazel's content-addressed build model and applies it to Python data workflows.

## How the Cache Key Is Computed

In Flowforge (`sdk/python/` and `engine/internal/cache`), every `@task(cache=True)` node derives a deterministic Merkle hash from three inputs:

1. **Normalized Python AST:** Comments, whitespace, and formatting changes do not invalidate the cache; only semantic code changes in the task function alter the AST hash.
2. **Task Parameters:** Serialized arguments passed to the task for the current run or `Partition`.
3. **Upstream Artifact Hashes:** The Merkle hashes of all upstream dependencies.

If any upstream task changes, its new hash cascades downstream automatically—invalidating only the affected branch of the DAG while leaving sibling branches cached.

## Warm-Run Behavior

When a workflow is submitted:

- The coordinator checks `MerkleCache` before assigning a lease to a worker.
- On a cache hit, the task transitions to `COMPLETED` without spawning a worker subprocess or executing Python code, and the cached artifact reference is reused.
- On a 50-task sequential micro-benchmark (`FLOWFORGE_BENCH_ITERATIONS=20`), clearing the cache yields **74.11 ms p50**, while a warm 100% cache hit run drops to **57.35 ms p50** (dominated by HTTP submit/poll and WAL persistence rather than worker execution). On compute-heavy pipelines like the BTC-USD `make demo` workflow, warm runs skip ingestion, feature engineering, and backtesting completely.

## Trade-Offs

Content-addressed caching assumes tasks are deterministic functions of their code, parameters, and declared upstream inputs. Tasks that read mutable external state without encoding it in parameters (such as a `Partition` `business_date`) must explicitly set `cache=False` to avoid stale hits.
