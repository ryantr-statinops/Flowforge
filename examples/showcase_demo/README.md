# Showcase Demo: BTC-USD Daily Research Pipeline

A five-minute, offline, reproducible tour of the Flowforge local runner:

- content-addressed Merkle caching and partial invalidation,
- partition-aware, idempotent artifact writes,
- schema, null-rate, and row-count quality gates,
- retry, timeout, and SLA policies,
- partition backfill with evidence logs,
- Merkle lineage export as text, JSON, and DOT.

No Docker, network access, or API keys are required.

---

## Quick Start

```bash
make demo
```

The command runs `run_demo.py` through the SDK environment and prints seven acts with timings.

---

## Dataset

`data/btc_usd_daily_2024.csv` contains 366 daily BTC-USD candles for 2024 fetched from the Yahoo Finance chart API. Provenance and refresh instructions live in [`data/README.md`](data/README.md).

```bash
python3 examples/showcase_demo/fetch_data.py
```

---

## Pipeline

| Task | Responsibility | Cache |
|---|---|---|
| `ingest_ohlcv` | Load the committed CSV snapshot into typed candles | Yes |
| `clean_ohlcv` | Sort, deduplicate, and drop invalid candles | Yes |
| `select_window` | Keep the trailing 30 days ending at the partition date | Yes |
| `validate_quality` | Gate: schema, null-rate, and row-count thresholds | No, gates always execute |
| `summarize_quality` | Build the quality report persisted with each partition | Yes |
| `compute_features` | Daily return, short/long SMA, 20-day volatility | Yes |
| `run_backtest` | Long when short SMA leads long SMA, flat otherwise; fees applied per trade | Yes |
| `validate_backtest` | Gate: minimum trades and bounded drawdown | No, gates always execute |
| `flaky_upstream` | Fails twice then succeeds, demonstrating retries | No |
| `slow_download` | Sleeps past its one-second timeout when enabled | No |
| `write_partition_artifact` | Atomically overwrite one JSON document per partition | No, always executes |

The workflow is defined in [`pipeline.py`](pipeline.py) as `btc_research_pipeline`.

---

## Incremental Runs and Idempotency

- A partition is a `Partition(business_date=...)` key. The workflow extracts the date and keeps the trailing 30-day window ending on it.
- `write_partition_artifact` writes `.demo/partitions/<key>.json` through a temporary file and `os.replace`, so a rerun replaces the partition document instead of appending a second copy.
- The writer is deliberately uncached: even when upstream tasks are Merkle cache hits, the artifact is rewritten deterministically.
- Merkle cache keys combine the task AST hash, task parameters, and upstream hashes. Changing one parameter invalidates only the affected subgraph.

---

## Quality Gates

`validate_quality` checks three dimensions before any feature work:

1. **Schema drift**: every expected column exists and OHLCV values are numeric.
2. **Null rate**: the fraction of missing values stays under `max_null_rate`.
3. **Row count**: the window stays within `[min_rows, max_rows]`.

`summarize_quality` records rows, columns, null rate, and the date range in the partition artifact. Gate failures raise `QualityGateError` with the assertion detail.

---

## Retry, Timeout, and SLA

- `flaky_upstream` is declared with `retries=3`; the demo resets its attempt counter and shows it succeeding on the third attempt.
- `slow_download` is declared with `timeout_seconds=1`; the demo enables it and catches `TaskTimeoutError`.
- Timeouts are enforced with `SIGALRM` on the main thread and fall back to a worker thread elsewhere. The thread fallback cannot kill the running task; this is documented in the runner.
- `sla_seconds` is carried in `WorkflowMetadata`. The demo runs once with a generous target (PASS) and once with an impossible target (BREACH).

---

## What the Demo Shows

1. **Cold run** with an empty cache.
2. **Warm run** with identical parameters: six cacheable tasks are skipped; gates and the writer still execute.
3. **Partial invalidation**: changing `short_window` keeps ingestion, cleaning, windowing, and the quality summary cached.
4. **Backfill**: three partition keys execute in sequence against the same runner.
5. **Retry and timeout**: three attempts for the flaky task, then a hard timeout.
6. **Quality gate failure**: `min_trades=100` halts the pipeline.
7. **SLA check**: one PASS and one BREACH against different targets.

At the end the runner prints the Merkle lineage tree and writes `.demo/lineage.json`.

---

## Sample Output

```text
[1/7] Cold run (empty cache)
      cache hits: 0  elapsed: 3.33 ms
      metrics: return=52.38% sharpe=1.004 drawdown=-36.94% trades=14 rows=366 null_rate=0.0

[2/7] Warm run (identical parameters)
      cache hits: 6  elapsed: 0.49 ms  speedup: 6.8x
      metrics: return=52.38% sharpe=1.004 drawdown=-36.94% trades=14 rows=366 null_rate=0.0  (quality gates always execute)

[3/7] Partial invalidation (short_window 10 -> 15)
      cache hits: ['clean_ohlcv', 'ingest_ohlcv', 'select_window', 'summarize_quality']  elapsed: 2.02 ms

[4/7] Backfill three partitions
      business_date=2024-02-01|ticker=BTC-USD: hits=2 elapsed=0.42 ms return=-0.36% sharpe=-0.162 drawdown=-2.52% trades=2 rows=30 null_rate=0.0

[5/7] Retry and timeout policies
      flaky task succeeded after 3 attempts (retries=3)
      TaskTimeoutError: task 'slow_download' timed out after 1s

[6/7] Quality gate failure (min_trades=100)
      QualityGateError: Backtest must trade enough and keep drawdown bounded: expected at least 100 trades, got 14

[7/7] SLA check
      target=1000.00 ms elapsed=0.56 ms -> PASS
      target=0.10 ms elapsed=0.46 ms -> BREACH

Merkle lineage
  ingest_ohlcv             132a7ce6c16b
  clean_ohlcv              2e69a1e86c4f <- ingest_ohlcv
  select_window            95d48ace4b13 <- clean_ohlcv
  validate_quality         aaac7772ebf7 <- select_window
  summarize_quality        3c397ec75ea2 <- validate_quality
  compute_features         6ffc7ce4820e <- validate_quality
  run_backtest             f7d77c8294b5 <- compute_features
  validate_backtest        88ace84a5ad3 <- run_backtest
  write_partition_artifact 26840f13d344 <- validate_backtest, summarize_quality
```

Timings vary by machine; cache hit counts, metrics, and lineage hashes are deterministic.

---

## Evidence Artifacts

Committed evidence under [`evidence/`](evidence/):

| File | Produced by |
|---|---|
| `backfill.log` | `flowforge backfill ... --local --parallel 2` over ten partitions |
| `lineage.json` | `run_demo.py --write-evidence` |
| `lineage.dot` | `run_demo.py --write-evidence` |
| `lineage.txt` | `run_demo.py --write-evidence` |

Regenerate the evidence:

```bash
cd examples/showcase_demo
PYTHONPATH=. uv run --project ../../sdk/python flowforge backfill pipeline:btc_research_pipeline \
  --start 2024-02-01 --end 2024-02-10 --local --parallel 2 | tee evidence/backfill.log
uv run --project ../../sdk/python python run_demo.py --write-evidence
```

---

## Lineage Export

`run_demo.py` always writes `.demo/lineage.json`. With `--write-evidence` it also writes the three committed formats. Render the DOT graph with Graphviz:

```bash
dot -Tsvg examples/showcase_demo/evidence/lineage.dot -o lineage.svg
```

---

## Delta Lake Connector

The SDK exposes optional Delta Lake helpers through the `quant` extra:

```python
from pathlib import Path

from flowforge.io import read_delta_artifact, write_delta_artifact

write_delta_artifact(arrow_table, Path("/tmp/ticks_delta"))
restored = read_delta_artifact(Path("/tmp/ticks_delta"), backend="pyarrow")
```

Both helpers raise `FlowforgeError` with an install hint when `deltalake` is missing. The connector test skips automatically when the optional dependency is unavailable.

---

## Tests

```bash
cd sdk/python
uv run pytest tests/test_showcase_demo.py tests/test_connectors.py
```

Coverage includes snapshot ingestion, cleaning edge cases, deterministic metrics, every quality gate failure mode, SLA metadata, retry behavior, timeout enforcement, and the Delta round trip. CI also smoke-tests `make demo`.
