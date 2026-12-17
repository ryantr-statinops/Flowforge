# Showcase Demo: BTC-USD Daily Research Pipeline

A five-minute, offline, reproducible tour of the Flowforge local runner:

- content-addressed Merkle caching,
- partial cache invalidation when one parameter changes,
- partition backfill,
- a fail-fast quality gate,
- Merkle lineage export.

No Docker, network access, or API keys are required.

---

## Quick Start

```bash
make demo
```

The command runs `run_demo.py` through the SDK environment and prints five acts with timings.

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
| `compute_features` | Daily return, short/long SMA, 20-day volatility | Yes |
| `run_backtest` | Long when short SMA leads long SMA, flat otherwise; fees applied per trade | Yes |
| `validate_backtest` | Quality gate: minimum trades and bounded drawdown | No, gates always execute |
| `write_partition_artifact` | Atomically overwrite one JSON document per partition | No, always executes |

The workflow is defined in [`pipeline.py`](pipeline.py) as `btc_research_pipeline`.

## Incremental Runs and Idempotency

- A partition is a `Partition(business_date=...)` key. The workflow extracts the date and keeps the trailing 30-day window ending on it.
- `write_partition_artifact` writes `.demo/partitions/<key>.json` through a temporary file and `os.replace`, so a rerun replaces the partition document instead of appending a second copy.
- The writer is deliberately uncached: even when upstream tasks are Merkle cache hits, the artifact is rewritten deterministically.
- Merkle cache keys combine the task AST hash, task parameters, and upstream hashes. Changing one parameter invalidates only the affected subgraph; unchanged upstream tasks still hit.

---

## What the Demo Shows

1. **Cold run** with an empty cache: every cacheable task executes.
2. **Warm run** with identical parameters: all cacheable tasks are skipped and the run is roughly two orders of magnitude faster.
3. **Partial invalidation**: changing `short_window` keeps `ingest_ohlcv` and `clean_ohlcv` cached while `compute_features` and everything downstream recompute.
4. **Backfill**: three `Partition(business_date=..., ticker="BTC-USD")` keys execute in sequence against the same runner.
5. **Quality gate failure**: `min_trades=100` raises `QualityGateError` and halts the pipeline without retrying.

At the end the runner prints the Merkle lineage tree and writes `.demo/lineage.json`.

---

## Sample Output

```text
Flowforge showcase demo: BTC-USD daily research pipeline
dataset: examples/showcase_demo/data/btc_usd_daily_2024.csv

[1/5] Cold run (empty cache)
      cache hits: 0  elapsed: 2.49 ms
      metrics: return=52.38% sharpe=1.004 drawdown=-36.94% trades=14

[2/5] Warm run (identical parameters)
      cache hits: 4  elapsed: 0.02 ms  speedup: 106.7x
      metrics: return=52.38% sharpe=1.004 drawdown=-36.94% trades=14  (quality gates always execute)

[3/5] Partial invalidation (short_window 10 -> 15)
      cache hits: ['clean_ohlcv', 'ingest_ohlcv']  elapsed: 1.55 ms

[4/5] Backfill three partitions
      business_date=2024-01-01|ticker=BTC-USD: hits=4 ...

[5/5] Quality gate failure (min_trades=100)
      QualityGateError: Backtest must trade enough and keep drawdown bounded

Merkle lineage
      ingest_ohlcv         132a7ce6c16b
      clean_ohlcv          2e69a1e86c4f <- ingest_ohlcv
      compute_features     1acbfa62a0b6 <- clean_ohlcv
      run_backtest         d947ec4821a7 <- compute_features
      validate_backtest    ad931c4baa88 <- run_backtest
```

Timings vary by machine; cache hit counts and metrics are deterministic.

---

## Lineage Manifest

`.demo/lineage.json` records the workflow name, partition key, and every task with its dependencies and Merkle hash:

```json
{
  "workflow": "btc_research_demo",
  "partition_key": null,
  "tasks": [
    {
      "task_id": "ingest_ohlcv",
      "dependencies": [],
      "merkle_hash": "132a7ce6c16b..."
    }
  ]
}
```

The `.demo/` directory is gitignored.

---

## Tests

```bash
cd sdk/python
uv run pytest tests/test_showcase_demo.py
```

Coverage includes snapshot ingestion, cleaning edge cases, deterministic metrics, and the failing quality gate. CI also smoke-tests `make demo`.
