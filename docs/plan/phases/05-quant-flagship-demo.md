# Phase 05: Quant Pipeline Demo & Benchmarks

## 1. Objectives & Scope

The objective of **Phase 05** is to prove Flowforge's real-world utility and publish reproducible performance benchmarks against Apache Airflow:
1. Build an end-to-end quantitative research workflow (`examples/quant_factor_pipeline`) executing cross-asset factor calculation and backtesting across multiple workers.
2. Build an automated benchmark comparison suite measuring makespan, scheduling overhead, and resource consumption against Apache Airflow 2.10+.
3. Harden the system for open-source `v1.0.0` release with complete tutorials and quickstart guides.

---

## 2. File Tree & Component Deliverables

```text
examples/
└── quant_factor_pipeline/
    ├── pipeline.py             # Main Flowforge Python workflow definition
    ├── tasks/
    │   ├── ingest.py           # Market data ingestion (OHLCV Binance/Bybit)
    │   ├── factors.py          # Momentum, Volatility, and RSI factor computation
    │   ├── backtest.py         # Multi-asset portfolio simulation engine
    │   └── reporting.py        # Sharpe, Sortino, Drawdown analytics and PDF/HTML report
    ├── sample_data/            # Synthetic OHLCV trade datasets for testing
    └── README.md               # Step-by-step tutorial to run the pipeline

benchmarks/
└── airflow_comparison/
    ├── airflow_dag.py          # Identical workflow implemented in Apache Airflow
    ├── flowforge_workflow.py   # Flowforge workflow implementation
    ├── docker-compose.yml      # Environment running both Airflow and Flowforge
    ├── run_benchmarks.sh       # Benchmark execution script
    └── results/                # Latency graphs and benchmark summaries
```

---

## 3. Granular Task Checklist

- [x] **Task 5.1: Flagship Quantitative Research & Finance ETL Pipelines (`examples/`)**
  - [x] Implement data ingestion & IO connectors (`examples/quant_backtest/pipeline.py`, `examples/finance_etl/pipeline.py`, `io/columnar.py`, `io/database.py`).
  - [x] Implement parallel feature engineering & matrix backtesting tasks in `examples/quant_backtest/pipeline.py` *(lightweight pure-Python demo for v0.1.0)*.
  - [ ] Update `deployments/docker/Dockerfile.worker` to install OS-level `libta-lib` and sync the `quant` extra *(deferred post-v0.1.0 to keep base worker image slim)*.

- [ ] **Task 5.2: Automated Airflow Benchmark Suite (`run_benchmarks.sh`)** *(deferred post-v0.1.0; Go scheduler benchmark implemented in `engine/internal/scheduler/bench_test.go`)*
  - [ ] Implement identical 50-task and 100-task workflows in Apache Airflow and Flowforge.
  - [ ] Run benchmarks with short task durations (100ms - 2s) to isolate orchestrator scheduling latency.
  - [ ] Collect metrics: total makespan, CPU utilization, and peak RSS memory.

- [ ] **Task 5.3: Benchmark Data Collection & Reporting (`results/`)** *(deferred post-v0.1.0)*
  - [ ] Generate comparative plots: Flowforge Makespan vs Airflow Makespan.
  - [ ] Document reproducibility instructions in `benchmarks/README.md`.

- [x] **Task 5.4: Open Source Release Preparation (`v0.1.0`)**
  - [x] Review documentation, fix broken cross-references (`README.md`, `CHANGELOG.md`, `docs/plan/phases/README.md`).
  - [ ] Tag git release `v1.0.0` *(pending release tag; `v0.1.0` prepared)*.

---

## 4. Benchmark Target Matrix

| Metric | Apache Airflow (Baseline) | Flowforge Target | Expected Improvement |
|---|---|---|---|
| **Scheduling Latency per Task** | 2,000ms – 5,000ms | $< 10\text{ms}$ | **> 200x Faster** |
| **Makespan (50 sequential 100ms tasks)**| ~120 seconds | $< 6\text{ seconds}$ | **> 20x Faster** |
| **Idle Control Plane Memory** | > 2,000 MB RAM | $< 50\text{ MB RAM}$ | **> 97% Less Memory** |
| **Re-run Execution (100% Cache Hit)** | Full re-execution (~120s) | $< 50\text{ms}$ | **Instantaneous** |

---

## 5. Definition of Done (DoD)

1. The quantitative research pipeline runs end-to-end on a 3-worker cluster and generates verified backtest output artifacts.
2. The benchmark suite executes reliably via a single shell script (`./benchmarks/run_benchmarks.sh`).
3. Flowforge demonstrates at least a **$10\times$ makespan reduction** on fine-grained task workflows compared to Airflow.
4. Release tagged `v1.0.0` on GitHub.
