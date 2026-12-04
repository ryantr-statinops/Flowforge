"""Equivalent 50-task linear DAG for Apache Airflow 2.10+ baseline comparison."""

from __future__ import annotations

from datetime import datetime

try:
    from airflow.decorators import dag, task  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - Airflow is optional outside comparison runs
    dag = None
    task = None

if dag is not None and task is not None:

    @dag(
        dag_id="airflow_benchmark_50_linear",
        start_date=datetime(2026, 1, 1),
        schedule=None,
        catchup=False,
    )
    def benchmark_50_dag() -> None:
        @task
        def micro_step(step_index: int) -> int:
            return step_index + 1

        prev = micro_step.override(task_id="step_0")(0)
        for idx in range(1, 50):
            cur = micro_step.override(task_id=f"step_{idx}")(idx)
            prev >> cur
            prev = cur

    benchmark_50_dag()
