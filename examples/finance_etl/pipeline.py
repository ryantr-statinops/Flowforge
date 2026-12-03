"""Flagship Finance ETL Demo: Partitioned ledger ingest with fail-fast reconciliation gate."""

from __future__ import annotations

from typing import Any

from flowforge import Partition, quality_gate, task, workflow


@task(cache=True)
def extract_ledger_events(business_date: str) -> list[dict[str, Any]]:
    """Simulate extracting settled ledger transactions for a given business_date."""
    return [
        {"tx_id": "tx_01", "account": "treasury", "debit": 0.0, "credit": 10000.0, "date": business_date},
        {"tx_id": "tx_02", "account": "settlement", "debit": 10000.0, "credit": 0.0, "date": business_date},
    ]


@quality_gate(description="Double-entry ledger must balance (total debits == total credits)")
def reconcile_double_entry(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fail-fast gate ensuring zero imbalance before writing downstream reports."""
    assert len(events) > 0, "No ledger events found for partition"
    total_debit = sum(float(e["debit"]) for e in events)
    total_credit = sum(float(e["credit"]) for e in events)
    assert abs(total_debit - total_credit) < 1e-6, (
        f"Ledger imbalance detected: debit={total_debit}, credit={total_credit}"
    )
    return events


@task(cache=True)
def build_eod_summary(validated_events: list[dict[str, Any]]) -> dict[str, Any]:
    """Produce EOD regulatory summary metrics."""
    total_volume = sum(float(e["debit"]) for e in validated_events)
    return {
        "event_count": len(validated_events),
        "settled_volume": total_volume,
        "status": "RECONCILED",
    }


@workflow(name="finance_eod_reconciliation")
def finance_etl_pipeline(
    business_date: str = "2026-12-01",
    partition_key: str | None = None,
) -> dict[str, Any]:
    raw_events = extract_ledger_events(business_date=business_date)
    verified = reconcile_double_entry(raw_events)
    return build_eod_summary(verified)


if __name__ == "__main__":
    p = Partition(business_date="2026-12-01")
    summary = finance_etl_pipeline.run(business_date="2026-12-01", partition_key=p.key())
    print("Finance EOD Summary:", summary)
