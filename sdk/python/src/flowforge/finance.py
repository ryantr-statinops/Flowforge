"""Finance and Data Engineering primitives for partitioning and fail-fast quality gates."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from functools import wraps
from typing import ParamSpec, TypeVar, overload

from flowforge.decorators import TaskWrapper
from flowforge.exceptions import QualityGateError

P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True)
class Partition:
    """Represents a deterministic slice key for backfills and market/banking runs."""

    business_date: str | None = None
    ticker: str | None = None
    portfolio_id: str | None = None
    extra: dict[str, str] = field(default_factory=dict)

    def key(self) -> str:
        """Render a canonical partition key string (e.g., 'business_date=2026-12-01|ticker=BTCUSDT')."""
        parts: list[str] = []
        if self.business_date:
            parts.append(f"business_date={self.business_date}")
        if self.ticker:
            parts.append(f"ticker={self.ticker}")
        if self.portfolio_id:
            parts.append(f"portfolio_id={self.portfolio_id}")
        for k in sorted(self.extra):
            parts.append(f"{k}={self.extra[k]}")
        return "|".join(parts) if parts else "default"

    def __str__(self) -> str:
        return self.key()


@overload
def quality_gate[**P, R](func: Callable[P, R]) -> TaskWrapper[P, R]: ...


@overload
def quality_gate(
    func: None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> Callable[[Callable[P, R]], TaskWrapper[P, R]]: ...


def quality_gate[**P, R](
    func: Callable[P, R] | None = None,
    *,
    name: str | None = None,
    description: str | None = None,
) -> TaskWrapper[P, R] | Callable[[Callable[P, R]], TaskWrapper[P, R]]:
    """Decorate a fail-fast data quality or reconciliation check.

    If the wrapped function returns ``False`` or raises ``AssertionError``/``QualityGateError``,
    the pipeline halts immediately without retrying or executing downstream tasks.
    """

    def wrapper(fn: Callable[P, R]) -> TaskWrapper[P, R]:
        gate_name = name or fn.__name__

        @wraps(fn)
        def guarded(*args: P.args, **kwargs: P.kwargs) -> R:
            try:
                result = fn(*args, **kwargs)
            except QualityGateError:
                raise
            except AssertionError as exc:
                detail = str(exc)
                if description and detail:
                    msg = f"{description}: {detail}"
                else:
                    msg = description or detail or f"Quality gate '{gate_name}' failed assertion"
                raise QualityGateError(msg) from exc

            if result is False:
                msg = description or f"Quality gate '{gate_name}' returned False"
                raise QualityGateError(msg)
            return result

        return TaskWrapper(
            guarded,
            name=gate_name,
            cache=False,
            retries=1,
            priority=100,
            is_quality_gate=True,
        )

    if func is not None:
        return wrapper(func)
    return wrapper
