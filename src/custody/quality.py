"""Data-quality gates. A failed gate stops the pipeline before marts load."""
from __future__ import annotations
from decimal import Decimal
from .models import Trade

class QualityGateError(RuntimeError):
    pass

def check_trades(trades: list[Trade]) -> list[str]:
    problems = []
    for t in trades:
        if t.quantity <= 0: problems.append(f"{t.trade_id}: non-positive quantity")
        if t.price < 0: problems.append(f"{t.trade_id}: negative price")
        if t.settle_date < t.trade_date:
            problems.append(f"{t.trade_id}: settle_date before trade_date")
        if len(t.cusip) != 9: problems.append(f"{t.trade_id}: CUSIP not 9 chars")
        if not t.account_id: problems.append(f"{t.trade_id}: missing account")
    return problems

def assert_gate(name: str, problems: list[str], max_allowed: int = 0) -> None:
    if len(problems) > max_allowed:
        raise QualityGateError(
            f"quality gate {name!r} failed with {len(problems)} problems: "
            + "; ".join(problems[:10]))
