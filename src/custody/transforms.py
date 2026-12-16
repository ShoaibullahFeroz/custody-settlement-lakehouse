"""Pure transformation / reconciliation logic.

Kept free of Spark, boto3 and Snowflake imports so every rule that moves
money or shares is unit-testable in CI without cloud access. The PySpark
jobs in spark_jobs/ implement the same rules at scale; if the two ever
disagree, these functions are the specification.
"""
from __future__ import annotations
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from .models import CashBalance, CorporateAction, Position, Side, Trade

def dedupe_trades(trades: list[Trade]) -> list[Trade]:
    """Idempotent ingest: keep the highest version per trade_id.

    Custodian/broker files are routinely re-sent. A re-send with the same
    version is a no-op; a correction arrives with version+1 and wins.
    Cancelled trades are retained (audit) but excluded downstream.
    """
    best: dict[str, Trade] = {}
    for t in trades:
        cur = best.get(t.trade_id)
        if cur is None or t.version > cur.version:
            best[t.trade_id] = t
    return sorted(best.values(), key=lambda t: (t.trade_date, t.trade_id))

def is_late_arriving(trade: Trade, watermark: date) -> bool:
    """Trade booked after the partition for its trade_date was closed."""
    return trade.trade_date <= watermark

def expected_positions(opening: list[Position], trades: list[Trade],
                       as_of: date) -> dict[tuple[str, str], Decimal]:
    """Opening + settled-or-traded activity up to as_of (trade-date basis)."""
    qty: dict[tuple[str, str], Decimal] = defaultdict(Decimal)
    for p in opening:
        qty[(p.account_id, p.cusip)] += p.quantity
    for t in dedupe_trades(trades):
        if t.status == "CANCELLED" or t.trade_date > as_of:
            continue
        qty[(t.account_id, t.cusip)] += t.signed_quantity
    return {k: v for k, v in qty.items() if v != 0}

def reconcile_positions(opening, trades, reported: list[Position], as_of: date,
                        tolerance: Decimal = Decimal("0.0001")) -> list[dict]:
    """Breaks between ledger-derived and custodian-reported positions."""
    expected = expected_positions(opening, trades, as_of)
    breaks = []
    seen = set()
    for p in reported:
        key = (p.account_id, p.cusip); seen.add(key)
        exp = expected.get(key, Decimal("0"))
        if abs(exp - p.quantity) > tolerance:
            breaks.append({"account_id": p.account_id, "cusip": p.cusip,
                           "expected": exp, "reported": p.quantity,
                           "break_qty": p.quantity - exp, "as_of": as_of})
    for key, exp in expected.items():
        if key not in seen:
            breaks.append({"account_id": key[0], "cusip": key[1], "expected": exp,
                           "reported": Decimal("0"), "break_qty": -exp, "as_of": as_of})
    return sorted(breaks, key=lambda b: (b["account_id"], b["cusip"]))

def settlement_fails(trades: list[Trade], settled_ids: set[str],
                     as_of: date) -> list[dict]:
    """Executed trades past settle_date with no settlement confirmation."""
    fails = []
    for t in dedupe_trades(trades):
        if t.status == "CANCELLED" or t.trade_id in settled_ids:
            continue
        if t.settle_date < as_of:
            age = (as_of - t.settle_date).days
            fails.append({"trade_id": t.trade_id, "account_id": t.account_id,
                          "cusip": t.cusip, "side": t.side.value,
                          "quantity": t.quantity, "notional": t.notional,
                          "settle_date": t.settle_date, "age_days": age,
                          "aging_bucket": ("1-3" if age <= 3 else "4-7" if age <= 7
                                           else "8-30" if age <= 30 else "30+")})
    return sorted(fails, key=lambda f: -f["age_days"])

def apply_corporate_actions(positions: list[Position],
                            actions: list[CorporateAction],
                            as_of: date) -> tuple[list[Position], list[dict]]:
    """Splits adjust quantity (price divides); dividends create cash events.

    Only actions with ex_date <= as_of apply, and each action applies once:
    callers must pass actions not yet applied to these positions.
    """
    by_cusip: dict[str, list[CorporateAction]] = defaultdict(list)
    for a in actions:
        if a.ex_date <= as_of:
            by_cusip[a.cusip].append(a)
    adjusted, cash_events = [], []
    for p in positions:
        qty, price = p.quantity, p.market_price
        for a in sorted(by_cusip.get(p.cusip, []), key=lambda x: x.ex_date):
            if a.action_type == "SPLIT" and a.ratio != 0:
                qty = qty * a.ratio
                price = (price / a.ratio) if price else price
            elif a.action_type in {"DIVIDEND", "COUPON"} and qty > 0:
                cash_events.append({"account_id": p.account_id, "cusip": p.cusip,
                                    "amount": (qty * a.cash_amount).quantize(Decimal("0.01")),
                                    "currency": a.currency, "pay_basis_date": a.ex_date,
                                    "action_type": a.action_type})
        adjusted.append(Position(p.account_id, p.cusip, qty, as_of, price))
    return adjusted, cash_events

def cash_forecast(balances: list[CashBalance], trades: list[Trade],
                  start: date, horizon_days: int = 7) -> list[dict]:
    """Projected cash per account/currency: balance + settling trade cash.

    Flags SHORTFALL when a buy settlement would drive projected cash
    negative inside the horizon - the classic custodian overdraft check.
    """
    flows: dict[tuple[str, str], list[tuple[date, Decimal]]] = defaultdict(list)
    for t in dedupe_trades(trades):
        if t.status == "CANCELLED":
            continue
        if start <= t.settle_date <= start + timedelta(days=horizon_days):
            flows[(t.account_id, t.currency)].append((t.settle_date, t.cash_impact))
    out = []
    for b in balances:
        projected, worst = b.balance, b.balance
        for _, amt in sorted(flows.get((b.account_id, b.currency), [])):
            projected += amt; worst = min(worst, projected)
        out.append({"account_id": b.account_id, "currency": b.currency,
                    "opening": b.balance, "projected": projected,
                    "worst_intra_horizon": worst,
                    "status": "SHORTFALL" if worst < 0 else "OK"})
    return sorted(out, key=lambda r: (r["account_id"], r["currency"]))

def nav(positions: list[Position], balances: list[CashBalance],
        account_id: str) -> Decimal:
    """Net asset value: securities market value + cash, one account."""
    sec = sum((p.market_value for p in positions if p.account_id == account_id),
              Decimal("0"))
    cash = sum((b.balance for b in balances if b.account_id == account_id),
               Decimal("0"))
    return (sec + cash).quantize(Decimal("0.01"))

def concentration(positions: list[Position], account_id: str) -> list[dict]:
    """Single-name concentration flags: >=25% CONCENTRATED, >=10% WATCH."""
    rows = [p for p in positions if p.account_id == account_id and p.market_price > 0]
    total = sum((p.market_value for p in rows), Decimal("0"))
    if total == 0:
        return []
    out = []
    for p in rows:
        pct = (p.market_value / total * 100).quantize(Decimal("0.01"))
        flag = "CONCENTRATED" if pct >= 25 else "WATCH" if pct >= 10 else "OK"
        out.append({"cusip": p.cusip, "market_value": p.market_value,
                    "pct_of_account": pct, "flag": flag})
    return sorted(out, key=lambda r: -r["pct_of_account"])
