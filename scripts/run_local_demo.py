"""Run the reconciliation rules over sample_data/ with no cloud access.

    PYTHONPATH=src python scripts/run_local_demo.py
"""
from __future__ import annotations
import csv
from datetime import date
from decimal import Decimal
from pathlib import Path
from custody.models import CashBalance, Position, Side, Trade
from custody.transforms import cash_forecast, nav, settlement_fails

ROOT = Path(__file__).resolve().parent.parent

def load_trades():
    with open(ROOT / "sample_data/trades.csv") as fh:
        return [Trade(r["trade_id"], r["account_id"], r["cusip"], Side(r["side"]),
                      Decimal(r["quantity"]), Decimal(r["price"]),
                      date.fromisoformat(r["trade_date"]),
                      date.fromisoformat(r["settle_date"]),
                      status=r["status"], version=int(r["version"]))
                for r in csv.DictReader(fh)]

def main() -> None:
    as_of = date(2026, 12, 15)
    trades = load_trades()
    print("settlement fails:", settlement_fails(trades, set(), as_of))
    balances = [CashBalance("ACC-001", "USD", Decimal("100000"), as_of)]
    print("cash forecast:", cash_forecast(balances, trades, as_of))
    positions = [Position("ACC-001", "037833100", Decimal("100"), as_of, Decimal("271.50"))]
    print("ACC-001 NAV:", nav(positions, balances, "ACC-001"))

if __name__ == "__main__":
    main()
