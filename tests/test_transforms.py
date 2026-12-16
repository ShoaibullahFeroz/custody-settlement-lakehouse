from datetime import date
from decimal import Decimal
import pytest
from custody.models import CashBalance, CorporateAction, Position, Side, Trade
from custody.quality import QualityGateError, assert_gate, check_trades
from custody.transforms import (apply_corporate_actions, cash_forecast,
    concentration, dedupe_trades, is_late_arriving, nav,
    reconcile_positions, settlement_fails)

D = date(2026, 12, 15)
def trade(tid="T1", side=Side.BUY, qty="100", price="10", td=D,
          sd=date(2026,12,16), version=1, status="EXECUTED", acct="A1",
          cusip="037833100"):
    return Trade(tid, acct, cusip, side, Decimal(qty), Decimal(price),
                 td, sd, status=status, version=version)

def test_dedupe_keeps_highest_version_and_is_idempotent():
    rows = [trade(version=1), trade(version=2, qty="120"), trade(version=2, qty="120")]
    out = dedupe_trades(rows)
    assert len(out) == 1 and out[0].quantity == Decimal("120")
    assert dedupe_trades(out + rows) == out  # re-ingesting changes nothing

def test_reconcile_finds_break_and_missing_position():
    opening = [Position("A1", "037833100", Decimal("50"), D)]
    reported = [Position("A1", "037833100", Decimal("140"), D),
                Position("A1", "594918104", Decimal("10"), D)]
    breaks = reconcile_positions(opening, [trade()], reported, D)
    by_cusip = {b["cusip"]: b for b in breaks}
    assert by_cusip["037833100"]["break_qty"] == Decimal("-10")  # expected 150
    assert by_cusip["594918104"]["expected"] == Decimal("0")

def test_cancelled_trade_does_not_move_position():
    opening = [Position("A1", "037833100", Decimal("50"), D)]
    reported = [Position("A1", "037833100", Decimal("50"), D)]
    assert reconcile_positions(opening, [trade(status="CANCELLED")], reported, D) == []

def test_settlement_fails_aging_buckets():
    old = trade("T9", sd=date(2026, 11, 1))
    recent = trade("T8", sd=date(2026, 12, 14))
    settled = trade("T7", sd=date(2026, 12, 1))
    fails = settlement_fails([old, recent, settled], {"T7"}, D)
    assert [f["trade_id"] for f in fails] == ["T9", "T8"]
    assert fails[0]["aging_bucket"] == "30+" and fails[1]["aging_bucket"] == "1-3"

def test_split_and_dividend():
    pos = [Position("A1", "037833100", Decimal("100"), D, Decimal("200"))]
    actions = [CorporateAction("037833100", "SPLIT", D, ratio=Decimal("4")),
               CorporateAction("037833100", "DIVIDEND", D, cash_amount=Decimal("0.25"))]
    adjusted, cash = apply_corporate_actions(pos, actions, D)
    assert adjusted[0].quantity == Decimal("400")
    assert adjusted[0].market_price == Decimal("50")
    assert cash[0]["amount"] == Decimal("100.00")  # 400 post-split shares

def test_cash_forecast_shortfall_flag():
    balances = [CashBalance("A1", "USD", Decimal("500"), D)]
    buy = trade(qty="100", price="10")  # 1,000 cash out on settle date
    out = cash_forecast(balances, [buy], D, horizon_days=7)
    assert out[0]["projected"] == Decimal("-500.00")
    assert out[0]["status"] == "SHORTFALL"

def test_nav_and_concentration():
    pos = [Position("A1", "037833100", Decimal("10"), D, Decimal("100")),
           Position("A1", "594918104", Decimal("10"), D, Decimal("300"))]
    bal = [CashBalance("A1", "USD", Decimal("500"), D)]
    assert nav(pos, bal, "A1") == Decimal("4500.00")
    flags = {c["cusip"]: c["flag"] for c in concentration(pos, "A1")}
    assert flags["594918104"] == "CONCENTRATED" and flags["037833100"] == "CONCENTRATED"

def test_late_arriving_and_quality_gate():
    assert is_late_arriving(trade(td=date(2026, 12, 1)), D)
    bad = trade(cusip="SHORT", sd=date(2026, 12, 1))
    problems = check_trades([bad])
    assert len(problems) == 2
    with pytest.raises(QualityGateError):
        assert_gate("trades", problems)
