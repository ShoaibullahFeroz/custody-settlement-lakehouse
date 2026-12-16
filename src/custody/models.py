"""Typed domain records shared by Spark jobs, tests and reconciliation."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from enum import Enum

class Side(str, Enum):
    BUY = "BUY"; SELL = "SELL"
    @property
    def sign(self) -> int: return 1 if self is Side.BUY else -1

class AssetClass(str, Enum):
    EQUITY="EQUITY"; BOND="BOND"; ETF="ETF"; FUND="FUND"; CASH="CASH"

@dataclass(frozen=True)
class Trade:
    trade_id: str; account_id: str; cusip: str; side: Side
    quantity: Decimal; price: Decimal; trade_date: date; settle_date: date
    currency: str = "USD"; counterparty: str = ""; status: str = "EXECUTED"
    version: int = 1
    @property
    def signed_quantity(self) -> Decimal: return self.side.sign * self.quantity
    @property
    def notional(self) -> Decimal: return (self.quantity * self.price).quantize(Decimal("0.01"))
    @property
    def cash_impact(self) -> Decimal:
        # Buy: cash leaves on settle date. Sell: cash arrives.
        return -self.notional if self.side is Side.BUY else self.notional

@dataclass(frozen=True)
class Position:
    account_id: str; cusip: str; quantity: Decimal; as_of: date
    market_price: Decimal = Decimal("0")
    @property
    def market_value(self) -> Decimal:
        return (self.quantity * self.market_price).quantize(Decimal("0.01"))

@dataclass(frozen=True)
class CashBalance:
    account_id: str; currency: str; balance: Decimal; as_of: date

@dataclass(frozen=True)
class CorporateAction:
    cusip: str; action_type: str; ex_date: date
    ratio: Decimal = Decimal("1")          # split ratio, e.g. 2 for 2-for-1
    cash_amount: Decimal = Decimal("0")    # dividend/coupon per share
    currency: str = "USD"
