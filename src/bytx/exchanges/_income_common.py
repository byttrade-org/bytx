"""Shared by exchange funds journals (``exchanges/<exchange>/portfolio.py``).

Number parsing, pagination guard and history depth are the same as in
``fetch_funding_paid`` (:mod:`bytx.exchanges._funding_history`): one rule set for the SDK.
"""
from __future__ import annotations

import time
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Iterable, Optional

from bytx.exchanges._funding_history import _DAY_MS, _MAX_PAGES, _int, _num
from bytx.portfolio import ALL_KINDS, IncomeItem, IncomeKind, IncomeResult

DAY_MS = _DAY_MS
MAX_PAGES = _MAX_PAGES   # per call (for windowed exchanges — per window)

num: Callable[[Any], Optional[float]] = _num
integer: Callable[[Any], Optional[int]] = _int


#: journal clock (tests swap in a virtual one)
clock: Callable[[], float] = time.time


def now_ms() -> int:
    return int(clock() * 1000)


def check_depth(result: IncomeResult, since: int, days: int, what: str,
                kinds: Iterable[str] = ALL_KINDS) -> None:
    """The window starts deeper than the exchange keeps (per docs) — totals of ``kinds`` are unknown."""
    if since < now_ms() - days * DAY_MS:
        result.lost(f'{what}: window deeper than exchange history ({days} days per docs)', kinds)


class Pages:
    """Page counter: more than :data:`MAX_PAGES` — history is truncated, totals of ``kinds`` are unknown."""

    __slots__ = ('count', 'kinds', 'limit', 'what')

    def __init__(self, what: str, limit: int = MAX_PAGES, kinds: Iterable[str] = ALL_KINDS) -> None:
        self.count = 0
        self.limit = limit
        self.what = what
        self.kinds = tuple(kinds)

    def next(self, result: IncomeResult) -> bool:
        """True — another page may be requested; False — limit reached, result marked incomplete."""
        self.count += 1
        if self.count > self.limit:
            result.lost(f'{self.what}: more than {self.limit} pages — history truncated', self.kinds)
            return False
        return True


def add(result: IncomeResult, seen: set, key: Any, *, ts: Any, kind: IncomeKind, amount: Any,
        currency: Any, since: int, until: int, symbol: Any = None, side: Optional[str] = None,
        market: Optional[str] = None, closed_size: Optional[float] = None,
        position_closed: Optional[bool] = None) -> bool:
    """Adds a record (duplicates by ``key`` and records outside the window are dropped); True — new record."""
    t = integer(ts)
    value = num(amount)
    if t is None or value is None or not (since <= t <= until):
        return False
    if key is not None:
        if key in seen:
            return False
        seen.add(key)
    if value == 0 and closed_size is None and position_closed is None:
        return True   # a break-even close stays a record: size and the close flag matter without PnL
    result.items.append(IncomeItem(ts=t, kind=kind, amount=value, currency=str(currency or '').upper(),
                                   symbol=str(symbol) if symbol not in (None, '') else None,
                                   id=str(key) if key is not None else None, side=side, market=market,
                                   closed_size=closed_size, position_closed=position_closed))
    return True


def dec(value: Any) -> Optional[Decimal]:
    try:
        return None if value in (None, '') else Decimal(str(value).strip())
    except InvalidOperation:
        return None


def close_part(qty: Any, before: Any, buy: Optional[bool]) -> tuple[Optional[float], Optional[bool]]:
    """The part of trade ``qty`` (unsigned) that closed position ``before`` (signed, before the trade):
    (closed size, position closed in full). Trade not against the position or no data — (None, None).
    Numbers are the exchange's strings (Decimal), so that 0.3 − 0.1 − 0.2 is exactly 0."""
    q = qty if isinstance(qty, Decimal) else dec(qty)
    b = before if isinstance(before, Decimal) else dec(before)
    if q is None or b is None or buy is None or q <= 0 or b == 0 or (b > 0) == buy:
        return None, None
    closed = min(q, abs(b))
    return float(closed), closed == abs(b)
