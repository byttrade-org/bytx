"""Bybit v5 (UTA): equity and funds journal for the portfolio.

- Equity — GET /v5/account/wallet-balance (accountType=UNIFIED): ``totalEquity`` — in USD.
- Journal — GET /v5/account/transaction-log, docs:
  https://bybit-exchange.github.io/docs/v5/account/transaction-log
  ``funding``: «Positive fee value means receive funding; negative fee value means pay funding»;
  ``fee``: «Positive fee value means expense; Negative fee value means rebates»; ``cashFlow``: «close
  the position, and unRPL converts to RPL, 8-hour session settlement for USDC Perp and Futures,
  transfer in or transfer out. This does not include trading fee, funding fee»; «Change = cashFlow +
  funding - fee». Window: endTime − startTime ≤ 7 days, «supports up to 2 years worth of data»; limit ≤ 50,
  ``cursor`` = ``nextPageCursor``. ``cashFlow`` is realized PnL only for trade types (TRADE,
  SETTLEMENT, DELIVERY, LIQUIDATION, ADL); for transfers (TRANSFER_IN/OUT …) it is not PnL.
  ``id`` in the docs example repeats across SETTLEMENT and TRADE — duplicate key = id + type + time + tradeId.
  Without ``category`` the log returns all markets («Product type spot, linear, option, inverse…»), and the ids of
  spot and the USDT perpetual are the same ('BTCUSDT') — the record's market type comes from ``category``
  (:data:`CATEGORY_MARKET`).
  Closed size of realized: ``qty`` — «quantity for each trade entry … does not have direction», ``size`` — «The rest
  position size after the trade is executed, and it has direction, i.e., short with "-"»; position before the trade =
  size ∓ qty. ``closed_size`` — linear only (inverse qty is in USD contracts).
"""
from __future__ import annotations

from typing import Any, Optional

from bytx.exchanges._funding_history import bybit_settlement_side
from bytx.exchanges._income_common import DAY_MS, Pages, add, check_depth, close_part, dec, num
from bytx.portfolio import IncomeResult

REALIZED_TYPES = frozenset({'TRADE', 'SETTLEMENT', 'DELIVERY', 'LIQUIDATION', 'ADL'})
#: record category → ccxt market type (inverse — swap perpetuals; inverse futures are resolved by id, theirs differs)
CATEGORY_MARKET = {'spot': 'spot', 'linear': 'swap', 'inverse': 'swap', 'option': 'option'}
WINDOW_MS = 7 * DAY_MS
LIMIT = 50
HISTORY_DAYS = 730


def parse_equity(response: dict) -> dict[str, float]:
    rows = ((response or {}).get('result') or {}).get('list') or []
    value = num(rows[0].get('totalEquity')) if rows else None
    return {} if value is None else {'USD': value}


async def equity(ex: Any) -> dict[str, float]:
    return parse_equity(await ex._call(ex.ccxt.privateGetV5AccountWalletBalance, {'accountType': 'UNIFIED'}))


def parse_rows(result: IncomeResult, seen: set, rows: list, since: int, until: int) -> None:
    for r in rows or []:
        base = (r.get('id'), r.get('type'), r.get('transactionTime'), r.get('tradeId'))
        common = dict(ts=r.get('transactionTime'), currency=r.get('currency'), since=since, until=until,
                      symbol=r.get('symbol'), market=CATEGORY_MARKET.get(str(r.get('category') or '')))
        fee = num(r.get('fee'))
        if fee:
            add(result, seen, base + ('fee',), kind='fee', amount=-fee, **common)
        if num(r.get('funding')):
            # SETTLEMENT side is the position side (hedge: a row per side, ids may repeat — the side is in the key)
            side = bybit_settlement_side(r)
            add(result, seen, base + (side, 'funding'), kind='funding', amount=r.get('funding'), side=side,
                **common)
        size, closed = _close(r) if r.get('type') in REALIZED_TYPES else (None, None)
        if r.get('type') in REALIZED_TYPES and (num(r.get('cashFlow')) or closed is not None):
            add(result, seen, base + ('realized',), kind='realized', amount=r.get('cashFlow'), closed_size=size,
                position_closed=closed, **common)


def _close(r: dict) -> tuple[Optional[float], Optional[bool]]:
    qty, after = dec(r.get('qty')), dec(r.get('size'))
    buy = {'Buy': True, 'Sell': False}.get(str(r.get('side')))
    if qty is None or after is None or buy is None:
        return None, None
    size, closed = close_part(qty, after - qty if buy else after + qty, buy)
    return (size if r.get('category') == 'linear' else None), closed


async def income(ex: Any, since: int, until: int, *, symbols: Optional[list] = None,
                 positions: Any = None, filters: Optional[dict] = None) -> IncomeResult:
    """``filters`` — request filters from the docs (``type``, ``category``, ``baseCoin``): see :func:`funding`."""
    result = IncomeResult()
    seen: set = set()
    start = since
    while start <= until:
        end = min(until, start + WINDOW_MS - 1)
        pages = Pages('bybit transaction-log (7-day window)')
        cursor = None
        while pages.next(result):
            params: dict = {'accountType': 'UNIFIED', 'startTime': start, 'endTime': end, 'limit': LIMIT,
                            **(filters or {})}
            if cursor:
                params['cursor'] = cursor
            response = await ex._call(ex.ccxt.privateGetV5AccountTransactionLog, params)
            data = (response or {}).get('result') or {}
            parse_rows(result, seen, data.get('list') or [], since, until)
            next_cursor = data.get('nextPageCursor')
            if not next_cursor or not data.get('list'):
                break
            if next_cursor == cursor:
                result.lost('bybit transaction-log: nextPageCursor does not advance')
                break
            cursor = next_cursor
        start = end + 1
    check_depth(result, since, HISTORY_DAYS, 'bybit transaction-log')
    return result


async def funding(ex: Any, since: int, until: int, symbol: str) -> IncomeResult:
    """Funding of one symbol — only ``type=SETTLEMENT`` rows (enum «Type»: «USDT Perp funding settlement, and USDC
    Perp funding settlement + USDC 8-hour session settlement») of its ``category`` and ``baseCoin`` (transaction-log
    parameters). Before: the whole account log — 86 pages / 61 s for 30 days on a shared demo account."""
    m = ex.ccxt.market(symbol)
    filters = {'type': 'SETTLEMENT', 'category': 'inverse' if m.get('inverse') else 'linear',
               'baseCoin': str(m.get('baseId') or m.get('base')).upper()}
    return await income(ex, since, until, symbols=[symbol], filters=filters)
