"""MEXC futures: stop entry (plan order) and trailing stop (track order).

Docs https://www.mexc.com/api-docs/futures/account-and-trading-endpoints/:

- stop entry: ``POST /api/v1/private/planorder/place/v2`` (place-plan-order; ccxt 4.4.65 posts to the old
  ``planorder/place`` — not ccxt): symbol, vol, leverage "required when opening", side 1 open long / 3 open short,
  openType 1 isolated / 2 cross, triggerPrice, triggerType 1 >= / 2 <=, executeCycle 1 — 24 h / 2 — 7 days,
  orderType 1 limit, 2 post only, 3 IOC, 4 FOK, 5 market, trend 1 latest / 2 fair / 3 index, positionMode
  1 hedge / 2 one-way. Response ``data`` — the id. List — ``GET planorder/list/orders`` (start_time / end_time /
  page_num / page_size are required; state 1 untriggered, 2 canceled, 3 executed, 4 invalidated, 5 failed;
  ``orderId`` — the order after the trigger). Cancel — ``POST planorder/cancel`` ``[{symbol, orderId}]``;
- trailing: ``POST /api/v1/private/trackorder/place`` (place-trailing-order): symbol, leverage, side 4 close long /
  2 close short, vol, openType, trend, activePrice, backType 1 percent / 2 absolute, backValue (percent is a fraction:
  in the query-trailing-orders example backValue 0.02 at markPrice 0.18657 → triggerPrice 0.1903), positionMode,
  reduceOnly. List — ``GET trackorder/list/orders`` (states 0 not activated, 1 activated, 2 triggered,
  3 error, 4 canceled), cancel — ``POST trackorder/cancel`` {symbol, trackOrderId}.

Neither plan nor track orders have a client id — reconciled by fields (``recent``). MEXC has no demo: everything is
'unverified'. Broker tag — the ``source`` header on all signed requests (net/_sig).
"""
from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, TriggerOrder, register
from bytx.errors import ConfigError, OrderNotFound
from bytx.exchanges.mexc.ccxt_fixes import OPEN_TYPES
from bytx.exchanges.mexc.tp_sl import TRENDS
from bytx.markets import to_market

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark', 'index'), ('swap', 'trailing'): ('last', 'mark', 'index')}
register('mexc', 'swap', {'stop_entry': 'unverified', 'trailing': 'unverified'})
SENDS_CLIENT_ID = {'stop_entry': False, 'trailing': False}

EXECUTE_CYCLE = 2          # 7 days — the longest plan order lifetime (there is no unlimited one)
_CYCLE_MS = 7 * 24 * 3600 * 1000
_RECENT_MS = 15 * 60 * 1000
_API = ['contract', 'private']
_BY = {v: k for k, v in TRENDS.items()}
_ORDER_TYPES = {None: 1, 'GTC': 1, 'PO': 2, 'IOC': 3, 'FOK': 4}
_PLAN_STATE = {1: 'open', 2: 'canceled', 3: 'triggered', 4: 'canceled', 5: 'canceled'}
_TRACK_STATE = {0: 'open', 1: 'open', 2: 'triggered', 3: 'canceled', 4: 'canceled'}
_STATUS = {'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}


def _int(v: Any) -> Optional[int]:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _fill(d: dict) -> Optional[str]:
    v = str(d.get('orderId') or '')
    return v if v not in ('', '0') else None


def _symbol(ex: 'Exchange', mid: Any) -> Optional[str]:
    for m in (getattr(ex._ex, 'markets_by_id', None) or {}).get(str(mid)) or []:
        if m.get('swap'):
            return m['symbol']
    return None


async def _leverage(ctx: Ctx) -> int:
    lev = ctx.ex._leverage.get(ctx.symbol)
    if not lev and ctx.kind == 'trailing':
        p = await ctx.ex.position(ctx.symbol, ctx.position_side)  # type: ignore[arg-type]
        lev = p.leverage if p is not None else None
    if not lev:
        raise ConfigError(f'leverage of {ctx.symbol} is unknown: call set_leverage(symbol, x) '
                          f'(MEXC takes leverage from every order)', exchange=ctx.ex.name, details={'symbol': ctx.symbol})
    return int(lev)


def _base(ctx: Ctx, lev: int) -> dict:
    open_type = OPEN_TYPES.get(str(ctx.margin_mode or '').lower())
    if open_type is None:
        raise ConfigError('mexc: openType (margin_mode cross|isolated) is required', exchange=ctx.ex.name)
    return {'symbol': ctx.market.id, 'vol': float(ctx.amount()), 'leverage': lev,  # type: ignore[arg-type]
            'openType': open_type, 'trend': TRENDS[ctx.trigger_by], 'positionMode': 1 if ctx.hedge else 2}


def _id(resp: Any) -> str:
    data = resp.get('data') if isinstance(resp, dict) else None
    return str((data.get('id') if isinstance(data, dict) else data) or '')


# ─── parsing ──────────────────────────────────────────────────────────────────

def parse_plan(d: dict, s: str, market: Any) -> Optional[TriggerOrder]:
    """Plan order → stop entry; closing ones (side 2/4, reduceOnly) are not our kind, None."""
    side = {1: 'buy', 3: 'sell'}.get(_int(d.get('side')) or 0)
    if side is None or d.get('reduceOnly') is True:
        return None
    vol = convert._f(d.get('vol'))
    market_type = _int(d.get('orderType')) == 5
    st = _PLAN_STATE.get(_int(d.get('state')) or 0)
    fill = _fill(d)
    return TriggerOrder(
        id=str(d.get('id') or ''), client_id=None, symbol=s, side=side,  # type: ignore[arg-type]
        type='market' if market_type else 'limit',
        status=_STATUS.get(st or '', 'open'), price=None if market_type else convert._f(d.get('price')),  # type: ignore
        average=None, size=vol * market.contract_size if vol else None, filled=None, remaining=None,
        reduce_only=False, post_only=_int(d.get('orderType')) == 2, time_in_force=None,
        trigger_price=convert._f(d.get('triggerPrice')) or None, fee=None, fee_currency=None,
        timestamp=_int(d.get('createTime')), raw=d, contracts=vol, kind='stop_entry',
        trigger_by=_BY.get(_int(d.get('trend')) or 0), has_client_id=False, state=st, fill_order_id=fill)


def parse_track(d: dict, s: str, market: Any) -> Optional[TriggerOrder]:
    """Track order → trailing stop; opening ones (side 1/3) are not our kind, None."""
    side = {4: 'sell', 2: 'buy'}.get(_int(d.get('side')) or 0)
    if side is None:
        return None
    vol = convert._f(d.get('vol'))
    back = convert._f(d.get('backValue'))
    pct = back * 100 if back is not None and _int(d.get('backType')) == 1 else None
    st = _TRACK_STATE.get(_int(d.get('state')) if d.get('state') is not None else -1)  # type: ignore[arg-type]
    return TriggerOrder(
        id=str(d.get('id') or ''), client_id=None, symbol=s, side=side, type='market',  # type: ignore[arg-type]
        status=_STATUS.get(st or '', 'open'), price=None, average=None,  # type: ignore[arg-type]
        size=vol * market.contract_size if vol else None, filled=None, remaining=None, reduce_only=True,
        post_only=None, time_in_force=None, trigger_price=convert._f(d.get('triggerPrice')) or None, fee=None,
        fee_currency=None, timestamp=_int(d.get('createTime')), raw=d, contracts=vol, kind='trailing',
        trigger_by=_BY.get(_int(d.get('trend')) or 0), callback_pct=None if pct is None else round(pct, 10),
        callback=back if pct is None else None, activation_price=convert._f(d.get('activePrice')) or None,
        position_side='long' if side == 'sell' else 'short', has_client_id=False, state=st, fill_order_id=_fill(d))


# ─── placement ────────────────────────────────────────────────────────────────

async def place_entry(ctx: Ctx) -> TriggerOrder:
    tif = (ctx.time_in_force or '').upper() or None
    if ctx.price is not None and tif not in _ORDER_TYPES:
        raise ConfigError(f'mexc: stop entry time_in_force — GTC, PO, IOC or FOK, not {ctx.time_in_force!r}',
                          exchange=ctx.ex.name)
    req = _base(ctx, await _leverage(ctx))
    req.update(side=1 if ctx.side == 'buy' else 3, triggerPrice=float(ctx.px(ctx.trigger)),  # type: ignore[arg-type]
               triggerType=1 if ctx.side == 'buy' else 2, executeCycle=EXECUTE_CYCLE,
               orderType=5 if ctx.price is None else _ORDER_TYPES[tif], reduceOnly=False)
    if ctx.price is not None:
        req['price'] = float(ctx.px(ctx.price))  # type: ignore[arg-type]
    resp = await ctx.ex._call(ctx.c.request, 'planorder/place/v2', _API, 'POST', req, safe=False)
    return ctx.order(id=_id(resp), raw={**req, **(resp if isinstance(resp, dict) else {})}, has_client_id=False)


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        ctx.contracts = await ctx.position_contracts()   # vol is required
    req = _base(ctx, await _leverage(ctx))
    req.update(side=4 if ctx.side == 'sell' else 2,
               backType=1 if ctx.callback_pct is not None else 2,
               backValue=round(ctx.callback_pct / 100, 10) if ctx.callback_pct is not None
               else float(ctx.px(ctx.callback)))  # type: ignore[arg-type]
    if ctx.activation_price is not None:
        req['activePrice'] = float(ctx.px(ctx.activation_price))  # type: ignore[arg-type]
    if not ctx.hedge:
        req['reduceOnly'] = True   # one-way: excess size will not open an opposite position
    resp = await ctx.ex._call(ctx.c.request, 'trackorder/place', _API, 'POST', req, safe=False)
    return ctx.order(id=_id(resp), raw={**req, **(resp if isinstance(resp, dict) else {})}, has_client_id=False,
                     type='market')


# ─── reading ──────────────────────────────────────────────────────────────────

async def _plans(ex: 'Exchange', s: Optional[str], states: str, since_ms: int, pages: int = 10) -> list[TriggerOrder]:
    now = int(time.time() * 1000)
    out: list[TriggerOrder] = []
    for page in range(1, pages + 1):
        params: dict = {'states': states, 'start_time': now - since_ms, 'end_time': now + 60_000,
                        'page_num': page, 'page_size': 100}
        if s:
            params['symbol'] = ex._ex.market(s)['id']
        rows = await _rows(ex, 'planorder/list/orders', params)
        out += _parsed(ex, s, rows, parse_plan)
        if len(rows) < 100:
            break
    return out


async def _tracks(ex: 'Exchange', s: Optional[str], states: str, since_ms: Optional[int] = None,
                  pages: int = 10) -> list[TriggerOrder]:
    out: list[TriggerOrder] = []
    for page in range(1, pages + 1):
        params: dict = {'states': states, 'pageIndex': page, 'pageSize': 100}
        if since_ms is not None:
            now = int(time.time() * 1000)
            params.update(start_time=now - since_ms, end_time=now + 60_000)
        if s:
            params['symbol'] = ex._ex.market(s)['id']
        rows = await _rows(ex, 'trackorder/list/orders', params)
        out += _parsed(ex, s, rows, parse_track)
        if len(rows) < 100:
            break
    return out


async def _rows(ex: 'Exchange', path: str, params: dict) -> list:
    resp = await ex._call(ex._ex.request, path, _API, 'GET', params)
    rows = resp.get('data') if isinstance(resp, dict) else None
    return rows if isinstance(rows, list) else []


def _parsed(ex: 'Exchange', s: Optional[str], rows: list, parse: Any) -> list[TriggerOrder]:
    out = []
    for d in rows:
        sym = _symbol(ex, d.get('symbol')) if isinstance(d, dict) else None
        if sym is None or (s and sym != s):
            continue
        o = parse(d, sym, to_market(ex._ex.market(sym), 'mexc'))
        if o is not None:
            out.append(o)
    return out


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    # a plan lives no longer than executeCycle (7 days) — the list window has headroom
    return [*await _plans(ex, s, '1', _CYCLE_MS + 3600_000), *await _tracks(ex, s, '0,1')]


async def recent(ex: 'Exchange', s: str, kind: str) -> list[TriggerOrder]:
    """Without a client id: pending + triggered / canceled over the last minutes (match filters by time)."""
    if kind == 'trailing':
        return await _tracks(ex, s, '0,1,2,3,4', _RECENT_MS, pages=1)
    return await _plans(ex, s, '1,2,3,4,5', _RECENT_MS, pages=1)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    oid = str(order_id)
    for o in await _plans(ex, s, '1,2,3,4,5', _CYCLE_MS + 3600_000):
        if o.id == oid:
            return o
    for o in await _tracks(ex, s, '0,1,2,3,4'):
        if o.id == oid:
            return o
    raise OrderNotFound(f'conditional order {oid} ({s}) not found', exchange=ex.name)


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    if not order_id:
        raise OrderNotFound(f'mexc: conditional orders have no client id — cancel by order_id only ({s})',
                            exchange=ex.name)
    o = await by_id(ex, s, order_id)   # read first: only a stop entry / trailing stop of this symbol
    mid = ex._ex.market(s)['id']
    if o.kind == 'stop_entry':
        await ex._call(ex._ex.request, 'planorder/cancel', _API, 'POST', [{'symbol': mid, 'orderId': o.id}],
                       safe=False)
    else:
        tid = int(o.id) if o.id.isdigit() else o.id   # trackOrderId — int
        await ex._call(ex._ex.request, 'trackorder/cancel', _API, 'POST', {'symbol': mid, 'trackOrderId': tid},
                       safe=False)
    o.status, o.state = 'canceled', 'canceled'
    return o


__all__ = ['EXECUTE_CYCLE', 'SENDS_CLIENT_ID', 'TRIGGERS', 'parse_plan', 'parse_track']
