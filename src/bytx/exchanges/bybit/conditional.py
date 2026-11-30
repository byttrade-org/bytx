"""Bybit v5: perp stop entry and position trailing stop.

- Stop entry: ``POST /v5/order/create`` with ``triggerPrice`` (Place Order docs: "the order will be automatically
  converted into a conditional order"), ``triggerDirection`` 1 — rise / 2 — fall, ``triggerBy``
  LastPrice / MarkPrice / IndexPrice, ``orderLinkId`` — client id. List — ``/v5/order/realtime``
  ``orderFilter=StopOrder``, lookup — realtime → history (``exchanges/bybit/orders.py``), cancel ``/v5/order/cancel``
  (``orderFilter`` is "Spot trading only", not sent on linear).
- Trailing: ``POST /v5/position/trading-stop`` — ``trailingStop`` (distance in price), ``activePrice``. The body
  carries only category, symbol, positionIdx, trailingStop, activePrice — the position TP/SL and tpslMode are untouched.
  No client id and no order id (response ``result: {}``) — reconciled and read via the position (``/v5/position/list``),
  synthetic id ``trailing:<symbol>:<positionIdx>``, removal — trading-stop with ``trailingStop=0``.
- Spot OCO cannot be created via the API (Place Order ``orderFilter``: Order / tpslOrder / StopOrder) — not registered.
Broker tag — the ``Referer`` header (set by the ccxt transport on every POST).
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, TriggerOrder, register
from bytx.errors import NotSupported, OrderNotFound
from bytx.exchanges.bybit import orders as bybit_orders
from bytx.exchanges.bybit.leverage import category
from bytx.markets import to_market
from bytx.protection import _bybit_position_idx

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

# the trading-stop docs do not name the trailing price source — last only (not confirmed, demo)
# spot (spec §5.4): Place Order — triggerBy / triggerDirection are derivatives only, spot uses the last price
TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark', 'index'), ('swap', 'trailing'): ('last',),
            ('spot', 'stop_entry'): ('last',)}
SENDS_CLIENT_ID = {'trailing': False}
register('bybit', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})   # demo 30.11: §8 passed (hedge)
register('bybit', 'spot', {'stop_entry': 'ok'})   # demo 30.11: place, read, cancel

_TRIGGER_BY = {'last': 'LastPrice', 'mark': 'MarkPrice', 'index': 'IndexPrice'}
_BY = {v: k for k, v in _TRIGGER_BY.items()}
_TIF = {'gtc': 'GTC', 'ioc': 'IOC', 'fok': 'FOK', 'po': 'PostOnly', 'postonly': 'PostOnly', 'post_only': 'PostOnly'}
# Enums orderStatus docs: Untriggered — waiting; Triggered — "instant transition" to New; Deactivated — canceled before trigger
_STATE = {'Untriggered': 'open', 'Triggered': 'triggered', 'New': 'triggered', 'PartiallyFilled': 'triggered',
          'Filled': 'triggered', 'PartiallyFilledCanceled': 'triggered', 'Deactivated': 'canceled',
          'Cancelled': 'canceled', 'Rejected': 'canceled'}
_STATUS = {'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}
_IDX_POS = {'1': 'long', '2': 'short'}


def _rows(resp: Any) -> list[dict]:
    result = resp.get('result') if isinstance(resp, dict) else None
    return [r for r in (result.get('list') or []) if isinstance(r, dict)] if isinstance(result, dict) else []


def _ms(v: Any) -> Optional[int]:
    try:
        return int(v) if v not in (None, '') else None
    except (TypeError, ValueError):
        return None


# ─── stop entry ───────────────────────────────────────────────────────────────

def parse(row: dict, symbol: str, market: Any) -> Optional[TriggerOrder]:
    """A /v5/order/realtime|history row → stop entry; TP/SL, trailing, closing and regular orders — None."""
    if str(row.get('stopOrderType') or '') != 'Stop' or row.get('reduceOnly') or row.get('closeOnTrigger'):
        return None
    qty = convert._f(row.get('qty'))
    cs = market.contract_size if market is not None else 1.0
    state = _STATE.get(str(row.get('orderStatus') or ''))
    limit = str(row.get('orderType') or '') == 'Limit'
    pos = _IDX_POS.get(str(row.get('positionIdx')))
    return TriggerOrder(
        id=str(row.get('orderId') or ''), client_id=row.get('orderLinkId') or None, symbol=symbol,
        side=str(row.get('side') or '').lower() or None, type='limit' if limit else 'market',  # type: ignore[arg-type]
        status=_STATUS.get(state or '', None), price=convert._f(row.get('price')) if limit else None,  # type: ignore
        average=convert._f(row.get('avgPrice')) or None, size=None if qty is None else qty * cs,
        filled=None, remaining=None, reduce_only=False, post_only=None, time_in_force=row.get('timeInForce') or None,
        trigger_price=convert._f(row.get('triggerPrice')) or None, fee=None, fee_currency=None,
        timestamp=_ms(row.get('createdTime')), raw=row, contracts=qty, kind='stop_entry',
        # spot: triggerBy is empty in the response — triggers on the last price only
        trigger_by=_BY.get(str(row.get('triggerBy') or '')) or (None if market is None or market.is_contract
                                                                 else 'last'), position_side=pos, has_client_id=True, state=state)


async def place_entry(ctx: Ctx) -> TriggerOrder:
    req = {'category': category(ctx.market.raw), 'symbol': ctx.market.id, 'side': ctx.side.capitalize(),
           'orderType': 'Limit' if ctx.price is not None else 'Market', 'qty': ctx.amount(),
           'triggerPrice': ctx.px(ctx.trigger)}
    if ctx.market.is_contract:
        # stop entry: a buy triggers on a breakout up, a sell — down
        req.update(triggerDirection=1 if ctx.side == 'buy' else 2, triggerBy=_TRIGGER_BY[ctx.trigger_by],
                   positionIdx=_bybit_position_idx(ctx))  # type: ignore[arg-type]
    else:
        req['orderFilter'] = 'StopOrder'
        if ctx.price is None and ctx.side == 'buy':
            req['marketUnit'] = 'baseCoin'   # a spot market buy takes qty in quote by default
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
        tif = (ctx.time_in_force or 'gtc').lower()
        req['timeInForce'] = _TIF.get(tif, tif.upper())
    if ctx.client_id:
        req['orderLinkId'] = ctx.client_id
    resp = await ctx.ex._call(ctx.c.private_post_v5_order_create, req, safe=False)
    result = resp.get('result') if isinstance(resp, dict) else None
    result = result if isinstance(result, dict) else {}
    return ctx.order(id=str(result.get('orderId') or ''), client_id=result.get('orderLinkId') or ctx.client_id,
                     raw={**req, **result})


async def _find(ex: 'Exchange', s: str, order_id: Optional[str] = None,
                client_id: Optional[str] = None) -> Optional[TriggerOrder]:
    market = ex._ex.market(s)
    m = to_market(market, 'bybit')
    for ep in bybit_orders.ENDPOINTS:   # realtime (open + 500 closed) → history
        req = bybit_orders.order_request(market, order_id, client_id)
        if market.get('spot'):
            req['orderFilter'] = 'StopOrder'
        resp = await ex._call(getattr(ex._ex, ep), req)
        row = bybit_orders.find_row(resp, order_id, client_id)
        if row is not None:
            return parse(row, s, m)
    return None


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    if kind == 'trailing':
        return None   # the trailing stop has no client id
    return await _find(ex, s, client_id=client_id)


# ─── trailing (position) ─────────────────────────────────────────────────────

def check_trailing(ctx: Ctx) -> None:
    if ctx.callback_pct is not None:
        raise NotSupported('Bybit: the trailing callback is in price only (callback), not percent', exchange=ctx.ex.name)
    if ctx.contracts is not None:
        raise NotSupported('Bybit: trailing covers the whole position only (trading-stop), size cannot be set',
                           exchange=ctx.ex.name)


def _trailing_id(market_id: str, idx: Any) -> str:
    return f'trailing:{market_id}:{idx}'


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    idx = _bybit_position_idx(ctx)  # type: ignore[arg-type]
    req = {'category': category(ctx.market.raw), 'symbol': ctx.market.id, 'positionIdx': idx,
           'trailingStop': ctx.px(ctx.callback)}
    if ctx.activation_price is not None:
        req['activePrice'] = ctx.px(ctx.activation_price)
    await ctx.ex._call(ctx.c.privatePostV5PositionTradingStop, req, safe=False)
    return ctx.order(id=_trailing_id(ctx.market.id, idx), raw=req, has_client_id=False, type='market')


def parse_position(row: dict, symbol: str) -> Optional[TriggerOrder]:
    """A position with ``trailingStop`` > 0 → trailing stop (side — the closing one)."""
    dist = convert._f(row.get('trailingStop'))
    side = str(row.get('side') or '')
    if not dist or side not in ('Buy', 'Sell'):
        return None
    qty = convert._f(row.get('size'))
    idx = str(row.get('positionIdx') if row.get('positionIdx') is not None else 0)
    pos = _IDX_POS.get(idx) or ('long' if side == 'Buy' else 'short')
    return TriggerOrder(
        id=_trailing_id(str(row.get('symbol') or ''), idx), client_id=None, symbol=symbol,
        side='sell' if side == 'Buy' else 'buy', type='market', status='open', price=None, average=None,
        size=qty, filled=None, remaining=None, reduce_only=True, post_only=None, time_in_force=None,
        trigger_price=None, fee=None, fee_currency=None, timestamp=_ms(row.get('updatedTime')), raw=row,
        contracts=qty, kind='trailing', trigger_by='last', callback=dist,
        # activePrice in the Get Position Info response is not confirmed by the docs (read if present)
        activation_price=convert._f(row.get('activePrice')) or None, position_side=pos, has_client_id=False,
        state='open')


async def _pages(ex: 'Exchange', fn: Any, req: dict) -> list[dict]:
    rows: list[dict] = []
    cursor: Optional[str] = None
    for _ in range(bybit_orders.OPEN_MAX_PAGES):
        resp = await ex._call(fn, {**req, **({'cursor': cursor} if cursor else {})})
        page = _rows(resp)
        rows += page
        result = resp.get('result') if isinstance(resp, dict) else None
        cursor = result.get('nextPageCursor') if isinstance(result, dict) else None
        if not cursor or not page or len(page) < req.get('limit', 0):
            return rows
    raise bybit_orders._truncated(str(req), bybit_orders.OPEN_MAX_PAGES, req.get('limit', 0))


def _scopes(ex: 'Exchange', s: Optional[str]) -> list[dict]:
    """List requests: by symbol, and without a symbol — by settleCoin of linear perps (linear requires one of them)."""
    if s:
        m = ex._ex.market(s)
        return [{'category': category(m), 'symbol': m['id']}]
    if ex.market_type == 'spot':
        return [{'category': 'spot'}]
    coins = sorted({m.get('settle') for m in ex._ex.markets.values()
                    if m.get('swap') and m.get('linear') and m.get('settle')})
    return [{'category': 'linear', 'settleCoin': c} for c in coins]


def _symbol(ex: 'Exchange', market_id: Any) -> Optional[str]:
    try:
        sym = ex._ex.safe_symbol(market_id, None, None, 'spot' if ex.market_type == 'spot' else 'swap')
    except Exception:  # noqa: BLE001 — a foreign symbol outside the client's markets
        return None
    return sym if sym in ex._ex.markets else None


async def _trailings(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    out = []
    for req in _scopes(ex, s):
        for row in await _pages(ex, ex._ex.private_get_v5_position_list,
                                {**req, 'limit': bybit_orders.POSITIONS_PAGE_LIMIT}):
            sym = _symbol(ex, row.get('symbol'))
            if sym is None or (s and sym != s):
                continue
            o = parse_position(row, sym)
            if o is not None:
                out.append(o)
    return out


async def recent(ex: 'Exchange', s: str, kind: str) -> list[TriggerOrder]:
    # the trailing stop lives on the position: a removed / fired one is not visible — reconcile only a pending one
    return await _trailings(ex, s) if kind == 'trailing' else []


# ─── lists, reading, cancel ──────────────────────────────────────────────────

async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    out: list[TriggerOrder] = []
    for req in _scopes(ex, s):
        rows = await _pages(ex, ex._ex.private_get_v5_order_realtime,
                            {**req, 'orderFilter': 'StopOrder', 'limit': bybit_orders.OPEN_PAGE_LIMIT})
        for row in rows:
            sym = _symbol(ex, row.get('symbol'))
            if sym is None or (s and sym != s):
                continue
            o = parse(row, sym, to_market(ex._ex.market(sym), 'bybit'))
            if o is not None and o.state == 'open':
                out.append(o)
    return out if ex.market_type == 'spot' else out + await _trailings(ex, s)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    oid = str(order_id)
    if oid.startswith('trailing:'):
        o = next((t for t in await _trailings(ex, s) if t.id == oid), None)
    else:
        o = await _find(ex, s, order_id=oid)
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    return o


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a pending stop entry / trailing stop of this symbol, not a TP/SL and not a regular order
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore
    if o is None or o.state != 'open':
        raise OrderNotFound(f'conditional order {s} {order_id or client_id} not found or no longer awaiting its trigger',
                            exchange=ex.name)
    m = ex._ex.market(s)
    if o.kind == 'trailing':
        req = {'category': category(m), 'symbol': m['id'], 'positionIdx': int(o.id.rsplit(':', 1)[1]),
               'trailingStop': '0'}   # trading-stop docs: 0 removes the trailing stop; the position TP/SL is untouched
        await ex._call(ex._ex.privatePostV5PositionTradingStop, req, safe=False)
    else:
        req = {'category': category(m), 'symbol': m['id'], 'orderId': o.id}
        if m.get('spot'):
            req['orderFilter'] = 'StopOrder'   # Cancel Order docs: on spot without it — Order (regular)
        await ex._call(ex._ex.private_post_v5_order_cancel, req, safe=False)
    o.status, o.state = 'canceled', 'canceled'
    return o


# WS: the order channel row matches REST (demo 2026-11-30)
ws_parse = parse
