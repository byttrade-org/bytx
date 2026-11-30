"""BingX: USDT-M perpetual stop entry and trailing stop, spot OCO.

- Perp: ``POST /openApi/swap/v2/trade/order`` (Place order, docs-v3). Stop entry — TRIGGER_MARKET / TRIGGER_LIMIT
  ("plan entrustment"; STOP_* / TAKE_PROFIT_* are position TP/SL, see protection._set_bingx), ``stopPrice``,
  ``workingType`` MARK_PRICE / CONTRACT_PRICE (the exchange rejects INDEX_PRICE, demo 2026-11-30). Trailing —
  TRAILING_STOP_MARKET, ``priceRate`` (fraction, "Maximum: 1") or ``price`` (distance), ``activationPrice``.
  "clientOrderId only supports LIMIT/MARKET order type" — no client id is sent, reconciled by fields (``recent``:
  openOrders + allOrders over a window). A trigger spawns a new order with a different orderId, linked by
  ``triggerOrderId`` (demo 2026-11-04).
- Spot OCO: ``POST /openApi/spot/v1/oco/order`` — a limit leg (``limitPrice``) + a stop limit (``triggerPrice`` +
  ``orderPrice``), no market leg. Client id "only supports numeric strings": the SDK logical id is converted
  to a numeric one deterministically (:func:`_numeric_cid`), lookup — ``GET /openApi/spot/v1/oco/orderList`` by the
  limit leg's client id. Cancel ``POST /openApi/spot/v1/oco/cancel`` by a leg removes the whole pair.
- Broker tag — the ``X-SOURCE-KEY`` header on all requests (set by the transport, ``net/_sig``).
"""
from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, OcoOrder, TriggerOrder, register
from bytx.errors import ConfigError, InvalidOrder, NotSupported, OrderNotFound
from bytx.types import Order

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

# VST rejects INDEX_PRICE: 109400 "WorkingType … oneof=MARK_PRICE CONTRACT_PRICE" (demo 2026-11-30) — NotSupported before any request
TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark'), ('swap', 'trailing'): ('last', 'mark')}
SENDS_CLIENT_ID = {'stop_entry': False, 'trailing': False}
register('bingx', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})   # verified on VST demo 2026-11-30
register('bingx', 'spot', {'oco': 'unverified'})   # BingX spot has no demo (VST is USDT-M perp only)

_WORKING = {'mark': 'MARK_PRICE', 'last': 'CONTRACT_PRICE'}
_BY = {v: k for k, v in _WORKING.items()}
_KINDS = {'TRIGGER_MARKET': 'stop_entry', 'TRIGGER_LIMIT': 'stop_entry', 'TRAILING_STOP_MARKET': 'trailing'}
_STATE = {'NEW': 'open', 'PENDING': 'open', 'PARTIALLY_FILLED': 'triggered', 'FILLED': 'triggered',
          'CANCELED': 'canceled', 'CANCELLED': 'canceled', 'EXPIRED': 'canceled', 'FAILED': 'canceled'}
_SWAP = ['swap', 'v2', 'private']
_SPOT = ['spot', 'v1', 'private']
RECENT_WINDOW_MS = 15 * 60 * 1000   # allOrders: reconciliation window (docs: <= 7 days)


# ─── perp ──────────────────────────────────────────────────────────────────────

def _data(resp: Any, key: Optional[str]) -> Any:
    """Response ``data`` (``data[key]`` if data is an object; OCO answers with a list of legs)."""
    data = resp.get('data') if isinstance(resp, dict) else None
    return data.get(key) if key and isinstance(data, dict) else data


def parse(d: dict, symbol: str, market: Any, requested_id: Optional[str] = None) -> Optional[TriggerOrder]:
    """A swap order row → TriggerOrder; position TP/SL and regular orders — None.

    A triggered conditional order comes back as the execution order: a different ``orderId``, ``triggerOrderId`` is the
    conditional order id (demo 2026-11-04). Then id is the conditional one, ``fill_order_id`` the execution one."""
    otype = str(d.get('type') or '').upper()
    kind = _KINDS.get(otype)
    if kind is None:
        return None
    oid = str(d.get('orderId') or '')
    parent = str(d.get('triggerOrderId') or '')
    if parent in ('', '0'):
        parent = ''
    fired = bool(parent) and parent != oid
    cid = parent if fired else (requested_id or oid)
    qty = convert._f(d.get('origQty') or d.get('quantity'))
    cs = market.contract_size if market is not None else 1.0
    state = 'triggered' if fired else _STATE.get(str(d.get('status') or '').upper(), 'open')
    pos = str(d.get('positionSide') or '').lower()
    rate = convert._f(d.get('priceRate')) or convert._f(d.get('trailingStopRate'))
    dist = convert._f(d.get('trailingStopDistance')) or (convert._f(d.get('price')) if kind == 'trailing' else None)
    if kind == 'trailing' and _query_row(d):
        dist = None   # Query Order price is the current price, not the distance: the callback is unknown rather than wrong
    return TriggerOrder(
        id=cid, client_id=None, symbol=symbol, side=str(d.get('side') or '').lower() or None,  # type: ignore[arg-type]
        type='limit' if otype == 'TRIGGER_LIMIT' else 'market',
        status={'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}[state],  # type: ignore[arg-type]
        price=convert._f(d.get('price')) if otype == 'TRIGGER_LIMIT' else None, average=None,
        size=None if qty is None else qty * cs, filled=None, remaining=None, reduce_only=kind == 'trailing',
        post_only=None, time_in_force=d.get('timeInForce') or None,
        trigger_price=convert._f(d.get('stopPrice')) or None, fee=None, fee_currency=None,
        timestamp=d.get('time') or d.get('updateTime') or None, raw=d, contracts=qty, kind=kind,
        trigger_by=_BY.get(str(d.get('workingType') or 'MARK_PRICE')),   # docs: MARK_PRICE by default
        callback_pct=rate * 100 if rate else None, callback=None if rate else dist,
        activation_price=convert._f(d.get('actPrice') or d.get('activationPrice')) or None,
        position_side=pos if pos in ('long', 'short') else None, has_client_id=False, state=state,
        fill_order_id=oid if fired else None)


def _query_row(d: dict) -> bool:
    """A trailing row from Query Order (VST demo 2026-11-30): priceRate and actPrice are empty, price is the current
    price; the correct fields are in openOrders."""
    return d.get('priceRate') == '' and d.get('actPrice') == ''


def _sym(ex: 'Exchange', market_id: Any) -> Optional[str]:
    try:
        s = ex._ex.safe_symbol(market_id, None, '-', 'swap')
    except Exception:  # noqa: BLE001 — a foreign symbol outside the client's markets
        return None
    return s if s in ex._ex.markets else None


def _rows(ex: 'Exchange', raw: Any, s: Optional[str]) -> list[TriggerOrder]:
    out = []
    for d in _data(raw, 'orders') or []:
        sym = _sym(ex, d.get('symbol')) if isinstance(d, dict) else None
        if sym is None or (s and sym != s):
            continue
        o = parse(d, sym, _market(ex, sym))
        if o is not None:
            out.append(o)
    return out


def _market(ex: 'Exchange', s: str) -> Any:
    from bytx.markets import to_market
    return to_market(ex._ex.market(s), 'bingx')


def _scope(ctx: Ctx, req: dict) -> None:
    # Place order: positionSide "BOTH" in one-way (empty = LONG); reduceOnly — "do not send in Hedge Mode"
    if ctx.hedge:
        req['positionSide'] = (ctx.position_side or '').upper()
    else:
        req['positionSide'] = 'BOTH'
        if ctx.kind == 'trailing':
            req['reduceOnly'] = 'true'   # one-way: excess size does not open an opposite position


async def _create(ctx: Ctx, req: dict) -> TriggerOrder:
    resp = await ctx.ex._call(ctx.c.swap_v2_private_post_trade_order, req, safe=False)
    d = _data(resp, 'order') or {}
    order = ctx.order(id=str(d.get('orderId') or ''), raw=resp if isinstance(resp, dict) else {},
                      has_client_id=False)
    order.client_id = None
    return order


async def place_entry(ctx: Ctx) -> TriggerOrder:
    req = {'symbol': ctx.market.id, 'side': ctx.side.upper(),
           'type': 'TRIGGER_LIMIT' if ctx.price is not None else 'TRIGGER_MARKET', 'quantity': ctx.amount(),
           'stopPrice': ctx.px(ctx.trigger), 'workingType': _WORKING[ctx.trigger_by]}
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
        req['timeInForce'] = (ctx.time_in_force or 'GTC').upper()
    _scope(ctx, req)
    return await _create(ctx, req)


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        ctx.contracts = await ctx.position_contracts()   # quantity is required (Place order)
    req = {'symbol': ctx.market.id, 'side': ctx.side.upper(), 'type': 'TRAILING_STOP_MARKET',
           'quantity': ctx.amount(), 'workingType': _WORKING[ctx.trigger_by]}
    if ctx.callback_pct is not None:
        req['priceRate'] = f'{ctx.callback_pct / 100:g}'   # fraction, "Maximum: 1"
    else:
        req['price'] = ctx.px(ctx.callback)               # «represents the trailing stop distance»
    if ctx.activation_price is not None:
        req['activationPrice'] = ctx.px(ctx.activation_price)
    _scope(ctx, req)
    return await _create(ctx, req)


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    if ex.market_type == 'spot':
        return []   # no stop entry or trailing on spot (OCO — oco_order)
    params = {'symbol': ex._ex.market(s)['id']} if s else {}
    return _rows(ex, await ex._call(ex._ex.swap_v2_private_get_trade_openorders, params), s)


async def recent(ex: 'Exchange', s: str, kind: str) -> list[TriggerOrder]:
    """Pending + recent (triggered / canceled) for reconciliation by fields; one order — one row (by id)."""
    mid = ex._ex.market(s)['id']
    rows = _rows(ex, await ex._call(ex._ex.swap_v2_private_get_trade_openorders, {'symbol': mid}), s)
    now = int(time.time() * 1000)
    hist = await ex._call(ex._ex.swap_v2_private_get_trade_allorders,
                          {'symbol': mid, 'startTime': now - RECENT_WINDOW_MS, 'endTime': now, 'limit': 1000})
    seen: dict[str, TriggerOrder] = {o.id: o for o in rows}
    for o in _rows(ex, hist, s):
        if o.id not in seen or o.state == 'triggered':
            seen[o.id] = o
    return [o for o in seen.values() if o.kind == kind]


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    raise NotSupported('BingX: the exchange does not accept a client id on conditional orders ("clientOrderId only '
                       'supports LIMIT/MARKET") — look up by order_id', exchange=ex.name)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    # Query Order details: by the id of a triggered conditional order — the execution order (triggerOrderId = the requested id)
    resp = await ex._call(ex._ex.swap_v2_private_get_trade_order,
                          {'symbol': ex._ex.market(s)['id'], 'orderId': str(order_id)})
    d = _data(resp, 'order')
    o = None
    if isinstance(d, dict) and _sym(ex, d.get('symbol')) == s:
        parent = str(d.get('triggerOrderId') or '')
        if str(d.get('orderId') or '') == str(order_id) or parent == str(order_id):
            o = parse(d, s, _market(ex, s), requested_id=str(order_id))
    if o is not None and o.kind == 'trailing' and o.state == 'open' and _query_row(d):
        o = next((x for x in await list_open(ex, s) if x.id == o.id), o)
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    return o


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    if not order_id:
        await by_client_id(ex, s, client_id, None)  # type: ignore[arg-type]  # NotSupported
    # read first: cancel only a stop entry / trailing stop of this symbol, not a TP/SL
    o = await by_id(ex, s, order_id)  # type: ignore[arg-type]
    if o.state != 'open':
        raise InvalidOrder(f'conditional order {order_id} ({s}) no longer awaiting its trigger: {o.state}', exchange=ex.name)
    await ex._call(ex._ex.swap_v2_private_delete_trade_order,
                   {'symbol': ex._ex.market(s)['id'], 'orderId': str(order_id)}, safe=False)
    o.status, o.state = 'canceled', 'canceled'
    return o


# ─── spot: OCO ─────────────────────────────────────────────────────────────────

def _numeric_cid(cid: str) -> str:
    """Logical client id → numeric (docs: "only supports numeric strings"). Digits as is, otherwise 17 digits
    from SHA-256: deterministic, lookup and cancel by the same logical id find the same pair."""
    if cid.isdigit():
        return cid
    return str(10 ** 16 + int(hashlib.sha256(cid.encode()).hexdigest(), 16) % (9 * 10 ** 16))


def _leg_ids(cid: str) -> tuple[str, str]:
    n = _numeric_cid(cid)
    return f'{n}1', f'{n}2'   # limit leg (above…), stop limit (below…)


def check_oco(ctx: Ctx) -> None:
    if ctx.stop_limit_price is None:
        raise ConfigError('BingX OCO: the stop leg is limit only (ocoTps) — stop_limit_price is required',
                          exchange=ctx.ex.name)


def _leg(d: dict, s: str) -> Order:
    otype = str(d.get('orderType') or '')
    state = _STATE.get(str(d.get('status') or '').upper())
    qty = convert._f(d.get('quantity'))
    return Order(
        id=str(d.get('orderId') or ''), client_id=d.get('clientOrderId') or None, symbol=s,
        side=str(d.get('side') or '').lower() or None, type='limit',  # type: ignore[arg-type]
        status={'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}.get(state),  # type: ignore[arg-type]
        price=convert._f(d.get('price')), average=None, size=qty, filled=None, remaining=None, reduce_only=None,
        post_only=None, time_in_force=None,
        trigger_price=convert._f(d.get('triggerPrice')) if otype == 'ocoTps' else None, fee=None,
        fee_currency=None, timestamp=d.get('transactionTime') or None, raw=d, contracts=qty)


def parse_oco(rows: Any, s: str, client_id: Optional[str]) -> Optional[OcoOrder]:
    rows = [r for r in (rows or []) if isinstance(r, dict)]
    if not rows:
        return None
    legs = tuple(_leg(r, s) for r in rows)
    statuses = [o.status for o in legs]
    state = None
    if 'closed' in statuses:
        state = 'done'
    elif 'open' in statuses:
        state = 'open'
    elif statuses and all(x == 'canceled' for x in statuses):
        state = 'canceled'
    return OcoOrder(id=str(rows[0].get('orderListId') or ''), client_id=client_id, symbol=s,
                    side=legs[0].side or '', legs=legs, state=state,
                    timestamp=rows[0].get('transactionTime') or None, raw={'data': rows})


def _mine(rows: Any, mid: str) -> list:
    return [r for r in (rows if isinstance(rows, list) else []) if isinstance(r, dict) and r.get('symbol') == mid]


async def place_oco(ctx: Ctx) -> OcoOrder:
    above, below = _leg_ids(ctx.client_id)  # type: ignore[arg-type]
    req = {'symbol': ctx.market.id, 'side': ctx.side.upper(), 'quantity': ctx.amount(),
           'limitPrice': ctx.px(ctx.price), 'triggerPrice': ctx.px(ctx.trigger),
           'orderPrice': ctx.px(ctx.stop_limit_price), 'listClientOrderId': _numeric_cid(ctx.client_id),  # type: ignore[arg-type]
           'aboveClientOrderId': above, 'belowClientOrderId': below}
    resp = await ctx.ex._call(ctx.c.request, 'oco/order', _SPOT, 'POST', req, safe=False)
    o = parse_oco(_data(resp, None), ctx.symbol, ctx.client_id)
    if o is None:
        return OcoOrder(id='', client_id=ctx.client_id, symbol=ctx.symbol, side=ctx.side, state='open',
                        timestamp=int(time.time() * 1000), raw=resp if isinstance(resp, dict) else {})
    o.state = o.state or 'open'
    return o


async def oco_by_client_id(ex: 'Exchange', s: str, client_id: str) -> Optional[OcoOrder]:
    # Query an OCO Order List: a leg's orderId or clientOrderId (the limit one — above…)
    try:
        resp = await ex._call(ex._ex.request, 'oco/orderList', _SPOT, 'GET',
                              {'clientOrderId': _leg_ids(client_id)[0]})
    except OrderNotFound:
        return None
    return parse_oco(_mine(_data(resp, None), ex._ex.market(s)['id']), s, client_id)


async def oco_by_id(ex: 'Exchange', s: str, order_id: str) -> OcoOrder:
    """``order_id`` — orderListId (or a leg id). Query an OCO Order List accepts only a leg id, so the
    orderListId is looked up in open orders, then in history (first page)."""
    mid = ex._ex.market(s)['id']
    try:
        resp = await ex._call(ex._ex.request, 'oco/orderList', _SPOT, 'GET', {'orderId': str(order_id)})
        found = parse_oco(_mine(_data(resp, None), mid), s, None)
        if found is not None:
            return found
    except OrderNotFound:
        pass
    for path in ('oco/openOrderList', 'oco/historyOrderList'):
        resp = await ex._call(ex._ex.request, path, _SPOT, 'GET', {'pageIndex': 1, 'pageSize': 100})
        rows = [r for r in _mine(_data(resp, None), mid) if str(r.get('orderListId')) == str(order_id)]
        found = parse_oco(rows, s, None)
        if found is not None:
            return found
    raise OrderNotFound(f'OCO {order_id} ({s}) not found', exchange=ex.name)


async def cancel_oco(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> OcoOrder:
    o = await oco_by_id(ex, s, order_id) if order_id else await oco_by_client_id(ex, s, client_id)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'OCO {s} client_id {client_id} not found', exchange=ex.name)
    # Cancel an OCO Order List: by any leg — the whole pair is removed
    req = {'orderId': o.legs[0].id} if order_id else {'clientOrderId': _leg_ids(client_id)[0]}  # type: ignore[arg-type]
    await ex._call(ex._ex.request, 'oco/cancel', _SPOT, 'POST', {**req, 'symbol': ex._ex.market(s)['id']},
                   safe=False)
    o.state = 'canceled'
    return o
