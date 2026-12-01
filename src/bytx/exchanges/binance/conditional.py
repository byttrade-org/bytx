"""Binance: USDⓈ-M stop entry and trailing stop (Algo Service), spot OCO.

- Perp: ``POST /fapi/v1/algoOrder`` ``algoType=CONDITIONAL`` — STOP_MARKET / STOP (stop entry), TRAILING_STOP_MARKET
  (trailing, ``callbackRate`` 0.1–20 %, percent only). Trigger — ``workingType`` MARK_PRICE / CONTRACT_PRICE,
  no index. ``clientAlgoId`` <= 36 — the broker prefix is added by the transport (``broker_cid``), which also handles
  the ``GET /fapi/v1/algoOrder?clientAlgoId=`` lookup and strips the prefix in the response.
- Spot OCO: ``POST /api/v3/orderList/oco`` (above / below), ``listClientOrderId`` + ``above/belowClientOrderId``
  (prefix — the transport), lookup ``GET /api/v3/orderList?origClientOrderId=<listClientOrderId>``.
"""
from __future__ import annotations

import re
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, OcoOrder, TriggerOrder, register
from bytx.errors import ConfigError, NotSupported, OrderNotFound
from bytx.markets import to_market
from bytx.protection import _NO_REDUCE_ONLY_ATTR, binance_algo_opens
from bytx.types import Order

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

# spot (spec §5.4): the stop triggers on the last price, no choice
TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark'), ('swap', 'trailing'): ('last', 'mark'),
            ('spot', 'stop_entry'): ('last',)}
register('binance', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})   # demo 30.11: §8 passed
register('binance', 'spot', {'oco': 'ok', 'stop_entry': 'ok'})   # demo 30.11: spot stop entry — place, read, cancel

_WORKING = {'mark': 'MARK_PRICE', 'last': 'CONTRACT_PRICE'}
_BY = {v: k for k, v in _WORKING.items()}
_CID_RE = re.compile(r'^[.A-Z:/a-z0-9_-]{1,36}$')
_STATUS = {'NEW': 'open', 'WORKING': 'open', 'TRIGGERING': 'open', 'TRIGGERED': 'closed', 'FINISHED': 'closed',
           'FILLED': 'closed', 'CANCELED': 'canceled', 'CANCELLED': 'canceled', 'EXPIRED': 'expired',
           'REJECTED': 'rejected'}
_STATE = {'open': 'open', 'closed': 'triggered', 'canceled': 'canceled', 'expired': 'canceled',
          'rejected': 'canceled'}
CALLBACK_RANGE = (0.1, 20.0)   # New Algo Order docs: callbackRate min 0.1, max 20 (changelog 2026-10-23)


# ─── perp: algo orders ────────────────────────────────────────────────────────

def parse(data: dict, symbol: str, market: Any, *, no_reduce_only: bool = False) -> Optional[TriggerOrder]:
    """Algo API row → TriggerOrder; a position TP/SL (not our kind) — None."""
    otype = str(data.get('orderType') or data.get('type') or '').upper()
    if otype == 'TRAILING_STOP_MARKET':
        kind = 'trailing'
    elif otype in ('STOP_MARKET', 'STOP') and binance_algo_opens(data, no_reduce_only=no_reduce_only):
        kind = 'stop_entry'
    else:
        return None
    qty = convert._f(data.get('quantity'))
    cs = market.contract_size if market is not None else 1.0
    side = str(data.get('side') or '').lower() or None
    status = _STATUS.get(str(data.get('algoStatus') or '').upper(), 'open')
    actual = str(data.get('actualOrderId') or '') or None
    price = convert._f(data.get('price')) if otype == 'STOP' else None
    pos = str(data.get('positionSide') or '').lower()
    return TriggerOrder(
        id=str(data.get('algoId') or ''), client_id=data.get('clientAlgoId') or None, symbol=symbol,
        side=side, type='limit' if otype == 'STOP' else 'market', status=status,  # type: ignore[arg-type]
        price=price or None, average=None, size=None if qty is None else qty * cs, filled=None, remaining=None,
        reduce_only=kind == 'trailing', post_only=None, time_in_force=data.get('timeInForce') or None,
        trigger_price=convert._f(data.get('triggerPrice')) or None, fee=None, fee_currency=None,
        timestamp=data.get('createTime') or data.get('updateTime'), raw=data, contracts=qty, kind=kind,
        trigger_by=_BY.get(str(data.get('workingType') or 'CONTRACT_PRICE')),
        callback_pct=convert._f(data.get('callbackRate')), activation_price=convert._f(data.get('activatePrice')) or None,
        position_side=pos if pos in ('long', 'short') else None, has_client_id=True,
        state='triggered' if actual else _STATE.get(status, 'open'), fill_order_id=actual)


# ALGO_UPDATE (User Data Streams "Algo Order Update", demo 2026-11-30) → REST Algo API fields
_WS_FIELDS = {'aid': 'algoId', 'caid': 'clientAlgoId', 'o': 'orderType', 'S': 'side', 'ps': 'positionSide',
              'q': 'quantity', 'X': 'algoStatus', 'ai': 'actualOrderId', 'tp': 'triggerPrice', 'p': 'price',
              'wt': 'workingType', 'R': 'reduceOnly', 'cp': 'closePosition', 'f': 'timeInForce'}
# the event has no trailing callback or activation price (``ap`` is the average fill price): None for a WS trailing


def ws_parse(info: dict, symbol: str, market: Any) -> Optional[TriggerOrder]:
    """``o`` of an ALGO_UPDATE event → TriggerOrder (stop entry / trailing; position TP/SL — None)."""
    data = {_WS_FIELDS.get(k, k): v for k, v in info.items()}
    for key in ('reduceOnly', 'closePosition'):
        if isinstance(data.get(key), bool):
            data[key] = 'true' if data[key] else 'false'
    return parse(data, symbol, market)


def _parse(ex: 'Exchange', data: dict, s: str) -> Optional[TriggerOrder]:
    return parse(data, s, to_market(ex._ex.market(s), 'binance'),
                 no_reduce_only=getattr(ex._ex, _NO_REDUCE_ONLY_ATTR, False))


def _scope(ctx: Ctx, req: dict) -> None:
    if ctx.hedge:
        req['positionSide'] = (ctx.position_side or '').upper()
    elif ctx.kind == 'trailing':
        req['reduceOnly'] = 'true'   # one-way: excess size does not open an opposite position
    else:
        req['reduceOnly'] = 'false'  # explicit: opening (this is how tp_sl_orders tells it apart)
    if ctx.client_id and _CID_RE.fullmatch(ctx.client_id):
        req['clientAlgoId'] = ctx.client_id   # the transport adds the broker prefix


async def _create(ctx: Ctx, req: dict) -> TriggerOrder:
    ex = ctx.ex
    resp = await ex._call(ctx.c.request, 'algoOrder', 'fapiPrivate', 'POST', req, safe=False)
    merged = {**req, **(resp if isinstance(resp, dict) else {})}
    merged.setdefault('orderType', req['type'])
    order = parse(merged, ctx.symbol, ctx.market) or ctx.order(id=str(merged.get('algoId') or ''), raw=merged)
    if order.id:
        ex._binance_algo_ids.add(order.id)   # ex.order / ex.cancel_order by this id go to the Algo API
    order.position_side = ctx.position_side
    return order


async def place_entry(ctx: Ctx) -> TriggerOrder:
    if not ctx.market.is_contract:
        return await _spot_place(ctx)
    req = {'algoType': 'CONDITIONAL', 'symbol': ctx.market.id, 'side': ctx.side.upper(),
           'type': 'STOP' if ctx.price is not None else 'STOP_MARKET', 'quantity': ctx.amount(),
           'triggerPrice': ctx.px(ctx.trigger), 'workingType': _WORKING[ctx.trigger_by]}
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
        req['timeInForce'] = (ctx.time_in_force or 'GTC').upper()
    _scope(ctx, req)
    return await _create(ctx, req)


def check_trailing(ctx: Ctx) -> None:
    if ctx.callback is not None:
        raise NotSupported('Binance: the trailing callback is percent only (callback_pct), not in price',
                           exchange=ctx.ex.name)
    lo, hi = CALLBACK_RANGE
    if not lo <= ctx.callback_pct <= hi:  # type: ignore[operator]
        raise ConfigError(f'Binance: callback_pct from {lo} to {hi} %, not {ctx.callback_pct}', exchange=ctx.ex.name)


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        ctx.contracts = await ctx.position_contracts()   # trailing does not accept closePosition — a size is needed
    req = {'algoType': 'CONDITIONAL', 'symbol': ctx.market.id, 'side': ctx.side.upper(),
           'type': 'TRAILING_STOP_MARKET', 'quantity': ctx.amount(), 'callbackRate': f'{ctx.callback_pct:g}',
           'workingType': _WORKING[ctx.trigger_by]}
    if ctx.activation_price is not None:
        req['activatePrice'] = ctx.px(ctx.activation_price)
    _scope(ctx, req)
    return await _create(ctx, req)


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    if ex.market_type == 'spot':
        return await _spot_list(ex, s)
    # Current All Algo Open Orders docs: weight 1 with symbol, 40 without
    params = {'symbol': ex._ex.market(s)['id']} if s else {}
    raw = await ex._call(ex._ex.request, 'openAlgoOrders', 'fapiPrivate', 'GET', params)
    rows = raw if isinstance(raw, list) else (raw.get('orders') or []) if isinstance(raw, dict) else []
    out = []
    for d in rows:
        try:
            sym = ex._ex.safe_symbol(d.get('symbol'), None, None, 'swap')
        except Exception:  # noqa: BLE001 — a foreign symbol outside the client's markets
            continue
        if (s and sym != s) or sym not in ex._ex.markets:
            continue
        o = _parse(ex, d, sym)
        if o is not None:
            out.append(o)
    return out


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    if ex.market_type == 'spot':
        return await _spot_get(ex, s, {'origClientOrderId': client_id})
    # Query Algo Order docs: algoId or clientAlgoId, no symbol — the symbol is checked against the response
    try:
        d = await ex._call(ex._ex.request, 'algoOrder', 'fapiPrivate', 'GET', {'clientAlgoId': client_id})
    except OrderNotFound:
        d = None
    if not isinstance(d, dict) or d.get('symbol') != ex._ex.market(s)['id']:
        # demo 2026-11-30: right after placement a clientAlgoId query returns -2013 while openAlgoOrders already sees it
        return next((o for o in await list_open(ex, s) if o.client_id == client_id), None)
    o = _parse(ex, d, s)
    if o is not None and o.id:
        ex._binance_algo_ids.add(o.id)
    return o


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    if ex.market_type == 'spot':
        o = await _spot_get(ex, s, {'orderId': str(order_id)})
        if o is None:
            raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
        return o
    d = await ex._find_binance_algo(s, str(order_id))
    o = _parse(ex, d, s) if d is not None else None
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    ex._binance_algo_ids.add(o.id)
    return o


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a stop entry / trailing stop of this symbol, not a TP/SL and not another symbol
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    if ex.market_type == 'spot':
        await ex._call(ex._ex.request, 'order', 'private', 'DELETE',
                       {'symbol': ex._ex.market(s)['id'], 'orderId': o.id}, safe=False)
        o.status, o.state = 'canceled', 'canceled'
        return o
    await ex._call(ex._ex.request, 'algoOrder', 'fapiPrivate', 'DELETE', {'algoId': o.id}, safe=False)
    ex._binance_algo_ids.discard(o.id)
    o.status, o.state = 'canceled', 'canceled'
    return o


# ─── spot: stop entry (spec §5.4) ─────────────────────────────────────────────
# New Order: STOP_LOSS / STOP_LOSS_LIMIT — BUY triggers at price >= stopPrice, SELL at <= (stop entry: buy on a
# breakout up). It is a regular /api/v3/order order: the same id after the trigger (no fill_order_id), it is also
# listed in open_orders. ``isWorking`` false — waiting for the trigger.

_SPOT_TYPES = ('STOP_LOSS', 'STOP_LOSS_LIMIT')
_SPOT_STATE = {'NEW': 'open', 'PARTIALLY_FILLED': 'triggered', 'FILLED': 'triggered', 'CANCELED': 'canceled',
               'PENDING_CANCEL': 'canceled', 'EXPIRED': 'canceled', 'EXPIRED_IN_MATCH': 'canceled',
               'REJECTED': 'canceled'}


def parse_spot(d: dict, symbol: str) -> Optional[TriggerOrder]:
    """An /api/v3/order order → stop entry; regular orders and OCO legs (orderListId ≠ −1) — None."""
    otype = str(d.get('type') or '').upper()
    if otype not in _SPOT_TYPES or str(d.get('orderListId', -1)) != '-1':
        return None
    state = _SPOT_STATE.get(str(d.get('status') or '').upper(), 'open')
    if state == 'open' and d.get('isWorking') is True:
        state = 'triggered'   # the stop-limit has triggered, the limit order is still on the book
    qty = convert._f(d.get('origQty'))
    limit = otype == 'STOP_LOSS_LIMIT'
    return TriggerOrder(
        id=str(d.get('orderId') or ''), client_id=d.get('clientOrderId') or None, symbol=symbol,
        side=str(d.get('side') or '').lower() or None, type='limit' if limit else 'market',  # type: ignore[arg-type]
        status={'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}[state],  # type: ignore[arg-type]
        price=convert._f(d.get('price')) or None if limit else None, average=None, size=qty,
        filled=convert._f(d.get('executedQty')), remaining=None, reduce_only=False, post_only=None,
        time_in_force=d.get('timeInForce') or None, trigger_price=convert._f(d.get('stopPrice')) or None, fee=None,
        fee_currency=None, timestamp=d.get('time') or d.get('transactTime'), raw=d, contracts=qty, kind='stop_entry',
        trigger_by='last', has_client_id=True, state=state)


async def _spot_place(ctx: Ctx) -> TriggerOrder:
    req = {'symbol': ctx.market.id, 'side': ctx.side.upper(), 'quantity': ctx.amount(),
           'type': 'STOP_LOSS_LIMIT' if ctx.price is not None else 'STOP_LOSS', 'stopPrice': ctx.px(ctx.trigger),
           'newOrderRespType': 'RESULT'}
    if ctx.price is not None:
        req.update(price=ctx.px(ctx.price), timeInForce=(ctx.time_in_force or 'GTC').upper())
    if ctx.client_id:
        req['newClientOrderId'] = ctx.client_id   # the transport adds the broker prefix
    resp = await ctx.ex._call(ctx.c.request, 'order', 'private', 'POST', req, safe=False)
    merged = {**req, 'origQty': req['quantity'], 'status': 'NEW', 'orderListId': -1,
              **(resp if isinstance(resp, dict) else {})}
    o = parse_spot(merged, ctx.symbol)
    assert o is not None
    o.client_id = o.client_id or ctx.client_id
    return o


async def _spot_get(ex: 'Exchange', s: str, params: dict) -> Optional[TriggerOrder]:
    try:
        d = await ex._call(ex._ex.request, 'order', 'private', 'GET', {'symbol': ex._ex.market(s)['id'], **params})
    except OrderNotFound:
        return None
    return parse_spot(d, s) if isinstance(d, dict) else None


async def _spot_list(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    # Current Open Orders docs: weight 6 with symbol, 80 without
    rows = await ex._call(ex._ex.request, 'openOrders', 'private', 'GET',
                          {'symbol': ex._ex.market(s)['id']} if s else {})
    out = []
    for d in rows if isinstance(rows, list) else []:
        sym = (ex._ex.markets_by_id.get(d.get('symbol')) or [{}])[0].get('symbol') if ex._ex.markets_by_id else None
        o = parse_spot(d, sym) if sym and (not s or sym == s) else None
        if o is not None:
            out.append(o)
    return out


# ─── spot: OCO ─────────────────────────────────────────────────────────────────

def check_oco(ctx: Ctx) -> None:
    if ctx.client_id and not _CID_RE.fullmatch(ctx.client_id):
        raise ConfigError(f'Binance OCO: client_id {ctx.client_id!r} does not match {_CID_RE.pattern}',
                          exchange=ctx.ex.name)


def _leg_ids(cid: str) -> tuple[str, str]:
    # legs are separate orders: attribution goes by each leg's clientOrderId (Broker docs); if it does not fit in 36
    # with the prefix, the transport shortens it deterministically (hash of the whole id), legs do not collide. Without
    # a transport prefix the leg id must fit in 36 itself: the base is cut from the end (the client_id_prefix tag is at
    # the start — owns() still sees it); the OCO is reconciled by listClientOrderId (the full cid)
    base = cid[:35]
    return f'{base}A', f'{base}B'


async def place_oco(ctx: Ctx) -> OcoOrder:
    take = {'Type': 'LIMIT_MAKER', 'Price': ctx.px(ctx.price)}
    stop: dict = {'Type': 'STOP_LOSS', 'StopPrice': ctx.px(ctx.trigger)}
    if ctx.stop_limit_price is not None:
        stop = {'Type': 'STOP_LOSS_LIMIT', 'StopPrice': ctx.px(ctx.trigger), 'Price': ctx.px(ctx.stop_limit_price),
                'TimeInForce': 'GTC'}
    # New Order List - OCO docs: SELL — take profit above the market (above), stop below (below); BUY — the reverse
    above, below = (take, stop) if ctx.side == 'sell' else (stop, take)
    a_id, b_id = _leg_ids(ctx.client_id)  # type: ignore[arg-type]
    req = {'symbol': ctx.market.id, 'side': ctx.side.upper(), 'quantity': ctx.amount(),
           'listClientOrderId': ctx.client_id, 'aboveClientOrderId': a_id, 'belowClientOrderId': b_id,
           **{f'above{k}': v for k, v in above.items()}, **{f'below{k}': v for k, v in below.items()},
           'newOrderRespType': 'RESULT'}
    resp = await ctx.ex._call(ctx.c.request, 'orderList/oco', 'private', 'POST', req, safe=False)
    return parse_oco(ctx.ex, resp, ctx.symbol)


_GONE = ('canceled', 'expired')   # a leg was removed (OCO cancels the second leg as EXPIRED)


def parse_oco(ex: 'Exchange', d: Any, s: str) -> OcoOrder:
    d = d if isinstance(d, dict) else {}
    m = ex._ex.market(s)
    reports = {str(r.get('orderId')): r for r in d.get('orderReports') or [] if isinstance(r, dict)}
    legs: list[Order] = []
    for leg in d.get('orders') or []:
        info = reports.get(str(leg.get('orderId'))) or leg
        if 'type' in info:
            legs.append(ex._order(ex._ex.parse_order(info, m)))
        else:
            legs.append(ex._order(ex._ex.parse_order({**info, 'symbol': m['id']}, m)))
    status = str(d.get('listOrderStatus') or '').upper()
    state = {'EXECUTING': 'open', 'ALL_DONE': 'done', 'REJECT': 'canceled'}.get(status)
    known = [o for o in legs if o.status]   # GET orderList returns legs without status — no conclusion from them
    if state == 'done' and known and all(o.status in _GONE for o in known):
        state = 'canceled'
    return OcoOrder(id=str(d.get('orderListId') or ''), client_id=d.get('listClientOrderId') or None, symbol=s,
                    side=(legs[0].side if legs else None) or '', legs=tuple(legs), state=state,
                    timestamp=d.get('transactionTime'), raw=d)


async def oco_by_client_id(ex: 'Exchange', s: str, client_id: str) -> Optional[OcoOrder]:
    # Query Order list docs: origClientOrderId is the listClientOrderId
    try:
        d = await ex._call(ex._ex.request, 'orderList', 'private', 'GET', {'origClientOrderId': client_id})
    except OrderNotFound:
        return None
    if not isinstance(d, dict) or d.get('symbol') not in (None, ex._ex.market(s)['id']):
        return None
    return await _with_legs(ex, parse_oco(ex, d, s))


async def oco_by_id(ex: 'Exchange', s: str, order_id: str) -> OcoOrder:
    d = await ex._call(ex._ex.request, 'orderList', 'private', 'GET', {'orderListId': order_id})
    if not isinstance(d, dict) or d.get('symbol') not in (None, ex._ex.market(s)['id']):
        raise OrderNotFound(f'OCO {order_id} ({s}) not found', exchange=ex.name)
    return await _with_legs(ex, parse_oco(ex, d, s))


async def _with_legs(ex: 'Exchange', o: OcoOrder) -> OcoOrder:
    """GET orderList: legs carry only ids — status and fills are read per leg (Query Order); once one leg fills the
    list is ALL_DONE, and only the legs show whether it filled or was canceled (demo 2026-11-30)."""
    if all(lg.status for lg in o.legs):
        return o
    legs = tuple([lg if lg.status else await ex.order(o.symbol, lg.id) for lg in o.legs])
    state = o.state
    if state == 'done' and legs and all(lg.status in _GONE for lg in legs):
        state = 'canceled'
    return replace(o, legs=legs, state=state)


async def cancel_oco(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> OcoOrder:
    req = {'symbol': ex._ex.market(s)['id']}
    req.update({'orderListId': order_id} if order_id else {'listClientOrderId': client_id})
    resp = await ex._call(ex._ex.request, 'orderList', 'private', 'DELETE', req, safe=False)
    return parse_oco(ex, resp, s)
