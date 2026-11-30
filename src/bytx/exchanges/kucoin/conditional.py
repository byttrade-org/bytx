"""KuCoin: USDT-M futures stop entry and spot OCO.

One module for two ccxt ids: 'kucoinfutures' (market 'swap') and 'kucoin' (market 'spot'); market — ``ex.market_type``.

- Futures, stop entry: the regular Add Order ``POST /api/v1/orders`` (https://www.kucoin.com/docs-new/api-3470235) with
  ``stop`` up/down (buy → up, sell → down), ``stopPrice``, ``stopPriceType`` TP (last) / MP (mark) / IP (index),
  ``type`` market | limit (+ ``price``), ``size`` (lots), ``leverage`` (required for an opening order), ``marginMode``,
  ``clientOid`` (required, <= 40). Pending — only ``GET /api/v1/stopOrders`` (api-3470247); reconcile —
  ``GET /api/v1/orders/byClientOid`` "including a stop order" (api-3470352); by id — ``GET /api/v1/orders/{id}``
  (api-3470245); cancel — ``DELETE /api/v1/orders/{orderId}`` (api-3470239; ``DELETE /api/v3/orders`` does not
  cancel stops).
- KuCoin has no trailing stop via the API (neither futures nor spot) — not registered.
- Spot OCO: ``POST /api/v3/oco/order`` (api-3470353) — both legs are limits: ``price`` (take profit), ``stopPrice``
  (trigger), ``limitPrice`` (stop leg limit, required), ``clientOid`` required. Lookup
  ``GET /api/v3/oco/client-order/{clientOid}`` (api-3470358), by id — ``GET /api/v3/oco/order/details/{orderId}``
  (api-3470359, with legs), cancel — ``DELETE /api/v3/oco/order/{orderId}`` (api-3470354, asynchronous).
- Spot, stop entry (spec §5.4): Add Stop Order ``POST /api/v1/stop-order`` (api-3470334) — ``type``, ``stopPrice``,
  ``size``, ``price`` + ``timeInForce`` for limit, ``clientOid``. The request has no ``stop`` (loss / entry) parameter —
  the exchange infers the direction from stopPrice versus the price (inferred, ⚠ not confirmed), no price source (last).
  List ``GET /api/v1/stop-order`` (NEW / TRIGGERED), by id ``GET /api/v1/stop-order/{orderId}``, by clientOid
  ``…/queryOrderByClientOid`` (array), cancel ``DELETE /api/v1/stop-order/{orderId}``. No demo — "not verified".
- Broker tag — the KC-API-PARTNER* headers on every private REST request (set by the transport, ``net/_sig``).
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, OcoOrder, TriggerOrder, register
from bytx.errors import ConfigError, OrderNotFound
from bytx.markets import to_market
from bytx.order_params import CLIENT_ID_FORMATS
from bytx.types import Order

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark', 'index'), ('spot', 'stop_entry'): ('last',)}
register('kucoin', 'swap', {'stop_entry': 'unverified'})
register('kucoin', 'spot', {'oco': 'unverified', 'stop_entry': 'unverified'})

_PRICE_TYPE = {'last': 'TP', 'mark': 'MP', 'index': 'IP'}
_BY = {v: k for k, v in _PRICE_TYPE.items()}


def _data(resp: Any) -> Any:
    return resp.get('data') if isinstance(resp, dict) else None


# ─── futures: stop entry ──────────────────────────────────────────────────────

def parse(d: dict, symbol: str, market: Any) -> Optional[TriggerOrder]:
    """A KuCoin Futures order row → stop entry TriggerOrder; position TP/SL (reduceOnly / closeOrder) and a regular
    order without stop fields — None."""
    if d.get('reduceOnly') or d.get('closeOrder'):
        return None
    stop = str(d.get('stop') or '').lower()
    triggered = bool(d.get('stopTriggered'))
    if stop not in ('up', 'down') and not triggered:
        return None
    size = convert._f(d.get('size'))
    cs = market.contract_size if market is not None else 1.0
    done = str(d.get('status') or '').lower() == 'done'
    status = ('canceled' if d.get('cancelExist') else 'closed') if done else 'open'
    state = 'triggered' if triggered else 'canceled' if done else 'open'
    otype = str(d.get('type') or 'market').lower()
    return TriggerOrder(
        id=str(d.get('id') or d.get('orderId') or ''), client_id=d.get('clientOid') or None, symbol=symbol,
        side=str(d.get('side') or '').lower() or None, type=otype, status=status,  # type: ignore[arg-type]
        price=convert._f(d.get('price')) if otype == 'limit' else None, average=convert._f(d.get('avgDealPrice')) or None,
        size=None if size is None else size * cs, filled=None, remaining=None, reduce_only=False, post_only=None,
        time_in_force=d.get('timeInForce') or None, trigger_price=convert._f(d.get('stopPrice')) or None, fee=None,
        fee_currency=None, timestamp=d.get('createdAt'), raw=d, contracts=size, kind='stop_entry',
        trigger_by=_BY.get(str(d.get('stopPriceType') or '')), has_client_id=True, state=state)


def _parse(ex: 'Exchange', d: Any, s: str) -> Optional[TriggerOrder]:
    if not isinstance(d, dict) or d.get('symbol') != ex._ex.market(s)['id']:
        return None
    return parse(d, s, to_market(ex._ex.market(s), ex._ex.id))


async def place_entry(ctx: Ctx) -> TriggerOrder:
    if ctx.ex.market_type == 'spot':
        return await _spot_place(ctx)
    req: dict = {'clientOid': ctx.client_id, 'side': ctx.side, 'symbol': ctx.market.id,
                 'type': 'limit' if ctx.price is not None else 'market', 'size': int(float(ctx.amount())),  # type: ignore[arg-type]
                 'stop': 'up' if ctx.side == 'buy' else 'down', 'stopPrice': ctx.px(ctx.trigger),
                 'stopPriceType': _PRICE_TYPE[ctx.trigger_by], 'reduceOnly': False}
    leverage = ctx.ex._leverage.get(ctx.symbol)   # required: _build_order without leverage raises ConfigError before any request
    if leverage:
        req['leverage'] = int(leverage)
    if ctx.margin_mode:
        req['marginMode'] = ctx.margin_mode.upper()
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
        req['timeInForce'] = (ctx.time_in_force or 'GTC').upper()
    resp = await ctx.ex._call(ctx.c.futuresPrivatePostOrders, req, safe=False)
    data = _data(resp) or {}
    return ctx.order(id=str(data.get('orderId') or ''), client_id=data.get('clientOid') or ctx.client_id,
                     raw={**req, **data})


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    if ex.market_type == 'spot':
        return await _spot_list(ex, s)
    # Get Stop Order List — untriggered stops only; pages currentPage / pageSize <= 1000
    from bytx.exchanges.kucoin.orders import open_rows
    request = {'symbol': ex._ex.market(s)['id']} if s else {}
    rows = await open_rows(lambda req: ex._call(ex._ex.futuresPrivateGetStopOrders, req), request)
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
        try:
            resp = await ex._call(ex._ex.privateGetStopOrderQueryOrderByClientOid,
                                  {'clientOid': client_id, 'symbol': ex._ex.market(s)['id']})
        except OrderNotFound:
            return None
        rows = _data(resp)
        return next((o for d in (rows if isinstance(rows, list) else []) if (o := _spot_parse(ex, d, s))), None)
    try:
        resp = await ex._call(ex._ex.futuresPrivateGetOrdersByClientOid, {'clientOid': client_id})
    except OrderNotFound:
        return None
    return _parse(ex, _data(resp), s)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    spot = ex.market_type == 'spot'
    fn = ex._ex.privateGetStopOrderOrderId if spot else ex._ex.futuresPrivateGetOrdersOrderId
    try:
        resp = await ex._call(fn, {'orderId': str(order_id)})
    except OrderNotFound:
        resp = None
    o = (_spot_parse if spot else _parse)(ex, _data(resp), s)
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    return o


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a stop entry of this symbol, not a TP/SL and not a regular order
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    fn = ex._ex.privateDeleteStopOrderOrderId if ex.market_type == 'spot' else ex._ex.futuresPrivateDeleteOrdersOrderId
    await ex._call(fn, {'orderId': o.id}, safe=False)
    o.status, o.state = 'canceled', 'canceled'
    return o


# ─── spot: OCO ─────────────────────────────────────────────────────────────────

_OCO_STATE = {'NEW': 'open', 'TRIGGERED': 'open', 'DONE': 'done', 'CANCELLED': 'canceled', 'CANCELED': 'canceled'}
_LEG_STATUS = {'NEW': 'open', 'TRIGGERED': 'open', 'DONE': 'closed', 'CANCELLED': 'canceled', 'CANCELED': 'canceled'}


# ─── spot: stop entry ─────────────────────────────────────────────────────────

_SPOT_PAGE = 500    # Get Stop Orders List: pageSize 10–500
_SPOT_PAGES = 10


def parse_spot(d: dict, symbol: str) -> Optional[TriggerOrder]:
    """A spot stop order row → stop entry; OCO and other kinds (stop ≠ loss / entry) — None."""
    if str(d.get('stop') or 'loss').lower() not in ('loss', 'entry'):
        return None
    otype = str(d.get('type') or 'market').lower()
    state = 'triggered' if str(d.get('status') or '').upper() == 'TRIGGERED' or d.get('stopTriggerTime') else 'open'
    size = convert._f(d.get('size')) or None
    return TriggerOrder(
        id=str(d.get('id') or d.get('orderId') or ''), client_id=d.get('clientOid') or None, symbol=symbol,
        side=str(d.get('side') or '').lower() or None, type='limit' if otype == 'limit' else 'market',  # type: ignore
        status='closed' if state == 'triggered' else 'open', price=convert._f(d.get('price')) or None
        if otype == 'limit' else None, average=None, size=size, filled=None, remaining=None, reduce_only=False,
        post_only=None, time_in_force=d.get('timeInForce') or None, trigger_price=convert._f(d.get('stopPrice')) or None,
        fee=None, fee_currency=None, timestamp=d.get('createdAt'), raw=d, contracts=size, kind='stop_entry',
        trigger_by='last', has_client_id=True, state=state)


def _spot_parse(ex: 'Exchange', d: Any, s: str) -> Optional[TriggerOrder]:
    if not isinstance(d, dict) or d.get('symbol') != ex._ex.market(s)['id']:
        return None
    return parse_spot(d, s)


async def _spot_place(ctx: Ctx) -> TriggerOrder:
    req: dict = {'clientOid': ctx.client_id, 'side': ctx.side, 'symbol': ctx.market.id,
                 'type': 'limit' if ctx.price is not None else 'market', 'size': ctx.amount(),
                 'stopPrice': ctx.px(ctx.trigger), 'tradeType': 'TRADE'}
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
        req['timeInForce'] = (ctx.time_in_force or 'GTC').upper()
    resp = await ctx.ex._call(ctx.c.privatePostStopOrder, req, safe=False)
    data = _data(resp) or {}
    return ctx.order(id=str(data.get('orderId') or ''), client_id=ctx.client_id, raw={**req, **data})


async def _spot_list(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    out: list[TriggerOrder] = []
    for page in range(1, _SPOT_PAGES + 1):
        req: dict = {'currentPage': page, 'pageSize': _SPOT_PAGE, 'tradeType': 'TRADE'}
        if s:
            req['symbol'] = ex._ex.market(s)['id']
        data = _data(await ex._call(ex._ex.privateGetStopOrder, req))
        items = (data.get('items') or []) if isinstance(data, dict) else []
        for d in items:
            ms = (getattr(ex._ex, 'markets_by_id', None) or {}).get(str(d.get('symbol'))) or []
            sym = next((m['symbol'] for m in ms if m.get('spot')), None)
            o = parse_spot(d, sym) if sym and (not s or sym == s) else None
            if o is not None and o.state == 'open':
                out.append(o)
        total = convert._f(data.get('totalPage')) if isinstance(data, dict) else None
        if not items or (total is not None and page >= total) or (total is None and len(items) < _SPOT_PAGE):
            break
    return out


def check_oco(ctx: Ctx) -> None:
    if ctx.stop_limit_price is None:
        raise ConfigError('KuCoin OCO: the stop leg is limit only — stop_limit_price (limitPrice) is required',
                          exchange=ctx.ex.name)
    if not CLIENT_ID_FORMATS['kucoin'].fullmatch(ctx.client_id or ''):
        raise ConfigError(f'KuCoin OCO: client_id {ctx.client_id!r} — up to 40 characters [A-Za-z0-9_-]',
                          exchange=ctx.ex.name)


def _leg(d: dict, s: str) -> Order:
    size = convert._f(d.get('size'))
    return Order(id=str(d.get('id') or ''), client_id=None, symbol=s, side=str(d.get('side') or '').lower() or None,  # type: ignore[arg-type]
                 type='limit', status=_LEG_STATUS.get(str(d.get('status') or '').upper()),  # type: ignore[arg-type]
                 price=convert._f(d.get('price')), average=None, size=size, filled=None, remaining=None,
                 reduce_only=None, post_only=None, time_in_force=None, trigger_price=convert._f(d.get('stopPrice')),
                 fee=None, fee_currency=None, timestamp=None, raw=d, contracts=size)


def parse_oco(d: Any, s: str, side: str = '') -> OcoOrder:
    d = d if isinstance(d, dict) else {}
    legs = tuple(_leg(x, s) for x in d.get('orders') or [] if isinstance(x, dict))
    return OcoOrder(id=str(d.get('orderId') or ''), client_id=d.get('clientOid') or None, symbol=s,
                    side=side or next((o.side for o in legs if o.side), '') or '', legs=legs,
                    state=_OCO_STATE.get(str(d.get('status') or '').upper()), timestamp=d.get('orderTime'), raw=d)


async def place_oco(ctx: Ctx) -> OcoOrder:
    req = {'clientOid': ctx.client_id, 'side': ctx.side, 'symbol': ctx.market.id, 'price': ctx.px(ctx.price),
           'size': ctx.amount(), 'stopPrice': ctx.px(ctx.trigger), 'limitPrice': ctx.px(ctx.stop_limit_price),
           'tradeType': 'TRADE'}
    resp = await ctx.ex._call(ctx.c.privatePostOcoOrder, req, safe=False)
    data = _data(resp) or {}
    return parse_oco({'orderId': data.get('orderId'), 'clientOid': ctx.client_id, 'status': 'NEW', **data},
                     ctx.symbol, ctx.side)


def _same_symbol(ex: 'Exchange', d: Any, s: str) -> bool:
    return isinstance(d, dict) and d.get('symbol') in (None, ex._ex.market(s)['id'])


async def oco_by_client_id(ex: 'Exchange', s: str, client_id: str) -> Optional[OcoOrder]:
    try:
        resp = await ex._call(ex._ex.privateGetOcoClientOrderClientOid, {'clientOid': client_id})
    except OrderNotFound:
        return None
    d = _data(resp)
    return parse_oco(d, s) if d and _same_symbol(ex, d, s) else None


async def oco_by_id(ex: 'Exchange', s: str, order_id: str) -> OcoOrder:
    try:
        d = _data(await ex._call(ex._ex.privateGetOcoOrderDetailsOrderId, {'orderId': str(order_id)}))
    except OrderNotFound:
        d = None
    if not d or not _same_symbol(ex, d, s):
        raise OrderNotFound(f'OCO {order_id} ({s}) not found', exchange=ex.name)
    return parse_oco(d, s)


async def cancel_oco(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> OcoOrder:
    # read first: the symbol must match (cancel by id does not check the symbol)
    o = await oco_by_id(ex, s, order_id) if order_id else await oco_by_client_id(ex, s, client_id)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'OCO {s} client_id {client_id} not found', exchange=ex.name)
    resp = await ex._call(ex._ex.privateDeleteOcoOrderOrderId, {'orderId': o.id}, safe=False)
    # docs: cancel is asynchronous — cancelledOrderIds means 'accepted', the result comes via the status
    if (_data(resp) or {}).get('cancelledOrderIds'):
        o.state = 'canceled'
    return o
