"""Bitget USDT-M (Classic v2): stop entry and trailing stop — plan orders.

- ``POST /api/v2/mix/order/place-plan-order``: ``planType=normal_plan`` — stop entry (``orderType`` market / limit +
  ``price``), ``track_plan`` — trailing (``callbackRatio`` in %, "cannot be greater than 10", market only;
  ``triggerPrice`` / ``triggerType`` are required — this is the activation price, ⚠ not confirmed). ``triggerType`` —
  only ``mark_price`` / ``fill_price`` (last), no index. Hedge: ``tradeSide`` open / close, ``side`` — the position
  direction; one-way: ``reduceOnly``. ``clientOid`` — client id (length not given in the docs, bytx <= 50).
- Broker tag — the ``X-CHANNEL-API-CODE`` header, set by the transport (``net/_sig``) on all signed requests.
- List: ``orders-plan-pending`` (normal_plan, track_plan; profit_loss — position TP/SL — not our kind). Reconcile by
  ``clientOid``: pending, then ``orders-plan-history`` with the same planType; ``executeOrderId`` — the spawned order.
- Cancel: ``cancel-plan-order`` with the order's planType; for trailing the cancel docs list only ``moving_plan``
  ("trailing order") — ⚠ not confirmed: ``track_plan`` first (as on the order), if not removed and still alive —
  ``moving_plan``.
- Spot: there is no separate OCO method — not registered (core NotSupported).
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from bytx import convert, outcome
from bytx.conditional import Ctx, TriggerOrder, register
from bytx.errors import ConfigError, ExchangeError, NotSupported, OrderNotFound
from bytx.exchanges.bitget import error_codes
from bytx.exchanges.bitget.tp_sl import _STATES, TRIGGER_TYPES
from bytx.markets import to_market
from bytx.protection import _BITGET_PLAN_PAGE, _BITGET_PLAN_PAGES, _bitget_product

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark'), ('swap', 'trailing'): ('last', 'mark')}
register('bitget', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})   # verified on demo 2026-11-30

_BY = {v: k for k, v in TRIGGER_TYPES.items()}
_PLAN = {'stop_entry': 'normal_plan', 'trailing': 'track_plan'}
_KINDS = {v: k for k, v in _PLAN.items()}
CALLBACK_MAX = 10.0   # Place Trigger Order docs: callbackRatio "the rate cannot be greater than 10"
_ORDER_STATUS = {'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}


def _coin(m: Any) -> str:
    return str((m.raw or {}).get('settle') or 'USDT').upper()


def parse(d: dict, symbol: str, market: Any) -> Optional[TriggerOrder]:
    """An orders-plan-pending / -history row → TriggerOrder; position TP/SL and a closing normal_plan — None."""
    kind = _KINDS.get(str(d.get('planType') or ''))
    trade_side = str(d.get('tradeSide') or '').lower()
    if kind is None or (kind == 'stop_entry' and (trade_side == 'close'
                                                  or str(d.get('reduceOnly') or '').upper() in ('YES', 'TRUE'))):
        return None
    pos = str(d.get('posSide') or '').lower()
    side = str(d.get('side') or '').lower() or None
    if pos in ('long', 'short'):   # hedge: side is the position direction; for trailing the order side is the closing one
        side = ('buy' if pos == 'long' else 'sell') if kind == 'stop_entry' else ('sell' if pos == 'long' else 'buy')
    size = convert._f(d.get('size'))
    cs = market.contract_size if market is not None else 1.0
    state = _STATES.get(str(d.get('planStatus') or ''), 'open')
    trigger = convert._f(d.get('triggerPrice')) or None
    limit = str(d.get('orderType') or '').lower() == 'limit'
    return TriggerOrder(
        id=str(d.get('orderId') or ''), client_id=d.get('clientOid') or None, symbol=symbol, side=side,  # type: ignore[arg-type]
        type='limit' if limit else 'market', status=_ORDER_STATUS[state],  # type: ignore[arg-type]
        price=(convert._f(d.get('price')) or convert._f(d.get('executePrice')) or None) if limit else None,
        average=None, size=size, filled=None, remaining=None, reduce_only=kind == 'trailing', post_only=None,
        time_in_force=None, trigger_price=trigger if kind == 'stop_entry' else None, fee=None, fee_currency=None,
        timestamp=int(convert._f(d.get('cTime')) or 0) or None, raw=d,
        contracts=None if size is None else size / (cs or 1.0), kind=kind,
        trigger_by=_BY.get(str(d.get('triggerType') or '')), callback_pct=convert._f(d.get('callbackRatio')) or None,
        activation_price=trigger if kind == 'trailing' else None,
        position_side=pos if pos in ('long', 'short') else None, has_client_id=True, state=state,
        fill_order_id=str(d.get('executeOrderId') or '') or None)


# ─── placement ────────────────────────────────────────────────────────────────

def _base(ctx: Ctx, plan: str) -> dict:
    return {'planType': plan, 'symbol': ctx.market.id, 'productType': _bitget_product(ctx.market),
            'marginMode': 'isolated' if ctx.margin_mode == 'isolated' else 'crossed', 'marginCoin': _coin(ctx.market),
            'size': ctx.amount(), 'triggerType': TRIGGER_TYPES[ctx.trigger_by], 'clientOid': ctx.client_id}


async def _create(ctx: Ctx, req: dict) -> TriggerOrder:
    resp = await ctx.ex._call(ctx.c.privateMixPostV2MixOrderPlacePlanOrder, req, safe=False)
    data = resp.get('data') if isinstance(resp, dict) else None
    data = data if isinstance(data, dict) else {}
    return ctx.order(id=str(data.get('orderId') or ''), client_id=data.get('clientOid') or ctx.client_id,
                     raw={**req, **data})


async def place_entry(ctx: Ctx) -> TriggerOrder:
    if ctx.time_in_force is not None:
        raise NotSupported('Bitget: time_in_force for a plan order is not described in the Place Trigger Order docs',
                           exchange=ctx.ex.name)
    req = {**_base(ctx, 'normal_plan'), 'triggerPrice': ctx.px(ctx.trigger), 'side': ctx.side,
           'orderType': 'limit' if ctx.price is not None else 'market'}
    if ctx.price is not None:
        req['price'] = ctx.px(ctx.price)
    if ctx.hedge:
        req['tradeSide'] = 'open'   # one-way: reduceOnly defaults to no — opening
    return await _create(ctx, req)


def check_trailing(ctx: Ctx) -> None:
    if ctx.callback is not None:
        raise NotSupported('Bitget: the trailing callback is percent only (callback_pct), not in price',
                           exchange=ctx.ex.name)
    if ctx.callback_pct > CALLBACK_MAX:  # type: ignore[operator]
        raise ConfigError(f'Bitget: callback_pct at most {CALLBACK_MAX:g} %, not {ctx.callback_pct}',
                          exchange=ctx.ex.name)
    if ctx.activation_price is None:
        raise ConfigError('Bitget: trailing requires activation_price (track_plan triggerPrice is required by the docs)',
                          exchange=ctx.ex.name)


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        ctx.contracts = await ctx.position_contracts()   # size is required
    req = {**_base(ctx, 'track_plan'), 'triggerPrice': ctx.px(ctx.activation_price),
           'callbackRatio': f'{ctx.callback_pct:g}', 'orderType': 'market'}
    if ctx.hedge:   # hedge: side is the position direction, tradeSide close (Batch Order docs: close long — buy + close)
        req.update(side='buy' if ctx.position_side == 'long' else 'sell', tradeSide='close')
    else:
        req.update(side=ctx.side, reduceOnly='YES')
    return await _create(ctx, req)


# ─── reading ──────────────────────────────────────────────────────────────────

async def _rows(ex: 'Exchange', history: bool, req: dict) -> list[dict]:
    fn = ex._ex.privateMixGetV2MixOrderOrdersPlanHistory if history else ex._ex.privateMixGetV2MixOrderOrdersPlanPending
    resp = await ex._call(fn, req)
    data = resp.get('data') if isinstance(resp, dict) else None
    return (data.get('entrustedList') or []) if isinstance(data, dict) else []


def _sym(ex: 'Exchange', d: dict) -> Optional[str]:
    try:
        sym = ex._ex.safe_symbol(str(d.get('symbol') or '').upper(), None, None, 'swap')
    except Exception:  # noqa: BLE001 — a foreign symbol outside the client's markets
        return None
    return sym if sym in ex._ex.markets else None


def _parse(ex: 'Exchange', d: dict, s: str) -> Optional[TriggerOrder]:
    return parse(d, s, to_market(ex._ex.market(s), 'bitget'))


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    m = to_market(ex._ex.market(s), 'bitget') if s else None
    out: list[TriggerOrder] = []
    for plan in _PLAN.values():
        cursor: Optional[str] = None
        for _ in range(_BITGET_PLAN_PAGES):
            req = {'productType': _bitget_product(m) if m else 'USDT-FUTURES', 'planType': plan,
                   'limit': str(_BITGET_PLAN_PAGE)}
            if m:
                req['symbol'] = m.id
            if cursor:
                req['idLessThan'] = cursor
            resp = await ex._call(ex._ex.privateMixGetV2MixOrderOrdersPlanPending, req)
            data = resp.get('data') if isinstance(resp, dict) else None
            data = data if isinstance(data, dict) else {}
            rows = data.get('entrustedList') or []
            for d in rows:
                sym = _sym(ex, d)
                o = _parse(ex, d, sym) if sym and (not s or sym == s) else None
                if o is not None:
                    out.append(o)
            nxt = str(data.get('endId') or '')
            if len(rows) < _BITGET_PLAN_PAGE or not nxt or nxt == cursor:
                break
            cursor = nxt
    return out


async def _find(ex: 'Exchange', s: str, key: str, value: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    # docs: planType is required and must match the order; orderId "or" clientOid; live ones first, then history
    m = to_market(ex._ex.market(s), 'bitget')
    plans = [_PLAN[kind]] if kind else list(_PLAN.values())
    for history in (False, True):
        for plan in plans:
            for d in await _rows(ex, history, {'symbol': m.id, 'productType': _bitget_product(m), 'planType': plan,
                                               key: value}):
                if str(d.get(key) or '') == value:
                    o = _parse(ex, d, s)
                    if o is not None:
                        return o
    return None


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    return await _find(ex, s, 'clientOid', client_id, kind)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    o = await _find(ex, s, 'orderId', str(order_id), None)
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    return o


# ─── cancel ───────────────────────────────────────────────────────────────────

async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a stop entry / trailing stop of this symbol (parse does not return position TP/SL)
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    if o.state != 'open':
        raise OrderNotFound(f'bitget plan order {o.id}: no longer awaiting its trigger ({o.state})', exchange=ex.name)
    m = to_market(ex._ex.market(s), 'bitget')
    # demo 2026-11-04 (demo_cancel_lists.json): a different planType — code 00000, both lists empty, the order is alive
    plans = [_PLAN[o.kind]] + (['moving_plan'] if o.kind == 'trailing' else [])
    for plan in plans:
        resp = await ex._call(ex._ex.privateMixPostV2MixOrderCancelPlanOrder, {
            'symbol': m.id, 'productType': _bitget_product(m), 'marginCoin': _coin(m), 'planType': plan,
            'orderIdList': [{'orderId': o.id}]}, safe=False)
        data = resp.get('data') if isinstance(resp, dict) else None
        data = data if isinstance(data, dict) else {}
        if any(str((r or {}).get('orderId')) == o.id for r in data.get('successList') or []):
            o.status, o.state = 'canceled', 'canceled'
            return o
        failed = next((r for r in data.get('failureList') or [] if str((r or {}).get('orderId')) == o.id), None)
        if failed is not None:
            code = str(failed.get('errorCode') or '') or None
            text = f'bitget cancel-plan-order {o.id}: {failed.get("errorMsg") or code or "failureList"}'
            if code in error_codes.ORDER_NOT_OPEN:
                raise OrderNotFound(text, exchange=ex.name, code=code)
            raise outcome.refine(ex._ex.id, ExchangeError(text, exchange=ex.name, code=code))
        try:
            now: Optional[TriggerOrder] = await by_id(ex, s, o.id)
        except OrderNotFound:
            now = None
        if now is not None and now.state == 'canceled':
            return now
        if now is not None and now.state == 'triggered':
            raise OrderNotFound(f'bitget plan order {o.id}: already triggered', exchange=ex.name)
        if now is None:
            break
    raise ExchangeError(f'bitget cancel-plan-order {o.id}: cancel not confirmed (successList empty, planType '
                        f'{", ".join(plans)})', exchange=ex.name, details={'order_id': o.id})
