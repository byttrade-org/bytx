"""OKX v5: perp stop entry and trailing stop, spot OCO — algo orders.

- Placement — ``POST /api/v5/trade/order-algo``: ``ordType=trigger`` (stop entry: ``triggerPx``, ``orderPx`` −1 → market,
  ``triggerPxType`` last / index / mark), ``move_order_stop`` (trailing: ``callbackRatio`` fraction or ``callbackSpread``
  in price, ``activePx``; always market after the trigger), ``oco`` (spot, ``tdMode=cash``).
- ``algoClOrdId`` — ``[A-Za-z0-9]{1,32}`` (the clOrdId format, checked by the core); broker tag — ``tag`` in the body
  (``okx_tag_params``, as for TP/SL in protection.py).
- Reconcile / read — ``GET /api/v5/trade/order-algo?algoClOrdId=|algoId=`` (any state); list —
  ``GET /api/v5/trade/orders-algo-pending`` (one ordType at a time: trigger, move_order_stop); position TP/SL
  (conditional / oco on the perp) do not show up here. Cancel — ``POST /api/v5/trade/cancel-algos`` [{algoId, instId}].
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, OcoOrder, TriggerOrder, register
from bytx.errors import NotSupported, OrderNotFound
from bytx.markets import to_market
from bytx.order_params import okx_tag_params
from bytx.protection import _okx_cancel_algos_items

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

# trailing: the move_order_stop section does not describe a price type — exchange default only (last), field not sent
# spot (spec §5.4): order-algo docs — "triggerPxType … only applicable to SWAP/FUTURES": spot uses last only
TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark', 'index'), ('swap', 'trailing'): ('last',),
            ('spot', 'stop_entry'): ('last',)}
register('okx', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})   # demo 30.11: §8 passed
register('okx', 'spot', {'oco': 'ok', 'stop_entry': 'ok'})   # demo 30.11: spot stop entry — place, read, cancel

_KIND = {'trigger': 'stop_entry', 'move_order_stop': 'trailing'}
# Get algo order details: state live / pause / partially_effective / effective / canceled / order_failed
_STATE = {'live': 'open', 'pause': 'open', 'partially_effective': 'triggered', 'effective': 'triggered',
          'canceled': 'canceled', 'order_failed': 'canceled'}
_STATUS = {'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}
_PAGE = 100     # orders-algo-pending: limit up to 100
_PAGES = 10     # trigger <= 500, move_order_stop <= 50 per account (General Info) — with headroom


def _fill_id(d: dict) -> Optional[str]:
    ids = [str(i) for i in d.get('ordIdList') or [] if i]
    return ids[-1] if ids else (str(d.get('ordId') or '') or None)


def parse(d: dict, symbol: str, market: Any) -> Optional[TriggerOrder]:
    """Algo API row → TriggerOrder; position TP/SL and other kinds (conditional, oco, twap…) — None."""
    kind = _KIND.get(str(d.get('ordType') or ''))
    if kind is None:
        return None
    qty = convert._f(d.get('sz'))
    cs = market.contract_size if market is not None else 1.0
    ord_px = str(d.get('ordPx') or '')
    price = convert._f(ord_px) if kind == 'stop_entry' and ord_px not in ('', '-1') else None
    fill = _fill_id(d)
    state = _STATE.get(str(d.get('state') or ''))
    if state is None and fill:
        state = 'triggered'
    pos = str(d.get('posSide') or '').lower()
    ratio = convert._f(d.get('callbackRatio'))
    return TriggerOrder(
        id=str(d.get('algoId') or ''), client_id=d.get('algoClOrdId') or None, symbol=symbol,
        side=str(d.get('side') or '').lower() or None,  # type: ignore[arg-type]
        type='limit' if price else 'market', status=_STATUS.get(state or 'open', 'open'),  # type: ignore[arg-type]
        price=price, average=None, size=None if qty is None else qty * cs, filled=None, remaining=None,
        reduce_only=kind == 'trailing', post_only=None, time_in_force=None,
        trigger_price=convert._f(d.get('triggerPx')) or None, fee=None, fee_currency=None,
        timestamp=int(convert._f(d.get('cTime')) or 0) or None, raw=d, contracts=qty, kind=kind,
        trigger_by=(str(d.get('triggerPxType') or '') or 'last') if kind == 'stop_entry' else 'last',
        callback_pct=None if ratio is None else ratio * 100, callback=convert._f(d.get('callbackSpread')) or None,
        activation_price=convert._f(d.get('activePx')) or None,
        position_side=pos if pos in ('long', 'short') else None, has_client_id=True, state=state,
        fill_order_id=fill)


def _market(ex: 'Exchange', s: str) -> Any:
    return to_market(ex._ex.market(s), 'okx')


def _td_mode(ctx: Ctx) -> str:
    return 'isolated' if ctx.margin_mode == 'isolated' else 'cross'


async def _create(ctx: Ctx, req: dict) -> dict:
    if ctx.client_id:
        req['algoClOrdId'] = ctx.client_id
    req.update(okx_tag_params(ctx.c))   # broker tag with our code (as for TP/SL, protection._set_okx)
    resp = await ctx.ex._call(ctx.c.private_post_trade_order_algo, req, safe=False)
    data = (resp.get('data') or [{}])[0] if isinstance(resp, dict) else {}
    return {**req, **(data if isinstance(data, dict) else {})}


def _order(ctx: Ctx, merged: dict) -> TriggerOrder:
    return ctx.order(id=str(merged.get('algoId') or ''), client_id=merged.get('algoClOrdId') or ctx.client_id,
                     raw=merged)


def check_entry(ctx: Ctx) -> None:
    if not ctx.market.is_contract and ctx.side == 'buy' and ctx.price is None:
        # demo 2026-11-30: sz of a triggered market buy is always in USDT, the exchange ignores tgtCcy=base_ccy (51020)
        raise NotSupported('OKX spot: a triggered market buy is by USDT amount only, not in coins; '
                           'set price (stop-limit)', exchange=ctx.ex.name)


async def place_entry(ctx: Ctx) -> TriggerOrder:
    if not ctx.market.is_contract:
        # spot: cash, no posSide and no price type
        req = {'instId': ctx.market.id, 'tdMode': 'cash', 'side': ctx.side, 'ordType': 'trigger', 'sz': ctx.amount(),
               'triggerPx': ctx.px(ctx.trigger), 'orderPx': ctx.px(ctx.price) if ctx.price is not None else '-1'}
        return _order(ctx, await _create(ctx, req))
    # ⚠ code 51299 "Trigger orders are not available in the net mode…" versus the docs example with posSide=net — demo
    req = {'instId': ctx.market.id, 'tdMode': _td_mode(ctx), 'side': ctx.side, 'ordType': 'trigger',
           'posSide': ctx.position_side if ctx.hedge else 'net', 'sz': ctx.amount(),
           'triggerPx': ctx.px(ctx.trigger), 'triggerPxType': ctx.trigger_by,
           'orderPx': ctx.px(ctx.price) if ctx.price is not None else '-1'}
    tif = (ctx.time_in_force or '').upper()
    if ctx.price is not None and tif in ('IOC', 'FOK'):
        req['advanceOrdType'] = tif.lower()   # docs: advanceOrdType fok / ioc
    return _order(ctx, await _create(ctx, req))


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        # the docs describe closeFraction only for TP/SL (conditional / oco), not for move_order_stop — a size is needed
        ctx.contracts = await ctx.position_contracts()
    req: dict = {'instId': ctx.market.id, 'tdMode': _td_mode(ctx), 'side': ctx.side, 'ordType': 'move_order_stop',
                 'sz': ctx.amount()}
    if ctx.hedge:
        req['posSide'] = ctx.position_side
    else:
        req.update(posSide='net', reduceOnly='true')   # reduceOnly applies only in net mode
    if ctx.callback_pct is not None:
        req['callbackRatio'] = f'{ctx.callback_pct / 100:.10g}'   # fraction: 0.01 = 1 %
    else:
        req['callbackSpread'] = ctx.px(ctx.callback)
    if ctx.activation_price is not None:
        req['activePx'] = ctx.px(ctx.activation_price)
    return _order(ctx, await _create(ctx, req))


async def _get(ex: 'Exchange', params: dict) -> Optional[dict]:
    try:
        resp = await ex._call(ex._ex.private_get_trade_order_algo, params)
    except OrderNotFound:
        return None
    rows = resp.get('data') if isinstance(resp, dict) else None
    return rows[0] if rows and isinstance(rows[0], dict) else None


async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    spot = ex.market_type == 'spot'
    out: list[TriggerOrder] = []
    for ord_type in (('trigger',) if spot else _KIND):   # no trailing on spot   # docs: only conditional,oco can be comma-joined — the rest one by one
        after: Optional[str] = None
        for _ in range(_PAGES):
            params = {'ordType': ord_type, 'limit': str(_PAGE)}
            params.update({'instId': ex._ex.market(s)['id']} if s else {'instType': 'SPOT' if spot else 'SWAP'})
            if after:
                params['after'] = after
            resp = await ex._call(ex._ex.private_get_trade_orders_algo_pending, params)
            rows = (resp.get('data') or []) if isinstance(resp, dict) else []
            for d in rows:
                market = ex._ex.markets_by_id.get(d.get('instId')) if ex._ex.markets_by_id else None
                sym = market[0]['symbol'] if market else None
                if sym is None or (s and sym != s):
                    continue
                o = parse(d, sym, _market(ex, sym))
                if o is not None:
                    out.append(o)
            if len(rows) < _PAGE:
                break
            after = str(rows[-1].get('algoId') or '')
            if not after:
                break
    return out


def _ours(ex: 'Exchange', s: str, d: Optional[dict], kind: Optional[str]) -> Optional[TriggerOrder]:
    if d is None or d.get('instId') != ex._ex.market(s)['id']:
        return None
    o = parse(d, s, _market(ex, s))
    return o if o is not None and (kind is None or o.kind == kind) else None


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    return _ours(ex, s, await _get(ex, {'algoClOrdId': client_id}), kind)


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    o = _ours(ex, s, await _get(ex, {'algoId': str(order_id)}), None)
    if o is None:
        raise OrderNotFound(f'conditional order {order_id} ({s}) not found', exchange=ex.name)
    return o


async def _cancel_algo(ex: 'Exchange', s: str, algo_id: str) -> None:
    # ⚠ the docs are contradictory: "Cancel unfilled algo orders" vs the example comment "not including … Trailing
    # Stop order" — canceling move_order_stop via cancel-algos is not confirmed (demo)
    resp = await ex._call(ex._ex.private_post_trade_cancel_algos,
                          [{'algoId': algo_id, 'instId': ex._ex.market(s)['id']}])
    [err] = _okx_cancel_algos_items(ex, [algo_id], resp, None)
    if err is not None:
        raise err


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a stop entry / trailing stop of this symbol, not a TP/SL and not another symbol
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    await _cancel_algo(ex, s, o.id)
    o.status, o.state = 'canceled', 'canceled'
    return o


# ─── spot: OCO ─────────────────────────────────────────────────────────────────

_OCO_STATE = {'live': 'open', 'pause': 'open', 'partially_effective': 'done', 'effective': 'done',
              'canceled': 'canceled', 'order_failed': 'canceled'}


def parse_oco(d: dict, s: str) -> Optional[OcoOrder]:
    if str(d.get('ordType') or '') != 'oco':
        return None
    return OcoOrder(id=str(d.get('algoId') or ''), client_id=d.get('algoClOrdId') or None, symbol=s,
                    side=str(d.get('side') or '').lower(), legs=(), state=_OCO_STATE.get(str(d.get('state') or '')),
                    timestamp=int(convert._f(d.get('cTime')) or 0) or None, raw=d)


async def place_oco(ctx: Ctx) -> OcoOrder:
    # take profit is a limit — tpTriggerPx = tpOrdPx = take_profit_price; stop — slOrdPx limit or −1 (market).
    # Price type — the default last (the docs allow only last on SPOT), the field is not sent
    req = {'instId': ctx.market.id, 'tdMode': 'cash', 'side': ctx.side, 'ordType': 'oco', 'sz': ctx.amount(),
           'tpTriggerPx': ctx.px(ctx.price), 'tpOrdPx': ctx.px(ctx.price), 'slTriggerPx': ctx.px(ctx.trigger),
           'slOrdPx': ctx.px(ctx.stop_limit_price) if ctx.stop_limit_price is not None else '-1'}
    if ctx.side == 'buy':
        req['tgtCcy'] = 'base_ccy'   # sz in the base coin (a spot market buy defaults to the quote coin)
    merged = await _create(ctx, req)
    merged.setdefault('state', 'live')
    o = parse_oco(merged, ctx.symbol)
    assert o is not None
    o.client_id = o.client_id or ctx.client_id
    return o


async def oco_by_client_id(ex: 'Exchange', s: str, client_id: str) -> Optional[OcoOrder]:
    d = await _get(ex, {'algoClOrdId': client_id})
    if d is None or d.get('instId') != ex._ex.market(s)['id']:
        return None
    return parse_oco(d, s)


async def oco_by_id(ex: 'Exchange', s: str, order_id: str) -> OcoOrder:
    d = await _get(ex, {'algoId': str(order_id)})
    o = parse_oco(d, s) if d is not None and d.get('instId') == ex._ex.market(s)['id'] else None
    if o is None:
        raise OrderNotFound(f'OCO {order_id} ({s}) not found', exchange=ex.name)
    return o


async def cancel_oco(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> OcoOrder:
    o = await oco_by_id(ex, s, order_id) if order_id else await oco_by_client_id(ex, s, client_id)  # type: ignore[arg-type]
    if o is None:
        raise OrderNotFound(f'OCO {s} client_id {client_id} not found', exchange=ex.name)
    await _cancel_algo(ex, s, o.id)
    o.state = 'canceled'
    return o


# WS: the order channel row matches REST (demo 2026-11-30)
ws_parse = parse
