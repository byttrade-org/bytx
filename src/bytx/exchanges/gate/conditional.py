"""Gate USDT-M: stop entry (price-triggered order) and trailing stop (autoorder trail).

Models — the official SDK https://github.com/gate/gateapi-python (v4.106.184, from the same APIv4 spec):

- stop entry: ``POST /futures/{settle}/price_orders`` (FuturesPriceTriggeredOrder) without ``order_type`` (it exists
  only on position TP/SL), ``initial`` {contract, size "+ buy / − sell", price "0 — market" + tif ioc, otherwise a gtc
  limit, reduce_only false}, ``trigger`` {strategy_type 0, price_type "0 last, 1 mark, 2 index", price, rule 1 >= / 2 <=}.
  No user id (``initial.text`` is "The source of the order") — reconciled by fields (``recent``).
  List — ``GET price_orders?status=open|finished``, cancel — ``DELETE price_orders/{id}``, ``trade_id`` — the order
  after the trigger;
- trailing (v4.106.20+): ``POST /futures/{settle}/autoorder/v1/trail/create`` (CreateTrailOrder): signed amount,
  activation_price "0 — immediately", is_gte, price_type **"1 latest, 2 index, 3 mark"** (unlike price_orders),
  price_offset "0.1 or 0.1%", reduce_only, ``text`` — our own id "t-…" (format checked by check_client_id). Responses —
  an envelope {code, message, data}: create → data.id, detail → data.order, list → data.orders. No lookup by ``text`` —
  iterate ``trail/list``; stop — ``trail/stop`` {id}.

Broker tag — the ``X-Gate-Channel-Id`` header on all REST requests of the instance (net/_sig). Gate in the SDK is
single mode for stop entry and trailing: dual fields (auto_size) are not sent here; position TP/SL in dual mode —
protection._set_gate.
"""
from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.conditional import Ctx, TriggerOrder, register
from bytx.errors import ConfigError, ExchangeError, NotSupported, OrderNotFound
from bytx.exchanges.gate.ccxt_fixes import TEXT_PREFIX, normalize_text, order_status
from bytx.exchanges.gate.tp_sl import PRICE_TYPES, state as price_order_state
from bytx.markets import to_market

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

# spot (spec §5.4): SpotPriceTrigger — only price / rule / expiration, no price type (last)
TRIGGERS = {('swap', 'stop_entry'): ('last', 'mark', 'index'), ('swap', 'trailing'): ('last', 'mark', 'index'),
            ('spot', 'stop_entry'): ('last',)}
# testnet 30.11: the trailing fired (position closed by the exchange, trade_id); spot — place, read, cancel
register('gate', 'swap', {'stop_entry': 'ok', 'trailing': 'ok'})
register('gate', 'spot', {'stop_entry': 'ok'})
SENDS_CLIENT_ID = {'stop_entry': False}

TRAIL_PRICE_TYPES = {'last': 1, 'index': 2, 'mark': 3}   # CreateTrailOrder.price_type
_TRAIL_BY = {v: k for k, v in TRAIL_PRICE_TYPES.items()}
_PRICE_BY = {v: k for k, v in PRICE_TYPES.items()}
_TRAIL = '{settle}/autoorder/v1/trail/'
_HISTORY_S = 365 * 86400   # trail/list history window: testnet 2026-12-09 accepted 365 days


def _settle(ex: 'Exchange', s: Optional[str]) -> str:
    return str(ex._ex.market(s).get('settleId') or 'usdt').lower() if s else 'usdt'


def _symbol(ex: 'Exchange', contract: Any) -> Optional[str]:
    for m in (getattr(ex._ex, 'markets_by_id', None) or {}).get(str(contract)) or []:
        if m.get('swap'):
            return m['symbol']
    return None


def _ms(value: Any) -> Optional[int]:
    t = convert._f(value)
    if not t:
        return None
    if t >= 1e14:   # trail *_precise: docs say «seconds.microseconds», testnet 2026-12-09 — integer µs, no dot
        return int(t // 1000)
    return int(t * 1000) if t < 1e12 else int(t)   # price_orders, trail created_at — seconds


def _envelope(resp: Any, ex: 'Exchange', what: str) -> Any:
    """The autoorder envelope {code, message, data}: code != 0 — an exchange error (HTTP 200)."""
    if not isinstance(resp, dict):
        raise ExchangeError(f'gate {what}: unexpected response {resp!r}', exchange=ex.name)
    code = resp.get('code')
    if code not in (None, 0, '0'):
        raise ExchangeError(f'gate {what}: {resp.get("message") or code}', exchange=ex.name, code=str(code))
    return resp.get('data')


# ─── stop entry: price_orders ──────────────────────────────────────────────────

def parse_price_order(d: dict, s: str, market: Any) -> Optional[TriggerOrder]:
    """FuturesPriceTriggeredOrder → TriggerOrder; position TP/SL (order_type, close, reduce_only) — None."""
    initial: dict = d['initial'] if isinstance(d.get('initial'), dict) else {}
    trigger: dict = d['trigger'] if isinstance(d.get('trigger'), dict) else {}
    if d.get('order_type') or initial.get('close') or initial.get('reduce_only') or initial.get('is_reduce_only'):
        return None
    size = convert._f(initial.get('size')) or 0.0
    if not size:
        return None
    contracts = abs(size)
    price = convert._f(initial.get('price')) or None
    st = price_order_state(d)
    fill: Optional[str] = str(d.get('trade_id') or '')
    fill = fill if fill not in ('', '0') else None
    try:
        by = _PRICE_BY.get(int(trigger.get('price_type') or 0))
    except (TypeError, ValueError):
        by = None
    return TriggerOrder(
        id=str(d.get('id') or ''), client_id=None, symbol=s, side='buy' if size > 0 else 'sell',
        type='limit' if price else 'market', status=order_status(d) or 'open',  # type: ignore[arg-type]
        price=price, average=None, size=contracts * market.contract_size, filled=None, remaining=None,
        reduce_only=False, post_only=None, time_in_force=initial.get('tif') or None,
        trigger_price=convert._f(trigger.get('price')) or None, fee=None, fee_currency=None,
        timestamp=_ms(d.get('create_time')), raw=d, contracts=contracts, kind='stop_entry', trigger_by=by,
        has_client_id=False, state=st, fill_order_id=fill)


def check_entry(ctx: Ctx) -> None:
    if not ctx.market.is_contract and ctx.side == 'buy' and ctx.price is None:
        # SpotPricePutOrder.amount: for a market buy it is the quote amount (testnet 30.11 took 0.006 as USDT)
        raise NotSupported('Gate spot: a triggered market buy is by USDT amount only, not in coins; '
                           'set price (stop-limit)', exchange=ctx.ex.name)


async def place_entry(ctx: Ctx) -> TriggerOrder:
    tif = 'ioc' if ctx.price is None else (ctx.time_in_force or 'gtc').lower()
    if tif not in ('gtc', 'ioc'):
        raise ConfigError(f'gate: stop entry time_in_force — gtc or ioc, not {ctx.time_in_force!r}',
                          exchange=ctx.ex.name)
    if not ctx.market.is_contract:
        return await _spot_place(ctx, tif)
    contracts = int(round(float(ctx.amount())))  # type: ignore[arg-type]
    initial = {'contract': ctx.market.id, 'size': contracts if ctx.side == 'buy' else -contracts,
               'price': '0' if ctx.price is None else ctx.px(ctx.price), 'tif': tif, 'reduce_only': False}
    # rule "1: >= Trigger.Price (must > last)", "2: <= (must < last)": buy — breakout up, sell — down
    req = {'settle': _settle(ctx.ex, ctx.symbol), 'initial': initial,
           'trigger': {'strategy_type': 0, 'price_type': PRICE_TYPES[ctx.trigger_by], 'price': ctx.px(ctx.trigger),
                       'rule': 1 if ctx.side == 'buy' else 2}}
    resp = await ctx.ex._call(ctx.c.privateFuturesPostSettlePriceOrders, req, safe=False)
    data = resp if isinstance(resp, dict) else {}
    return ctx.order(id=str(data.get('id_string') or data.get('id') or ''), raw={**req, **data},
                     has_client_id=False)


async def _price_orders(ex: 'Exchange', s: Optional[str], status: str) -> list[TriggerOrder]:
    params: dict = {'settle': _settle(ex, s), 'status': status}
    if s:
        params['contract'] = ex._ex.market(s)['id']
    rows = await ex._call(ex._ex.privateFuturesGetSettlePriceOrders, params)
    out = []
    for d in rows if isinstance(rows, list) else []:
        sym = _symbol(ex, (d.get('initial') or {}).get('contract')) if isinstance(d, dict) else None
        if sym is None or (s and sym != s):
            continue
        o = parse_price_order(d, sym, to_market(ex._ex.market(sym), 'gate'))
        if o is not None:
            out.append(o)
    return out


# ─── trailing: autoorder/v1/trail ──────────────────────────────────────────────

def parse_trail(d: dict, s: str, market: Any) -> TriggerOrder:
    amount = convert._f(d.get('amount')) or 0.0
    offset = str(d.get('price_offset') or '')
    pct = convert._f(offset[:-1]) if offset.endswith('%') else None
    fill: Optional[str] = str(d.get('suborder_id') or '')
    fill = fill if fill not in ('', '0') else None
    status = str(d.get('status') or '').lower()
    st = 'open' if status == 'open' else ('triggered' if fill else 'canceled') if status == 'finished' else None
    text = str(d.get('text') or '')
    try:
        by = _TRAIL_BY.get(int(d.get('price_type') or 0))
    except (TypeError, ValueError):
        by = None
    side = 'buy' if amount > 0 else 'sell'
    return TriggerOrder(
        id=str(d.get('id') or ''), client_id=text if text.startswith(TEXT_PREFIX) else None,  # 'apiv4' — not our id
        symbol=s, side=side, type='market',  # type: ignore[arg-type]
        status={'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}.get(st or '', 'open'),  # type: ignore
        price=None, average=None, size=abs(amount) * market.contract_size or None, filled=None, remaining=None,
        reduce_only=bool(d.get('reduce_only')), post_only=None, time_in_force=None,
        trigger_price=convert._f(d.get('trigger_price')) or None, fee=None, fee_currency=None,
        timestamp=_ms(d.get('created_at_precise') or d.get('create_time') or d.get('created_at')), raw=d,
        contracts=abs(amount) or None, kind='trailing', trigger_by=by, callback_pct=pct,
        callback=None if pct is not None else convert._f(offset) or None,
        activation_price=convert._f(d.get('activation_price')) or None,
        position_side='long' if side == 'sell' else 'short', has_client_id=True, state=st, fill_order_id=fill)


async def place_trailing(ctx: Ctx) -> TriggerOrder:
    if ctx.contracts is None:
        ctx.contracts = await ctx.position_contracts()   # amount is required
    amount = ctx.amount()
    offset = f'{ctx.callback_pct:g}%' if ctx.callback_pct is not None else ctx.px(ctx.callback)
    req = {'settle': _settle(ctx.ex, ctx.symbol), 'contract': ctx.market.id,
           'amount': amount if ctx.side == 'buy' else f'-{amount}',
           'activation_price': ctx.px(ctx.activation_price) if ctx.activation_price is not None else '0',
           # a long is closed by a sell: activates when the price rises to activation_price; a short — when it falls
           'is_gte': ctx.side == 'sell', 'price_type': TRAIL_PRICE_TYPES[ctx.trigger_by], 'price_offset': offset,
           'reduce_only': True, 'text': normalize_text(ctx.client_id)}  # type: ignore[arg-type]
    resp = await ctx.ex._call(ctx.c.request, _TRAIL + 'create', ['private', 'futures'], 'POST', req, safe=False)
    data = _envelope(resp, ctx.ex, 'trail/create')
    oid = data.get('id') if isinstance(data, dict) else None
    return ctx.order(id=str(oid or ''), client_id=ctx.client_id, raw=resp, type='market')


async def _trails(ex: 'Exchange', s: Optional[str], finished: bool, pages: int = 5) -> list[TriggerOrder]:
    out: list[TriggerOrder] = []
    for page in range(1, pages + 1):
        params: dict = {'settle': _settle(ex, s), 'is_finished': 'true' if finished else 'false', 'page_num': page,
                        'page_size': 100}
        if finished:   # testnet 2026-12-09: history without start_at and end_at (seconds) — code -1 «Invalid request»
            now = int(time.time())
            params.update(start_at=now - _HISTORY_S, end_at=now + 60)
        if s:
            params['contract'] = ex._ex.market(s)['id']
        data = _envelope(await ex._call(ex._ex.request, _TRAIL + 'list', ['private', 'futures'], 'GET', params),
                         ex, 'trail/list')
        rows = (data or {}).get('orders') if isinstance(data, dict) else None
        rows = rows if isinstance(rows, list) else []
        for d in rows:
            sym = _symbol(ex, d.get('contract')) if isinstance(d, dict) else None
            if sym is not None and (not s or sym == s):
                out.append(parse_trail(d, sym, to_market(ex._ex.market(sym), 'gate')))
        if len(rows) < 100:
            break
    return out


async def _trail_detail(ex: 'Exchange', s: str, oid: str) -> Optional[TriggerOrder]:
    try:
        resp = await ex._call(ex._ex.request, _TRAIL + 'detail', ['private', 'futures'], 'GET',
                              {'settle': _settle(ex, s), 'id': oid})
        data = _envelope(resp, ex, 'trail/detail')
    except (OrderNotFound, ExchangeError):
        return None
    d = (data or {}).get('order') if isinstance(data, dict) else None
    if not isinstance(d, dict) or d.get('contract') != ex._ex.market(s)['id'] or str(d.get('id')) != oid:
        return None
    return parse_trail(d, s, to_market(ex._ex.market(s), 'gate'))


# ─── reading, reconciliation, cancel ──────────────────────────────────────────

async def list_open(ex: 'Exchange', s: Optional[str]) -> list[TriggerOrder]:
    if ex.market_type == 'spot':
        return await _spot_orders(ex, s, 'open')
    return [*await _price_orders(ex, s, 'open'), *await _trails(ex, s, False)]


async def recent(ex: 'Exchange', s: str, kind: str) -> list[TriggerOrder]:
    """Stop entry without a client id: pending + finished (it may have triggered / been cancelled during the timeout)."""
    if ex.market_type == 'spot':
        return [*await _spot_orders(ex, s, 'open'), *await _spot_orders(ex, s, 'finished')]
    return [*await _price_orders(ex, s, 'open'), *await _price_orders(ex, s, 'finished')]


async def by_client_id(ex: 'Exchange', s: str, client_id: str, kind: Optional[str]) -> Optional[TriggerOrder]:
    if kind == 'stop_entry':
        return None   # price_orders have no client id
    text = normalize_text(client_id)
    for finished in (False, True):
        for o in await _trails(ex, s, finished):
            if o.raw.get('text') == text:
                return o
    return None


async def by_id(ex: 'Exchange', s: str, order_id: str) -> TriggerOrder:
    oid = str(order_id)
    if ex.market_type == 'spot':
        try:
            row = await ex._call(ex._ex.privateSpotGetPriceOrdersOrderId, {'order_id': oid})
        except OrderNotFound:
            row = None
        o = parse_spot(row, s) if isinstance(row, dict) and row.get('market') == ex._ex.market(s)['id'] else None
        if o is None:
            raise OrderNotFound(f'conditional order {oid} ({s}) not found', exchange=ex.name)
        return o
    if oid.isdigit():
        try:
            row = await ex._call(ex._ex.privateFuturesGetSettlePriceOrdersOrderId,
                                 {'settle': _settle(ex, s), 'order_id': oid})
        except OrderNotFound:
            row = None
        except ExchangeError as e:
            # testnet 2026-11-30: a trailing id here gives 1034 AUTO_ORDER_NOT_FOUND, not 404: look in trail/detail
            if 'AUTO_ORDER_NOT_FOUND' not in str(e):   # the label; code 1034 is not described in the docs
                raise
            row = None
        if isinstance(row, dict) and (row.get('initial') or {}).get('contract') == ex._ex.market(s)['id'] \
                and str(row.get('id')) == oid:
            o = parse_price_order(row, s, to_market(ex._ex.market(s), 'gate'))
            if o is not None:
                return o
    o = await _trail_detail(ex, s, oid)
    if o is None:
        raise OrderNotFound(f'conditional order {oid} ({s}) not found', exchange=ex.name)
    return o


async def cancel(ex: 'Exchange', s: str, order_id: Optional[str], client_id: Optional[str]) -> TriggerOrder:
    # read first: cancel only a stop entry / trailing stop of this contract (by_id does not return position TP/SL)
    o = await by_id(ex, s, order_id) if order_id else await by_client_id(ex, s, client_id, None)  # type: ignore
    if o is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    if ex.market_type == 'spot':
        await ex._call(ex._ex.privateSpotDeletePriceOrdersOrderId, {'order_id': o.id}, safe=False)
    elif o.kind == 'stop_entry':
        await ex._call(ex._ex.privateFuturesDeleteSettlePriceOrdersOrderId,
                       {'settle': _settle(ex, s), 'order_id': o.id}, safe=False)
    else:
        _envelope(await ex._call(ex._ex.request, _TRAIL + 'stop', ['private', 'futures'], 'POST',
                                 {'settle': _settle(ex, s), 'id': int(o.id)}, safe=False), ex, 'trail/stop')
    o.status, o.state = 'canceled', 'canceled'
    return o


# ─── spot: stop entry (spec §5.4) ─────────────────────────────────────────────
# POST /spot/price_orders: market, trigger {price, rule ">=" / "<="}, put {type, side, price "0" for market, amount,
# account normal, time_in_force gtc / ioc}; no client id (put.text is the source) — reconcile by fields. testnet 30.11:
# status open / canceled; expiration is not sent (optional since v4.106.17).

_SPOT_STATE = {'open': 'open', 'finish': 'triggered', 'finished': 'triggered', 'cancelled': 'canceled',
               'canceled': 'canceled', 'expired': 'canceled', 'failed': 'canceled'}


def parse_spot(d: dict, s: str) -> Optional[TriggerOrder]:
    put: dict = d['put'] if isinstance(d.get('put'), dict) else {}
    trigger: dict = d['trigger'] if isinstance(d.get('trigger'), dict) else {}
    side = str(put.get('side') or '').lower()
    if side not in ('buy', 'sell'):
        return None
    limit = str(put.get('type') or '').lower() == 'limit'
    # for a market buy, amount is the quote amount, not the size
    qty = convert._f(put.get('amount')) if limit or side == 'sell' else None
    state = _SPOT_STATE.get(str(d.get('status') or '').lower(), 'open')
    fill = str(d.get('fired_order_id') or '')
    return TriggerOrder(
        id=str(d.get('id') or ''), client_id=None, symbol=s, side=side, type='limit' if limit else 'market',  # type: ignore
        status={'open': 'open', 'triggered': 'closed', 'canceled': 'canceled'}[state],  # type: ignore[arg-type]
        price=convert._f(put.get('price')) or None if limit else None, average=None, size=qty, filled=None,
        remaining=None, reduce_only=False, post_only=None, time_in_force=put.get('time_in_force') or None,
        trigger_price=convert._f(trigger.get('price')) or None, fee=None, fee_currency=None,
        timestamp=_ms(d.get('ctime')), raw=d, contracts=qty, kind='stop_entry', trigger_by='last',
        has_client_id=False, state=state, fill_order_id=fill if fill not in ('', '0') else None)


async def _spot_place(ctx: Ctx, tif: str) -> TriggerOrder:
    req = {'market': ctx.market.id,
           'trigger': {'price': ctx.px(ctx.trigger), 'rule': '>=' if ctx.side == 'buy' else '<='},
           'put': {'type': 'limit' if ctx.price is not None else 'market', 'side': ctx.side,
                   'price': ctx.px(ctx.price) if ctx.price is not None else '0', 'amount': ctx.amount(),
                   'account': 'normal', 'time_in_force': tif}}
    resp = await ctx.ex._call(ctx.c.privateSpotPostPriceOrders, req, safe=False)
    data = resp if isinstance(resp, dict) else {}
    o = parse_spot({**req, 'status': 'open', **data}, ctx.symbol)
    assert o is not None
    return o


async def _spot_orders(ex: 'Exchange', s: Optional[str], status: str) -> list[TriggerOrder]:
    params: dict = {'status': status}
    if s:
        params['market'] = ex._ex.market(s)['id']
    rows = await ex._call(ex._ex.privateSpotGetPriceOrders, params)
    out = []
    for d in rows if isinstance(rows, list) else []:
        ms = (getattr(ex._ex, 'markets_by_id', None) or {}).get(str(d.get('market'))) or []
        sym = next((m['symbol'] for m in ms if m.get('spot')), None)
        o = parse_spot(d, sym) if sym and (not s or sym == s) else None
        if o is not None:
            out.append(o)
    return out


__all__ = ['SENDS_CLIENT_ID', 'TRAIL_PRICE_TYPES', 'TRIGGERS', 'parse_price_order', 'parse_trail']
