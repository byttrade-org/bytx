"""Native exchange conditional orders: stop entry, trailing stop, spot OCO.

Shared part: checks before any request, the capability table, reconciliation of an unclear outcome without a resend.
Exchange requests live in ``bytx.exchanges.<exchange>.conditional`` (direct endpoints per the exchange docs, not ccxt).

Rules:

- whatever the exchange cannot do raises :class:`NotSupported` before any request; no emulation (client-side
  algorithms are ``ex.algos``);
- a feature not yet verified on the exchange (demo) also raises :class:`NotSupported` with the reason
  'not verified on the exchange';
- broker tags are set by the same transport as for regular orders (``net/_sig``, Binance ``broker_cid``);
- timeout / disconnect / 'status unknown' — reconciliation: by client id, and where the exchange does not accept one —
  by matching fields (symbol, side, kind, trigger, size, time); 0 or >= 2 matches — :class:`OrderStatusUnknown`.
  No resend;
- a stop entry is opening only: to protect a position use :meth:`Exchange.place_tp_sl` (two paths to a stop loss are
  not needed).
"""
from __future__ import annotations

import asyncio
import importlib
import math
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Optional

from bytx import convert
from bytx.errors import (BytxError, ConfigError, NetworkError, NotSupported, OrderNotFound,
                         OrderStatusUnknown)
from bytx.markets import to_market
from bytx.outcome import classify as classify_outcome
from bytx.types import Market, Order

if TYPE_CHECKING:  # pragma: no cover
    from bytx.exchange import Exchange

FEATURES = ('stop_entry', 'trailing', 'oco')
TRIGGERS = ('last', 'mark', 'index')
UNVERIFIED = 'not verified on the exchange'

# ccxt id → exchange module (bytx.exchanges.<module>.conditional)
_MODULES = {'binance': 'binance', 'bybit': 'bybit', 'okx': 'okx', 'bitget': 'bitget', 'bingx': 'bingx',
            'gate': 'gate', 'mexc': 'mexc', 'kucoinfutures': 'kucoin', 'kucoin': 'kucoin'}

# Feature status on the exchange: 'ok' — verified on the exchange (demo); 'unverified' — the code exists, not verified
# on the exchange (NotSupported with the UNVERIFIED reason); absent — the exchange cannot do it (NotSupported).
# Key — (module, market, feature). Moved to 'ok' only after a demo run with our own orders.
STATUS: dict[tuple[str, str, str], str] = {}

#: why the exchange cannot do a feature — per its docs (key as in STATUS); goes into the NotSupported text and :func:`why_not`
UNSUPPORTED_REASON: dict[tuple[str, str, str], str] = {
    # V5 Place Order (https://bybit-exchange.github.io/docs/v5/order/create-order): spot has no OCO order —
    # orderFilter is only Order / tpslOrder («the assets are occupied even before the order is triggered») /
    # StopOrder, and take-profit/stop-loss are only takeProfit/stopLoss parameters of an opening limit order. Two exit
    # orders on the same coins are not linked (the second fails on balance) and filling one does not cancel the other
    ('bybit', 'spot', 'oco'): 'the Bybit V5 API has no spot OCO order: only take-profit/stop-loss attached to an '
                              'opening limit order (takeProfit/stopLoss), no exit pair where one cancels the other',
}


@dataclass(slots=True)
class TriggerOrder(Order):
    """An exchange conditional order before and after it triggers.

    ``kind``: 'stop_entry' (opening stop: market, or limit at ``price``) / 'trailing' (closes the position).
    ``state``: 'open' — awaiting the trigger, 'triggered' — fired, 'canceled' — canceled / expired / rejected;
    None — the exchange did not say. ``fill_order_id`` — the regular order spawned by the trigger, when its id differs.
    ``has_client_id`` — False if the exchange does not accept a client id for this order kind (reconciled by fields).
    """

    kind: str = 'stop_entry'
    trigger_by: Optional[str] = None
    callback_pct: Optional[float] = None
    callback: Optional[float] = None
    activation_price: Optional[float] = None
    position_side: Optional[str] = None
    has_client_id: bool = True
    state: Optional[str] = None
    fill_order_id: Optional[str] = None


@dataclass(slots=True)
class OcoOrder:
    """Spot OCO: a take-profit limit and a stop in one request; a fill of one leg cancels the other."""

    id: str
    client_id: Optional[str]
    symbol: str
    side: str
    legs: tuple[Order, ...] = ()
    state: Optional[str] = None   # 'open' / 'done' (one leg filled) / 'canceled'
    timestamp: Optional[int] = None
    raw: dict = field(repr=False, default_factory=dict)


@dataclass
class Ctx:
    """One placement: everything the exchange module needs (numbers already rounded to the market steps)."""

    ex: 'Exchange'
    symbol: str
    market: Market
    kind: str                       # 'stop_entry' | 'trailing' | 'oco'
    side: str                       # order side ('buy' / 'sell'); trailing — the closing side
    contracts: Optional[float]      # None — the whole position (trailing)
    trigger: Optional[float] = None
    trigger_by: str = 'last'
    price: Optional[float] = None   # stop entry limit / OCO take profit
    stop_limit_price: Optional[float] = None
    callback_pct: Optional[float] = None
    callback: Optional[float] = None
    activation_price: Optional[float] = None
    position_side: Optional[str] = None
    hedge: bool = False
    margin_mode: Optional[str] = None
    time_in_force: Optional[str] = None
    client_id: Optional[str] = None
    started_ms: int = 0

    @property
    def c(self) -> Any:
        return self.ex._ex

    def px(self, value: Optional[float]) -> Optional[str]:
        return None if value is None else self.c.price_to_precision(self.symbol, value)

    def amount(self) -> Optional[str]:
        return None if self.contracts is None else self.c.amount_to_precision(self.symbol, self.contracts)

    def size(self) -> Optional[float]:
        return None if self.contracts is None else self.contracts * self.market.contract_size

    async def position_contracts(self) -> float:
        """Contracts of the position being closed (whole-position trailing where the exchange needs a size)."""
        p = await self.ex.position(self.symbol, self.position_side)  # type: ignore[arg-type]
        if p is None or not p.contracts:
            from bytx.errors import InvalidOrder
            raise InvalidOrder(f'no open position {self.symbol} {self.position_side}', exchange=self.ex.name)
        return p.contracts

    def order(self, *, id: str = '', client_id: Optional[str] = None, raw: Optional[dict] = None,
              has_client_id: bool = True, type: Optional[str] = None) -> TriggerOrder:
        """An order from the request data (the exchange returned only the id)."""
        return TriggerOrder(
            id=id, client_id=client_id, symbol=self.symbol, side=self.side,  # type: ignore[arg-type]
            type=type or ('limit' if self.price is not None else 'market'), status='open', price=self.price,
            average=None, size=self.size(), filled=None, remaining=None, reduce_only=self.kind == 'trailing',
            post_only=None, time_in_force=self.time_in_force, trigger_price=self.trigger, fee=None,
            fee_currency=None, timestamp=int(time.time() * 1000), raw=raw or {}, contracts=self.contracts,
            kind=self.kind, trigger_by=self.trigger_by, callback_pct=self.callback_pct, callback=self.callback,
            activation_price=self.activation_price, position_side=self.position_side,
            has_client_id=has_client_id, state='open')


def module(ex: 'Exchange') -> Any:
    name = _MODULES.get(ex._ex.id)
    if name is None:
        return None
    try:
        return importlib.import_module(f'bytx.exchanges.{name}.conditional')
    except ModuleNotFoundError:
        return None


def _market_key(ex: 'Exchange') -> str:
    return 'spot' if ex.market_type == 'spot' else 'swap'


def supports(ex: 'Exchange', feature: str, *, trigger_by: Optional[str] = None,
             unverified: bool = False) -> bool:
    """Whether the exchange supports the feature on the instance's market (no network). ``unverified=True`` — also
    count features not verified on the exchange (for an 'available, but not verified' UI)."""
    return _why_not(ex, feature, trigger_by, allow_unverified=unverified) is None


def _why_not(ex: 'Exchange', feature: str, trigger_by: Optional[str], *,
             allow_unverified: Optional[bool] = None) -> Optional[str]:
    if feature not in FEATURES:
        raise ConfigError(f'feature: {FEATURES}, not {feature!r}', exchange=ex.name)
    mod = module(ex)
    status = STATUS.get((_MODULES.get(ex._ex.id, ''), _market_key(ex), feature)) if mod else None
    where = f'{ex.name} {_market_key(ex)}'
    if status is None:
        reason = UNSUPPORTED_REASON.get((_MODULES.get(ex._ex.id, ''), _market_key(ex), feature))
        return f'{where}: {_FEATURE_NAME[feature]} is not supported by the exchange' + (f' — {reason}' if reason else '')
    if status == 'unverified':
        ok = getattr(ex, '_conditional_unverified_ok', False) if allow_unverified is None else allow_unverified
        if not ok:
            return f'{where}: {_FEATURE_NAME[feature]} — {UNVERIFIED}'
    if trigger_by is not None:
        allowed = getattr(mod, 'TRIGGERS', {}).get((_market_key(ex), feature), ())
        if trigger_by not in allowed:
            return (f'{where}: trigger {trigger_by!r} for {_FEATURE_NAME[feature]} is not supported by the exchange'
                    f' (available: {", ".join(allowed) or "—"})')
    return None


def why_not(ex: 'Exchange', feature: str, *, trigger_by: Optional[str] = None,
            unverified: bool = False) -> Optional[str]:
    """Why the feature is unavailable on the instance's market (text for a UI), or None if it is available."""
    return _why_not(ex, feature, trigger_by, allow_unverified=unverified)


_FEATURE_NAME = {'stop_entry': 'stop entry', 'trailing': 'trailing', 'oco': 'OCO'}


def _require(ex: 'Exchange', feature: str, trigger_by: Optional[str] = None) -> Any:
    why = _why_not(ex, feature, trigger_by)
    if why is not None:
        raise NotSupported(why, exchange=ex.name, details={'feature': feature, 'trigger_by': trigger_by})
    return module(ex)


def _positive(name: str, value: Optional[float], ex: 'Exchange') -> None:
    if value is not None and not (isinstance(value, (int, float)) and math.isfinite(value) and value > 0):
        raise ConfigError(f'{name} must be > 0, not {value!r}', exchange=ex.name)


# ─── placement ────────────────────────────────────────────────────────────────

async def place_trigger_order(ex: 'Exchange', symbol: str, side: str, *, trigger_price: float,
                              trigger_by: str = 'last', price: Optional[float] = None,
                              size: Optional[float] = None, notional: Optional[float] = None,
                              contracts: Optional[float] = None, reduce_only: bool = False,
                              time_in_force: Optional[str] = None, client_id: Optional[str] = None,
                              position_side: Optional[str] = None, reconcile: bool = True) -> TriggerOrder:
    if reduce_only:
        raise ConfigError('a stop entry is opening only; to protect a position use place_tp_sl', exchange=ex.name)
    if trigger_by not in TRIGGERS:
        raise ConfigError(f'trigger_by: {TRIGGERS}, not {trigger_by!r}', exchange=ex.name)
    _positive('trigger_price', trigger_price, ex)
    _positive('price', price, ex)
    mod = _require(ex, 'stop_entry', trigger_by)
    # size, client id and minimum checks — as for a regular order; the size price is the limit or the trigger
    req = await ex._build_order(symbol, side, size=size, notional=notional, contracts=contracts,  # type: ignore
                                price=price if price is not None else trigger_price, type='limit',
                                client_id=client_id)
    s = req['symbol']
    ctx = await _ctx(ex, s, 'stop_entry', side, req['amount'], trigger=trigger_price, trigger_by=trigger_by,
                     price=req['price'] if price is not None else None, time_in_force=time_in_force,
                     client_id=req['client_id'], position_side=position_side)
    check = getattr(mod, 'check_entry', None)
    if check is not None:
        check(ctx)   # what the exchange cannot do on this market (OKX spot: market buy by quote only) — before the network
    return await _place(ctx, mod.place_entry, reconcile)


async def place_trailing_stop(ex: 'Exchange', symbol: str, position_side: str, *,
                              callback_pct: Optional[float] = None, callback: Optional[float] = None,
                              activation_price: Optional[float] = None, size: Optional[float] = None,
                              trigger_by: str = 'last', client_id: Optional[str] = None,
                              reconcile: bool = True) -> TriggerOrder:
    if position_side not in ('long', 'short'):
        raise ConfigError(f"position_side: 'long' or 'short', not {position_side!r}", exchange=ex.name)
    if (callback_pct is None) == (callback is None):
        raise ConfigError('exactly one of callback_pct / callback is required', exchange=ex.name)
    if trigger_by not in TRIGGERS:
        raise ConfigError(f'trigger_by: {TRIGGERS}, not {trigger_by!r}', exchange=ex.name)
    for name, v in (('callback_pct', callback_pct), ('callback', callback), ('activation_price', activation_price),
                    ('size', size)):
        _positive(name, v, ex)
    if callback_pct is not None and callback_pct >= 100:
        raise ConfigError(f'callback_pct < 100, not {callback_pct!r}', exchange=ex.name)
    mod = _require(ex, 'trailing', trigger_by)
    await ex.connect()
    s = ex.symbol(symbol)
    m = to_market(ex._ex.market(s), ex._ex.id)
    amount = convert.contracts_from_size(ex._ex, m, size) if size is not None else None
    if client_id is not None:
        from bytx.order_params import check_client_id
        check_client_id(ex._ex, client_id, ex.market_type, strict=getattr(ex, 'client_id_strict', False))
    cid = client_id or ex._new_client_id(role='trailing')
    ctx = await _ctx(ex, s, 'trailing', 'sell' if position_side == 'long' else 'buy', amount, trigger_by=trigger_by,
                     callback_pct=callback_pct, callback=callback, activation_price=activation_price,
                     client_id=cid, position_side=position_side)
    check = getattr(mod, 'check_trailing', None)
    if check is not None:
        check(ctx)   # exchange limits (Binance 0.1–20 %, Bitget <= 10 %…) — before any request
    return await _place(ctx, mod.place_trailing, reconcile)


async def place_oco(ex: 'Exchange', symbol: str, side: str, *, size: float, take_profit_price: float,
                    stop_price: float, stop_limit_price: Optional[float] = None, client_id: Optional[str] = None,
                    reconcile: bool = True) -> OcoOrder:
    if side not in ('buy', 'sell'):
        raise ConfigError(f"side: 'buy' or 'sell', not {side!r}", exchange=ex.name)
    for name, v in (('size', size), ('take_profit_price', take_profit_price), ('stop_price', stop_price),
                    ('stop_limit_price', stop_limit_price)):
        _positive(name, v, ex)
    # sell: take profit above the stop; buy: take profit below the stop (cheaper limit, stop on a breakout up)
    if (side == 'sell' and take_profit_price <= stop_price) or (side == 'buy' and take_profit_price >= stop_price):
        raise ConfigError(f'OCO {side}: take_profit_price must be {"above" if side == "sell" else "below"} '
                          f'stop_price', exchange=ex.name)
    mod = _require(ex, 'oco')
    await ex.connect()
    s = ex.symbol(symbol)
    m = to_market(ex._ex.market(s), ex._ex.id)
    amount = convert.contracts_from_size(ex._ex, m, size)
    if amount <= 0 or (m.min_amount and amount < m.min_amount):
        from bytx.errors import OrderTooSmall
        raise OrderTooSmall(f'size {amount} is below the minimum {m.min_amount} ({s})', exchange=ex.name)
    check = getattr(mod, 'check_oco', None)
    if client_id is not None:
        from bytx.order_params import check_client_id
        check_client_id(ex._ex, client_id, ex.market_type, strict=getattr(ex, 'client_id_strict', False))
    ctx = await _ctx(ex, s, 'oco', side, amount, trigger=stop_price, price=take_profit_price,
                     stop_limit_price=stop_limit_price, client_id=client_id or ex._new_client_id(role='oco'))
    if check is not None:
        check(ctx)   # OCO client id format, a required stop limit — before any request
    return await _place(ctx, mod.place_oco, reconcile, find=mod.oco_by_client_id)


async def _ctx(ex: 'Exchange', s: str, kind: str, side: str, contracts: Optional[float], **kw: Any) -> Ctx:
    m = to_market(ex._ex.market(s), ex._ex.id)
    hedge = await ex.is_hedge_mode(s) if m.is_contract else False
    pos = kw.pop('position_side', None)
    if kind == 'stop_entry' and hedge:
        pos = pos or ('long' if side == 'buy' else 'short')
    trigger = kw.pop('trigger', None)
    activation = kw.pop('activation_price', None)
    ctx = Ctx(ex=ex, symbol=s, market=m, kind=kind, side=side, contracts=contracts, hedge=hedge,
              margin_mode=ex.margin_mode_of(s) if m.is_contract else None, position_side=pos,
              started_ms=int(time.time() * 1000), **kw)
    # trigger and activation — to the nearest tick (not 'passive': this is not the execution price)
    ctx.trigger = float(ctx.px(trigger)) if trigger is not None else None  # type: ignore[arg-type]
    ctx.activation_price = float(ctx.px(activation)) if activation is not None else None  # type: ignore[arg-type]
    if ctx.stop_limit_price is not None:
        ctx.stop_limit_price = float(convert.price_to_precision(ex._ex, m, ctx.stop_limit_price, side))
    if kind == 'oco' and ctx.price is not None:
        ctx.price = float(convert.price_to_precision(ex._ex, m, ctx.price, side))
    return ctx


# ─── reconciliation without a resend ──────────────────────────────────────────

async def _place(ctx: Ctx, place: Any, reconcile: bool, *, find: Any = None) -> Any:
    ex = ctx.ex
    await ex._pre_submit({'symbol': ctx.symbol, 'type': 'limit' if ctx.price is not None else 'market',
                          'side': ctx.side, 'amount': ctx.contracts, 'price': ctx.price, 'client_id': ctx.client_id,
                          'reduce_only': ctx.kind == 'trailing', 'params': {}}, ctx.kind,
                         trigger_price=ctx.trigger, trigger_by=ctx.trigger_by)
    try:
        return await place(ctx)
    except BytxError as e:
        has_cid = ctx.client_id is not None and getattr(module(ex), 'SENDS_CLIENT_ID', {}).get(ctx.kind, True)
        outcome = classify_outcome(ex._ex.id, e, has_client_id=has_cid)
        if outcome == 'rejected':
            raise
        if not reconcile:
            raise _unknown(ctx, e, 'reconciliation disabled (reconcile=False)') from e
        found, scanned, scan_error = await _reconcile(ctx, find)
        if found is not None:
            return found
        if outcome == 'exchange_error' and scanned >= 2 and scan_error is None and has_cid:
            # the exchange answered with an error without a code, >= 2 scans by client id found nothing — a rejection
            raise
        how = 'by client id' if has_cid else 'by matching fields (the exchange does not accept a client id here)'
        reason = (f'order not found {how}' if scan_error is None
                  else f'reconciliation {how} failed: {scan_error.message or scan_error}')
        raise _unknown(ctx, e, reason) from e


def _unknown(ctx: Ctx, error: BytxError, reason: str) -> OrderStatusUnknown:
    return OrderStatusUnknown(
        f'conditional order outcome unknown ({reason}), client_id {ctx.client_id}: {error.message or error}',
        exchange=ctx.ex.name, code=error.code,
        details={'client_id': ctx.client_id, 'symbol': ctx.symbol, 'kind': ctx.kind, 'trigger_price': ctx.trigger},
        client_order_id=ctx.client_id, symbol=ctx.symbol, side=ctx.side, amount=ctx.contracts)


async def _reconcile(ctx: Ctx, find: Any = None) -> tuple[Any, int, Optional[BytxError]]:
    """Scans with pauses (as for a regular order, ``Exchange._RECONCILE_*``) → (order, empty scans, error)."""
    ex, mod = ctx.ex, module(ctx.ex)
    sends_cid = ctx.client_id is not None and getattr(mod, 'SENDS_CLIENT_ID', {}).get(ctx.kind, True)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + ex._RECONCILE_TIMEOUT_SEC
    empty, last_error = 0, None
    for delay in (*ex._RECONCILE_DELAYS, *([ex._RECONCILE_DELAYS[-1]] * 8)):
        if loop.time() + delay >= deadline:
            break
        await asyncio.sleep(delay)
        try:
            if find is not None:
                found = await find(ex, ctx.symbol, ctx.client_id)
            elif sends_cid:
                found = await mod.by_client_id(ex, ctx.symbol, ctx.client_id, ctx.kind)
            else:
                found = match(ctx, await mod.recent(ex, ctx.symbol, ctx.kind))
        except OrderNotFound:
            found = None
        except NetworkError as e:
            last_error = e
            continue
        except _Ambiguous as e:
            raise _unknown(ctx, e.error, str(e)) from None
        if found is not None:
            return found, empty, None
        empty += 1
        last_error = None
    return None, empty, last_error


class _Ambiguous(Exception):
    def __init__(self, text: str, error: BytxError) -> None:
        super().__init__(text)
        self.error = error


def match(ctx: Ctx, rows: list[TriggerOrder]) -> Optional[TriggerOrder]:
    """Reconciliation without a client id: symbol, side, kind, trigger and callback (after rounding), size, created
    no earlier than the request start − 5 s. Exactly one is ours; none — None; >= 2 — 'unknown' (no guessing)."""
    tol = (ctx.market.price_step or 0) / 2 or 1e-12

    def same(a: Optional[float], b: Optional[float]) -> bool:
        return a is None or b is None or abs(a - b) <= tol

    hits = [o for o in rows
            if o.symbol == ctx.symbol and o.side == ctx.side and o.kind == ctx.kind
            and same(o.trigger_price, ctx.trigger) and same(o.activation_price, ctx.activation_price)
            and same(o.callback, ctx.callback)
            and (o.callback_pct is None or ctx.callback_pct is None or abs(o.callback_pct - ctx.callback_pct) < 1e-9)
            and (ctx.contracts is None or o.contracts is None or abs(o.contracts - ctx.contracts) < 1e-12)
            and (not o.timestamp or o.timestamp >= ctx.started_ms - 5000)]
    if len(hits) > 1:
        raise _Ambiguous(f'reconciliation without a client id: {len(hits)} identical conditional orders — '
                         f'which one is ours is unknown',
                         OrderStatusUnknown('ambiguous', exchange=ctx.ex.name))
    return hits[0] if hits else None


# ─── reading and cancel ───────────────────────────────────────────────────────

def _impl(ex: 'Exchange', name: str) -> Any:
    mod = module(ex)
    fn = getattr(mod, name, None) if mod is not None else None
    if fn is None:
        raise NotSupported(f'{ex.name} {_market_key(ex)}: exchange conditional orders are not supported',
                           exchange=ex.name)
    return fn


async def trigger_orders(ex: 'Exchange', symbol: Optional[str] = None, *,
                         kinds: Optional[tuple[str, ...]] = None) -> list[TriggerOrder]:
    await ex.connect()
    rows = await _impl(ex, 'list_open')(ex, ex.symbol(symbol) if symbol else None)
    return [o for o in rows if kinds is None or o.kind in kinds]


async def trigger_order(ex: 'Exchange', symbol: str, order_id: Optional[str] = None, *,
                        client_id: Optional[str] = None) -> TriggerOrder:
    if (order_id is None) == (client_id is None):
        raise ConfigError('exactly one of order_id / client_id is required', exchange=ex.name)
    await ex.connect()
    s = ex.symbol(symbol)
    if order_id is not None:
        return await _impl(ex, 'by_id')(ex, s, order_id)
    found = await _impl(ex, 'by_client_id')(ex, s, client_id, None)
    if found is None:
        raise OrderNotFound(f'conditional order {s} client_id {client_id} not found', exchange=ex.name)
    return found


async def cancel_trigger_order(ex: 'Exchange', symbol: str, order_id: Optional[str] = None, *,
                               client_id: Optional[str] = None) -> TriggerOrder:
    if (order_id is None) == (client_id is None):
        raise ConfigError('exactly one of order_id / client_id is required', exchange=ex.name)
    await ex.connect()
    return await _impl(ex, 'cancel')(ex, ex.symbol(symbol), order_id, client_id)


async def oco_order(ex: 'Exchange', symbol: str, order_id: Optional[str] = None, *,
                    client_id: Optional[str] = None) -> OcoOrder:
    if (order_id is None) == (client_id is None):
        raise ConfigError('exactly one of order_id / client_id is required', exchange=ex.name)
    await ex.connect()
    s = ex.symbol(symbol)
    if order_id is not None:
        return await _impl(ex, 'oco_by_id')(ex, s, order_id)
    found = await _impl(ex, 'oco_by_client_id')(ex, s, client_id)
    if found is None:
        raise OrderNotFound(f'OCO {s} client_id {client_id} not found', exchange=ex.name)
    return found


async def cancel_oco(ex: 'Exchange', symbol: str, order_id: Optional[str] = None, *,
                     client_id: Optional[str] = None) -> OcoOrder:
    if (order_id is None) == (client_id is None):
        raise ConfigError('exactly one of order_id / client_id is required', exchange=ex.name)
    await ex.connect()
    return await _impl(ex, 'cancel_oco')(ex, ex.symbol(symbol), order_id, client_id)


def register(name: str, market: str, statuses: dict[str, str]) -> None:
    """An exchange module declares its features: {'stop_entry': 'ok' | 'unverified', …}."""
    for feature, status in statuses.items():
        assert feature in FEATURES and status in ('ok', 'unverified'), (feature, status)
        STATUS[(name, market, feature)] = status


__all__ = ['FEATURES', 'TRIGGERS', 'UNSUPPORTED_REASON', 'UNVERIFIED', 'Ctx', 'OcoOrder', 'TriggerOrder', 'match',
           'supports', 'why_not']
