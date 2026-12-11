"""Private WS streams (orders, fills, positions, balance) and WS order routing.

A private stream always subscribes to ALL symbols (one ccxt subscription per account);
symbol filtering happens at the consumer — several strategies share one connection.

WS orders and broker tags. Our broker patches (:mod:`bytx.net._sig.headers`)
sit on the ccxt REST path (``sign`` / ``request`` / ``create_orders``). ccxt 4.4.65 WS methods
bypass them, so WS is used only where attribution is preserved:

- okx — ``create_order_ws`` builds the request via ``create_order_request``; we put our ``tag``
  (OKX_BROKER_CODE) into params ourselves (ccxt also sends ``tag`` over WS);
- bybit — WS Trade accepts ``header.Referer`` («The referer identifier for API broker user», docs
  v5/websocket/trade/guideline): the ``watch`` wrapper (net._sig.headers) sets our BYBIT_BROKER_ID → WS;
  demo — no WS Trade (docs v5/demo, «Not support») → REST;
- binance — the tag is the ``x-<ID>`` prefix in ``newClientOrderId``; WS API ``order.place`` accepts the same
  parameter (≤ 36 chars, same charset as REST): placement over WS with the prefix (:func:`ws_create_params`), the
  prefix is stripped from the response (:func:`ws_order_result`). Amend/cancel with an active prefix — REST (lookup by
  cid with a fallback to the bare/legacy prefix exists only in the REST ``request`` wrapper);
- hyperliquid — builder fee is added by the REST ``create_orders`` wrapper (approval, retry without builder on
  refusal): when set → REST. The WS post signature is the same, but ccxt 4.4.65 does not raise WS post response
  errors (status err → empty list), so a builder refusal cannot be recognised there; testnet 2026-12-02: WS is not
  faster than REST;
- bingx, kucoin, bitget, blofin — ccxt has no WS orders → REST;
- gate — WS order ``req_header`` with X-Gate-Channel-Id (WS order_place doc example): the ``watch`` wrapper
  sets our GATE_CHANNEL_ID instead of 'ccxt' (or removes it) — attribution preserved, WS.
  Gate orders currently go over REST (:data:`GATE_WS_ORDERS`): testnet 2026-12-02 — WS 1.3 s vs REST 0.33 s.
"""
from __future__ import annotations

import asyncio
from typing import Any, Optional

from bytx import convert
from bytx.errors import NotSupported
from bytx.streams.supervisor import Feed, FeedSpec
from bytx.types import Position

# Gate: orders over REST (owner 2026-12-02: on testnet REST 0.33 s, WS 1.3 s). Set True to return to WS if WS turns out
# faster on a live key; the tag on the WS path (``watch`` wrapper) keeps working.
GATE_WS_ORDERS = False

# ccxt capability for a WS order operation.
WS_CAPABILITY = {'create': 'createOrderWs', 'edit': 'editOrderWs', 'cancel': 'cancelOrderWs'}


def orders(hub: Any) -> FeedSpec:
    ex = hub.ccxt
    _require(ex, 'watchOrders', hub.name)
    exchange = hub.exchange

    if hub.name == 'okx' or (hub.name == 'blofin' and hub.exchange.market_type != 'spot'):
        # OKX: conditional orders (TP/SL) — a separate orders-algo channel on the business connection,
        # ccxt has its own messageHash and cache for it (demo 2026-10-29: 0 TP/SL events in watch_orders)
        # BloFin swap: TP/SL — orders-algo channel (F#ws-algo-orders-channel), subscribed in exchanges/blofin/ccxt_fixes
        watch = _merged_watch(lambda: ex.watch_orders(), lambda: ex.watch_orders(params={'trigger': True}))
    else:
        def watch() -> Any:
            return ex.watch_orders()

    def conv(raw: Any, feed: Feed) -> list:
        return [_ws_fee(exchange._order(o)) for o in _logical_cids(ex, raw) if _own(exchange, o)]

    return FeedSpec(kind='orders', key=('orders',), symbol=None, watch=watch, convert=conv,
                    policy='queue', timestamp=_order_ts, close=getattr(watch, 'close', None))


class _MergedWatch:
    """One ``watch()`` over several ccxt subscriptions (OKX orders + orders-algo).

    One pump task per subscription: ``r = await make()`` right in the task, ``put_nowait`` into a shared queue and
    ``make()`` again at once — no ensure_future / asyncio.wait / shield between a batch and the new wait (ccxt 4.4.65
    with useMessageQueue=False wakes only an already created future, and a message arriving in the re-arm window sat in
    the cache until the NEXT message of the channel — a limit order fill was delayed). A subscription error goes to the
    queue and the pump ends (the error is retrieved — no «Future exception was never retrieved»); ``watch()`` restarts
    dead pumps, returns a batch or raises the error. Consumer cancellation cancels only the queue wait — the shared ccxt
    future is not touched. ``close()`` (FeedSpec.close, Feed stop) cancels the pumps. ``make()`` creates a new wait each
    time (like ccxt ``watch_*``: a future on messageHash), so the pump yields to the loop inside ``make()`` between
    batches.
    """

    def __init__(self, factories: tuple) -> None:
        self.factories = factories
        self.tasks: dict[int, Any] = {}
        self.queue: Any = None

    @property
    def pumps(self) -> list:
        return list(self.tasks.values())

    async def _pump(self, make: Any) -> None:
        import asyncio
        while True:
            try:
                result = await make()
            except asyncio.CancelledError:
                raise
            except BaseException as e:  # noqa: BLE001 — the exception goes to the consumer, as with a single subscription
                self.queue.put_nowait((False, e))
                return
            self.queue.put_nowait((True, result))

    async def __call__(self) -> Any:
        import asyncio
        if self.queue is None:
            self.queue = asyncio.Queue()
        loop = asyncio.get_running_loop()
        for i, make in enumerate(self.factories):
            task = self.tasks.get(i)
            if task is None or task.done():
                self.tasks[i] = loop.create_task(self._pump(make), name=f'bytx:merged-watch:{i}')
        ok, value = await self.queue.get()
        if not ok:
            raise value
        return value

    def close(self) -> None:
        for task in self.tasks.values():
            task.cancel()


def _merged_watch(*factories: Any) -> Any:
    """See :class:`_MergedWatch`."""
    return _MergedWatch(factories)


def trigger_orders(hub: Any) -> FeedSpec:
    """Conditional orders (stop entry, trailing) — :class:`~bytx.conditional.TriggerOrder`.

    Source — the same ccxt ``watch_orders`` (Binance: ALGO_UPDATE via ccxt_fixes; Bybit: the shared ``order`` channel;
    OKX, Bitget: ``orders-algo``), ``info`` is parsed by the exchange module's ``ws_parse`` (same fields as REST). Regular
    orders and position TP/SL are dropped. Where there are no events (BingX: conditional orders do not arrive over WS,
    demo 2026-11-30) or the parsing is not verified — NotSupported.
    """
    from bytx import conditional as _cond
    ex = hub.ccxt
    _require(ex, 'watchOrders', hub.name)
    exchange = hub.exchange
    mod = _cond.module(exchange)
    ws_parse = getattr(mod, 'ws_parse', None) if mod is not None and exchange.market_type == 'swap' else None
    if ws_parse is None:
        raise NotSupported(f'{hub.name}: conditional orders do not arrive over WS or the format is not verified — read '
                           f'trigger_orders() over REST', exchange=hub.name)
    trigger = hub.name in ('okx', 'bitget')

    def watch() -> Any:
        return ex.watch_orders(params={'trigger': True}) if trigger else ex.watch_orders()

    def conv(raw: Any, feed: Feed) -> list:
        out = []
        for o in _logical_cids(ex, raw):
            symbol = o.get('symbol')
            info = o.get('info')
            if not symbol or not isinstance(info, dict) or not _own(exchange, o):
                continue
            t = ws_parse(info, symbol, exchange._market_or_none(symbol))
            if t is not None:
                out.append(t)
        return out

    return FeedSpec(kind='trigger_orders', key=('trigger_orders',), symbol=None, watch=watch, convert=conv,
                    policy='queue', timestamp=_order_ts)


def fills(hub: Any) -> FeedSpec:
    ex = hub.ccxt
    _require(ex, 'watchMyTrades', hub.name)
    exchange = hub.exchange

    def watch() -> Any:
        return ex.watch_my_trades()

    def conv(raw: Any, feed: Feed) -> list:
        return [_ws_fee(convert.fill(t, exchange._market_or_none(t.get('symbol')), ex.id))
                for t in _logical_cids(ex, raw) if _own(exchange, t)]

    return FeedSpec(kind='fills', key=('fills',), symbol=None, watch=watch, convert=conv, policy='queue')


def _own(exchange: Any, event: Any) -> bool:
    """The event belongs to a market of the session's type. One account for spot and perps (Hyperliquid
    orderUpdates/userFills have no type filter; OKX/Bybit spot clients load markets of all types): an order of another
    type of the same key must not reach the session's stream. A symbol outside the markets passes through (the market
    may have been listed after loading)."""
    markets = getattr(exchange._ex, 'markets', None) or {}
    market = markets.get(event.get('symbol')) if isinstance(event, dict) else None
    return market is None or exchange._fits(market)


def _ws_fee(event: Any) -> Any:
    """No fee amount in the WS event — the ``fee_unknown`` flag (read it via REST ``my_trades(order_id=…)``).

    Per the exchange docs WS has no amount: KuCoin — spot ``/spotMarket/tradeOrders(V2)`` and futures
    ``/contractMarket/tradeOrders`` (kucoin-universal-sdk spec/ws, no fee fields; ccxt puts the quote currency into
    the trade without an amount — the currency is dropped), Hyperliquid ``orderUpdates`` (WsOrder has no fee; the
    amount is in ``userFills``). MEXC futures have the amount (push.personal.order ``takerFee`` + ``makerFee``,
    push.personal.order.deal ``fee``), MEXC spot over WS is NotSupported (protobuf)."""
    if event.fee is None and getattr(event, 'filled', True):   # an Order without a fill has no fee; a Fill always
        event.fee_unknown = True
        event.fee_currency = None
    return event


def positions(hub: Any, symbol: Optional[str] = None) -> FeedSpec:
    """Positions. A close arrives as a :class:`Position` with ``size == 0``.

    In one-way mode the exchange does not report the side of a closed position — then two
    closes arrive, ``long`` and ``short`` (see :func:`positions_or_flat`). In hedge mode
    such pairs (a zero record without a side, e.g. Binance ``ps=BOTH``) are not
    hedge positions: check :func:`flat_side` on ``raw`` (as PositionTracker does).

    ``watch_positions`` (all symbols) where available; otherwise ``watch_position(symbol)``
    (kucoinfutures) — then symbol is required.
    """
    ex = hub.ccxt
    exchange = hub.exchange

    def conv(raw: Any, feed: Feed) -> list:
        rows = raw if isinstance(raw, list) else [raw] if raw else []
        result = []
        for p in rows:
            if not _own(exchange, p):
                continue
            result.extend(positions_or_flat(p, exchange._market_or_none(p.get('symbol'))))
        return result

    if ex.has.get('watchPositions'):
        def watch() -> Any:
            return ex.watch_positions()
        key: tuple = ('positions',)
    elif ex.has.get('watchPosition') and symbol:
        def watch() -> Any:
            return ex.watch_position(symbol)
        key = ('positions', symbol)
    else:
        raise NotSupported('watchPositions is not supported' +
                           (' (watch_position: pass symbol)' if ex.has.get('watchPosition') else ''),
                           exchange=hub.name)
    return FeedSpec(kind='positions', key=key, symbol=symbol if len(key) > 1 else None, watch=watch,
                    convert=conv, policy='queue')


def balance(hub: Any) -> FeedSpec:
    ex = hub.ccxt
    _require(ex, 'watchBalance', hub.name)

    if hub.name == 'bybit':
        # Bybit wallet sends only changed coins, and ccxt builds the balance from what was sent: coins
        # unchanged since subscribing are missing from the stream (demo 2026-10-30: REST USDC/BTC/ETH/USDT, stream —
        # USDT only; a bot on a USDC contract would not find its collateral). Base — REST snapshot at subscribe,
        # incoming coins are overlaid on top.
        base: dict = {}

        async def watch() -> Any:
            pending = asyncio.ensure_future(ex.watch_balance())   # subscribe before the snapshot
            if not base:
                try:
                    base.update(await ex.fetch_balance())
                except BaseException:
                    pending.cancel()
                    raise
            try:
                update = await pending
            except BaseException:
                # disconnect / cancel: coins may have changed during the gap — the next watch takes a new snapshot
                # under the subscription (the snapshot used to be taken once per FeedSpec and not refreshed after a
                # reconnect)
                base.clear()
                raise
            merged = _overlay_balance(base, update)
            base.clear()
            base.update(merged)
            return merged
    else:
        async def watch() -> Any:
            return await ex.watch_balance()

    def conv(raw: Any, feed: Feed) -> list:
        return [convert.balance(raw)] if raw else []

    return FeedSpec(kind='balance', key=('balance',), symbol=None, watch=watch, convert=conv,
                    policy='latest')


_BALANCE_MAPS = ('free', 'used', 'total')


def _overlay_balance(base: dict, update: dict) -> dict:
    """ccxt balance: coins from ``update`` over the ``base`` snapshot (other coins from the snapshot)."""
    merged = {k: (dict(v) if isinstance(v, dict) else v) for k, v in base.items()}
    for key in _BALANCE_MAPS:
        merged.setdefault(key, {})
    for code in (update.get('total') or {}):
        for key in _BALANCE_MAPS:
            merged[key][code] = (update.get(key) or {}).get(code)
        if isinstance(update.get(code), dict):
            merged[code] = dict(update[code])
    for key in ('info', 'timestamp', 'datetime'):
        if key in update:
            merged[key] = update[key]
    return merged


def _logical_cids(ccxt_ex: Any, raw: Any) -> list:
    """Binance: strip our broker prefix ``x-<ID>`` from the cid of WS order and trade events.

    On REST the ``request`` wrapper strips it; ccxt WS bypasses it, and without this the trackers and
    position journal would treat our orders as foreign. Prefixes — current and
    LEGACY of the instance config.
    """
    items = list(raw or [])
    if str(getattr(ccxt_ex, 'id', '')).lower() != 'binance':
        return items
    from bytx.exchanges.binance.broker_cid import exchange_binance_cid_config, strip_binance_ws_payload
    cfg = exchange_binance_cid_config(ccxt_ex)
    if cfg is not None:
        for item in items:
            strip_binance_ws_payload(item, cfg.known)
    return items


def flat_side(p: dict) -> Optional[str]:
    """Side of a zero position: ccxt ``side`` or the exchange hedge fields (:func:`convert.hedge_side`)."""
    side = p.get('side')
    if side in ('long', 'short'):
        return side
    return convert.hedge_side(p.get('info'))[0]


def _flat(p: dict, side: str) -> Position:
    return Position(symbol=p['symbol'], side=side, size=0.0, contracts=0.0,  # type: ignore[arg-type]
                    entry_price=convert._f(p.get('entryPrice')), mark_price=convert._f(p.get('markPrice')),
                    liquidation_price=None, leverage=convert._f(p.get('leverage')),
                    margin_mode=p.get('marginMode'), unrealized_pnl=convert._f(p.get('unrealizedPnl')),
                    realized_pnl=convert._f(p.get('realizedPnl')), notional=0.0, margin=0.0,
                    timestamp=p.get('timestamp'), raw=p)


def position_or_flat(p: dict, market: Any) -> Optional[Position]:
    """Like :func:`convert.position`, but a zero position with a known side → size=0.

    The zero position side is also taken from the exchange info (hedge). Unknown side
    (one-way) → None; for one-way closes see :func:`positions_or_flat`.
    """
    pos = convert.position(p, market)
    if pos is not None:
        return pos
    side = flat_side(p)
    if not p.get('symbol') or side is None:
        return None
    return _flat(p, side)


def positions_or_flat(p: dict, market: Any) -> list[Position]:
    """Position events from an exchange message: open — one, closed — with ``size == 0``.

    One-way: for a closed position the exchange does not report the side (Binance ``ps=BOTH``, OKX
    ``posSide=net``, Bybit ``side=""``, BingX ``positionSide=BOTH``) — then two
    closes, ``long`` and ``short``: the symbol is flat on either side.
    """
    pos = position_or_flat(p, market)
    if pos is not None:
        return [pos]
    if not p.get('symbol') or convert._f(p.get('contracts')) != 0:
        return []
    return [_flat(p, 'long'), _flat(p, 'short')]


def _order_ts(order: Any) -> Optional[int]:
    raw = getattr(order, 'raw', None) or {}
    return raw.get('lastUpdateTimestamp') or raw.get('lastTradeTimestamp') or getattr(order, 'timestamp', None)


def _require(ccxt_ex: Any, capability: str, name: str) -> None:
    if not ccxt_ex.has.get(capability):
        raise NotSupported(f'{capability} is not supported', exchange=name)


# ─── WS order routing ─────────────────────────────────────────────────────

def ws_order_route(ccxt_ex: Any, op: str, symbol: Optional[str] = None) -> tuple[bool, str]:
    """(use WS, reason). ``op``: 'create' / 'edit' / 'cancel'.

    OKX: WS order operations require the market's ``instIdCode`` — no symbol or no code on the market → REST.
    """
    capability = WS_CAPABILITY[op]
    if not ccxt_ex.has.get(capability):
        return False, f'{capability} is not in ccxt'
    ex_id = str(getattr(ccxt_ex, 'id', '')).lower()
    if ex_id == 'okx':
        from bytx.exchanges.okx.ccxt_fixes import inst_id_code
        if symbol is None or inst_id_code(ccxt_ex, ccxt_ex.market(symbol)) is None:
            return False, 'okx: WS order operations need the market instIdCode'
    elif ex_id == 'binance':
        from bytx.exchanges.binance.broker_cid import exchange_binance_cid_config
        cfg = exchange_binance_cid_config(ccxt_ex)
        if cfg is not None and op != 'create':
            return False, 'binance: amend/cancel by cid with the broker prefix — REST only'
    elif ex_id == 'bybit':
        if (ccxt_ex.options or {}).get('brokerId') and not getattr(ccxt_ex, '_bytx_bybit_ws_referer', False):
            return False, 'bybit: Referer is not set on the WS request (wrapper not installed) — REST'
        from bytx.net.limiter import host_env
        if host_env(ccxt_ex) == 'demo':   # docs v5/demo: «WS Trade is not supported» (stream-demo …/v5/trade → 404)
            return False, 'bybit demo: WS Trade is not supported — REST'
    elif ex_id == 'gate' and not GATE_WS_ORDERS:
        return False, 'gate: orders over REST (faster than WS on testnet)'
    elif ex_id == 'hyperliquid':
        from bytx.exchanges.hyperliquid import builder as hl_builder
        if hl_builder.config_for_exchange(ccxt_ex) is not None:
            return False, 'hyperliquid: builder fee is added only on REST'
    return True, 'ws'


def ws_create_params(ccxt_ex: Any, params: dict, market_type: str = 'swap') -> dict:
    """params for ``create_order_ws``: on OKX — our broker tag (as in the REST signature); on Binance — the cid with
    our ID prefix (as the REST ``request`` wrapper sets it: the same function, the same S9 shortening)."""
    from bytx.net._sig.headers import okx_broker_tag
    tag = okx_broker_tag(ccxt_ex)
    if tag:
        return {**params, 'tag': tag}
    if str(getattr(ccxt_ex, 'id', '')).lower() == 'binance':
        from bytx.exchanges.binance.broker_cid import _prefix_create, exchange_binance_cid_config
        cfg = exchange_binance_cid_config(ccxt_ex)
        prefix = cfg.prefix_for('spot' if market_type in ('spot', 'margin') else 'futures') if cfg else None
        cid = params.get('newClientOrderId') or params.get('clientOrderId')
        if prefix and cid:
            market = 'spot' if market_type in ('spot', 'margin') else 'futures'
            out = {k: v for k, v in params.items() if k != 'clientOrderId'}
            out['newClientOrderId'] = _prefix_create(cid, prefix, cfg, market, 'newClientOrderId')
            return out
    return params


def ws_order_result(ccxt_ex: Any, raw: Any) -> Any:
    """WS order response: on Binance strip our cid prefix (as the REST ``request`` wrapper does with the response)."""
    if str(getattr(ccxt_ex, 'id', '')).lower() == 'binance' and isinstance(raw, dict):
        from bytx.exchanges.binance.broker_cid import exchange_binance_cid_config, strip_binance_response
        cfg = exchange_binance_cid_config(ccxt_ex)
        if cfg is not None:
            strip_binance_response(raw, cfg.known)
    return raw


def ws_order_url(ccxt_ex: Any, market_type: str = 'swap') -> Optional[str]:
    """URL of the separate WS trading connection that private streams do not open (Binance WS API, Bybit v5/trade);
    None — orders go over the private-stream connection (OKX, Gate, Hyperliquid)."""
    ex_id = str(getattr(ccxt_ex, 'id', '')).lower()
    ws = (getattr(ccxt_ex, 'urls', None) or {}).get('api', {}).get('ws', {})
    if ex_id == 'binance':
        return (ws.get('ws-api') or {}).get('spot' if market_type == 'spot' else 'future')
    if ex_id == 'bybit':
        return ((ws.get('private') or {}).get('trade')) if isinstance(ws.get('private'), dict) else None
    return None


async def ws_warm(ccxt_ex: Any, market_type: str = 'swap') -> bool:
    """Warm-up: open (on Bybit — also authenticate) the WS trading connection in advance, so the first pair order does
    not pay for TCP+TLS+handshake. Already open — True at once. Sends nothing again (ccxt ``client.connect`` is one per
    URL, authentication is one 'authenticated' subscription)."""
    url = ws_order_url(ccxt_ex, market_type)
    if not url:
        return False
    ccxt_ex.open()
    if str(getattr(ccxt_ex, 'id', '')).lower() == 'bybit':
        await ccxt_ex.authenticate(url)
        return True
    client = ccxt_ex.client(url)
    if not client.connected.done():
        await client.connect(ccxt_ex.session, 0)
    return True


BUILDERS = {
    'orders': orders,
    'trigger_orders': trigger_orders,
    'fills': fills,
    'positions': positions,
    'balance': balance,
}

__all__ = ['BUILDERS', 'orders', 'trigger_orders', 'fills', 'positions', 'balance', 'position_or_flat', 'positions_or_flat', 'flat_side',
           'ws_order_route', 'ws_create_params', 'ws_order_result', 'ws_order_url', 'ws_warm', 'WS_CAPABILITY']
