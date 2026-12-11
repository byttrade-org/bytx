"""ccxt 4.4.65 fixes for okx (see tests/ground_truth).

Docs: https://www.okx.com/docs-v5/en/ — section anchors are given for each patch.
Patches on the instance only; ``okx_patches.patch_okx_instance`` (safe parse_market)
is installed earlier — here we wrap the instance methods already in place.
"""
from __future__ import annotations

from typing import Any, Optional

from ccxt.async_support.base.ws.cache import ArrayCacheBySymbolById
from ccxt.base.errors import InvalidNonce
from loguru import logger

# Instruments → state: trading impossible (suspend/rebase/preopen/test/settling).
# live and post_only (post-only orders accepted) — the market is active.
_INACTIVE_STATES = frozenset({'suspend', 'rebase', 'preopen', 'test', 'settling'})

# Algo order types: for /trade/order-algo TP/SL are top-level fields, left alone.
_ALGO_ORD_TYPES = frozenset({'trigger', 'conditional', 'oco', 'move_order_stop', 'iceberg', 'twap'})

# TP/SL fields that in /trade/order (and batch-orders) live inside attachAlgoOrds[].
# attachAlgoClOrdId — own id of the attached algo: «It will be posted to algoClOrdId when placing the
# attached algo order» (Place order → attachAlgoOrds; the journal recognizes a triggered TP/SL by it).
_ATTACH_KEYS = ('tpTriggerPx', 'tpTriggerPxType', 'tpOrdPx', 'tpOrdKind',
                'slTriggerPx', 'slTriggerPxType', 'slOrdPx', 'attachAlgoClOrdId')

FILLS_HASH = 'fills::myTrades'


def _patch_parse_market(ex: Any) -> None:
    """GET /api/v5/public/instruments → state: suspend/preopen/… ⇒ active=False.

    ccxt 4.4.65 always sets active=True.
    """
    original = ex.parse_market

    def parse_market(market):
        result = original(market)
        if result is not None and isinstance(market, dict) \
                and ex.safe_string(market, 'state') in _INACTIVE_STATES:
            result['active'] = False
        return result

    ex.parse_market = parse_market


def _patch_parse_funding_rate(ex: Any) -> None:
    """GET /api/v5/public/funding-rate: timestamp = ts («Data return time»).

    The interval is nextFundingTime minus fundingTime (per the fundingRate description);
    ccxt 4.4.65 wrongly subtracts from nextFundingRate.
    """
    original = ex.parse_funding_rate

    def parse_funding_rate(contract, market=None):
        result = original(contract, market)
        ts = ex.safe_integer(contract, 'ts')
        if ts is not None and result.get('timestamp') is None:
            result['timestamp'] = ts
            result['datetime'] = ex.iso8601(ts)
        funding_time = ex.safe_string(contract, 'fundingTime')
        next_time = ex.safe_string(contract, 'nextFundingTime')
        if funding_time and next_time:
            result['interval'] = ex.parse_funding_interval(str(int(next_time) - int(funding_time)))
        return result

    ex.parse_funding_rate = parse_funding_rate


def _patch_parse_trade(ex: Any) -> None:
    """Get transaction details (fills / fills-history): trade time is fillTime.

    ts there is the record generation time («sort by fillTime, not ts»). The WS fills channel
    has no fillTime, ts is the trade time: the ccxt value stays.
    """
    original = ex.parse_trade

    def parse_trade(trade, market=None):
        result = original(trade, market)
        fill_time = ex.safe_integer(trade, 'fillTime') if isinstance(trade, dict) else None
        if fill_time is not None:
            result['timestamp'] = fill_time
            result['datetime'] = ex.iso8601(fill_time)
        return result

    ex.parse_trade = parse_trade


def _patch_create_order_request(ex: Any) -> None:
    """POST /trade/order and /trade/batch-orders: TP/SL only inside attachAlgoOrds[].

    ccxt 4.4.65 puts tpTriggerPx/slTriggerPx… at the top level; the request spec
    has no such fields (section Place order → attachAlgoOrds). clOrdId/tag (broker
    tag) stay at the top level. Used by both create_order and create_orders.
    """
    original = ex.create_order_request

    def create_order_request(symbol, type, side, amount, price=None, params={}):
        request = original(symbol, type, side, amount, price, params)
        if not isinstance(request, dict) or 'attachAlgoOrds' in request:
            return request
        if request.get('ordType') in _ALGO_ORD_TYPES or type in _ALGO_ORD_TYPES:
            return request
        if request.get('tpTriggerPx') is None and request.get('slTriggerPx') is None:
            return request
        algo = {k: request.pop(k) for k in _ATTACH_KEYS if k in request}
        request['attachAlgoOrds'] = [algo]
        return request

    ex.create_order_request = create_order_request


def _patch_order_book_checksum(ex: Any) -> None:
    """WS order book: integrity via seqId/prevSeqId, not checksum.

    OKX docs (Order book channel): «checksum (Deprecated). The field remains in the push for
    books, books-l2-tbt and books50-l2-tbt, but its value is fixed to 0 and must no longer be
    used for integrity verification. Please use seqId/prevSeqId». ccxt 4.4.65 checks crc32
    against this zero → every snapshot is rejected (the live OKX book didn't work at all), and
    the ccxt sequence check lives inside the same checksum branch.
    So the ccxt checksum is disabled and we check sequence gaps ourselves:
    an update's prevSeqId must equal the previous message's seqId (a sequence
    reset, seqId < prevSeqId, is allowed — docs, «sequence reset»).
    Gap → reject(InvalidNonce) and book reset: the subscriber rebuilds it from a snapshot.
    """
    if not hasattr(ex, 'handle_order_book_message'):
        return
    ex.options.setdefault('watchOrderBook', {})['checksum'] = False
    original = ex.handle_order_book_message

    def handle_order_book_message(client, message, orderbook, messageHash, market=None):
        prev = ex.safe_integer(message, 'prevSeqId')
        last = orderbook['nonce'] if hasattr(orderbook, '__getitem__') else None
        if prev is not None and prev != -1 and last is not None and prev != last:
            symbol = orderbook.get('symbol') if hasattr(orderbook, 'get') else None
            subs = getattr(client, 'subscriptions', None)
            if isinstance(subs, dict):
                subs.pop(messageHash, None)
            if symbol is not None:
                ex.orderbooks.pop(symbol, None)
            client.reject(InvalidNonce(f'{ex.id} {symbol}: order book sequence gap '
                                       f'(prevSeqId {prev} ≠ {last}) — book reset, resubscribe required'),
                          messageHash)
            return orderbook
        return original(client, message, orderbook, messageHash, market)

    ex.handle_order_book_message = handle_order_book_message


def _patch_ws_fills(ex: Any) -> None:
    """WS fills channel (Order book trading → Trade → WS / Fills channel, VIP6+).

    ccxt 4.4.65 doesn't handle it. Trades go into a separate cache
    (``_bytx_fills``, not mixed with myTrades from the orders channel) and are resolved
    on ``fills::myTrades`` and ``fills::myTrades::<symbol>``.
    """
    if not hasattr(ex, 'handle_message'):
        return
    original = ex.handle_message

    def handle_fills(client, message):
        data = ex.safe_list(message, 'data', [])
        if not data:
            return
        cache = getattr(ex, '_bytx_fills', None)
        if cache is None:
            cache = ArrayCacheBySymbolById(ex.safe_integer(ex.options, 'tradesLimit', 1000))
            ex._bytx_fills = cache
        symbols = {}
        for item in data:
            trade = ex.parse_trade(item)
            cache.append(trade)
            symbols[trade['symbol']] = True
        client.resolve(cache, FILLS_HASH)
        for symbol in symbols:
            client.resolve(cache, f'{FILLS_HASH}::{symbol}')

    def handle_message(client, message):
        if isinstance(message, dict) and ex.safe_string_2(message, 'event', 'op') is None:
            arg = ex.safe_dict(message, 'arg', {})
            if ex.safe_string(arg, 'channel') == 'fills':
                if ex.handle_error_message(client, message):
                    handle_fills(client, message)
                return
        return original(client, message)

    ex.handle_message = handle_message


def _patch_ws_notice(ex: Any) -> None:
    """WS: ``{"event":"notice","code":"64010",…}`` is a notice, not an error (WebSocket → Notification).

    ccxt 4.4.65 treats any message with code != '0' as an error and calls ``client.reject(e)`` without an id:
    all of the connection's waiters are rejected, including login. On demo after a reconnect OKX sends
    notice 64010 («WebSocket port 8443 will be retired soon») — the private orders stream didn't
    recover (demo 2026-10-27: a cancel never reached the tracker). The notice is logged
    once per code and goes no further; a connection close on notice is handled by the supervisor.
    """
    if not hasattr(ex, 'handle_message'):
        return
    original = ex.handle_message
    seen: set = set()

    def handle_message(client, message):
        if isinstance(message, dict) and message.get('event') == 'notice':
            code = str(message.get('code') or '')
            if code not in seen:
                seen.add(code)
                logger.warning(f'okx WS notice {code}: {message.get("msg")}')
            return None
        return original(client, message)

    ex.handle_message = handle_message


def _patch_ws_order_trade_fee(ex: Any) -> None:
    """WS orders channel → trade: fee sign as in REST (Order channel → fillFee).

    Docs: «fillFee — last filled fee amount or rebate amount… Negative number represents the user
    transaction fee charged by the platform. Positive number represents rebate». ccxt REST parsing
    (parse_trade) flips the sign, ``order_to_trade`` (WS) doesn't: the WS fill fee came out
    negative (demo 2026-10-29: fees −0.099 instead of +0.099 — profit was overstated).
    """
    if not hasattr(ex, 'order_to_trade'):
        return
    original = ex.order_to_trade

    def order_to_trade(order, market=None):
        trade = original(order, market)
        fee = trade.get('fee') if isinstance(trade, dict) else None
        if isinstance(fee, dict) and fee.get('cost') is not None:
            fee['cost'] = -fee['cost']
            fees = trade.get('fees')
            if isinstance(fees, list) and len(fees) == 1 and isinstance(fees[0], dict):
                fees[0]['cost'] = fee['cost']
        return trade

    ex.order_to_trade = order_to_trade


# WS order operations where OKX requires instIdCode (changelog 2025-11-20; instId in them is deprecated/ignored,
# 2026-03-26 and 2026-04-07; ground_truth/okx/ws_trade_inst_id_code.json). mass-cancel goes by instFamily.
_WS_TRADE_OPS = frozenset({'order', 'batch-orders', 'amend-order', 'batch-amend-orders',
                           'cancel-order', 'batch-cancel-orders'})


def inst_id_code(ex: Any, market: Any) -> Optional[int]:
    """The market instIdCode from Get instruments (``info``) or None (per the docs — null until generated).

    The code differs between demo and production: taken only from this instance's markets, never cached across modes.
    """
    info = market.get('info') if isinstance(market, dict) else None
    code = info.get('instIdCode') if isinstance(info, dict) else None
    return int(code) if code not in (None, '') else None


def _patch_ws_trade_inst_id_code(ex: Any) -> None:
    """WS / Place, Amend, Cancel order (and batch): instIdCode of the market by instId in every ``args[i]``.

    ccxt 4.4.65 sends only instId → demo: sCode 50014 "Parameter instIdCode can not be empty" (2026-11-23).
    A market without a code is left alone: such orders are already routed via REST (``ws_order_route``).
    """
    if not hasattr(ex, 'watch'):
        return
    original = ex.watch

    def watch(url, message_hash, message=None, *args, **kwargs):
        if isinstance(message, dict) and message.get('op') in _WS_TRADE_OPS:
            by_id = getattr(ex, 'markets_by_id', None) or {}
            for arg in message.get('args') or []:
                if isinstance(arg, dict) and arg.get('instIdCode') is None and arg.get('instId') in by_id:
                    code = inst_id_code(ex, by_id[arg['instId']][0])
                    if code is not None:
                        arg['instIdCode'] = code
        return original(url, message_hash, message, *args, **kwargs)

    ex.watch = watch


def _drop_ws_port(urls: Any) -> Any:
    if isinstance(urls, dict):
        return {k: _drop_ws_port(v) for k, v in urls.items()}
    if isinstance(urls, str) and urls.startswith('wss://'):
        return urls.replace(':8443/', '/')
    return urls


def _patch_ws_port(ex: Any) -> None:
    """WS without port 8443 (V5 changelog, Upcoming changes: port 8443 is retired — public internet since
    2026-10-31, «wss://ws.okx.com:8443/ws/v5/public» → «wss://ws.okx.com/ws/v5/public», demo — wspap.okx.com).
    ccxt 4.4.65 connects to :8443 (prod and test): once the port is off, OKX WS would not connect. All addresses are
    fixed (test and those saved by sandbox mode) — before and after set_sandbox_mode."""
    ex.urls = _drop_ws_port(ex.urls)


def session_inst_type(ex: Any) -> str:
    """instType of the session's private subscriptions (WS Order channel / Positions channel: SPOT, MARGIN, SWAP,
    FUTURES, OPTION, ANY): spot session — SPOT; swap — SWAP or FUTURES by the markets it loads; swap + dated — ANY
    (foreign events are dropped by :func:`_patch_ws_foreign_inst`)."""
    if ex.options.get('defaultType') == 'spot':
        return 'SPOT'
    kinds = {'swap': 'SWAP', 'future': 'FUTURES', 'futures': 'FUTURES'}
    types = {kinds[t] for t in ex.options.get('fetchMarkets') or ['swap'] if t in kinds}
    return types.pop() if len(types) == 1 else 'ANY'


def _patch_ws_own_inst_type(ex: Any) -> None:
    """Private channels orders / orders-algo / positions — by the session's instType, not ANY (ccxt default).

    With ANY, a spot order event of the same key reached the swap client, which has no spot markets: ccxt
    ``market()`` raised in the receive loop, ``receive_loop`` called ``client.reset`` and rejected every pending
    future of the connection, including the login of an in-flight ``create_order_ws`` (demo OKX 2026-12-10: the perp
    leg was never sent). In the spot client (markets of all types) perp orders leaked into the spot order stream.
    """
    inst = session_inst_type(ex)
    for name in ('watchOrders', 'watchMyTrades'):
        opts = ex.options.setdefault(name, {})
        if str(opts.get('type', 'ANY')).upper() == 'ANY':
            opts['type'] = inst
    if not hasattr(ex, 'watch_positions'):
        return
    original = ex.watch_positions
    # Positions channel has no SPOT instType (MARGIN, SWAP, FUTURES, OPTION, ANY) — a spot session has no positions
    pos_inst = 'ANY' if inst == 'SPOT' else inst

    async def watch_positions(symbols=None, since=None, limit=None, params={}):
        if not symbols and 'instType' not in (params or {}):
            params = {**(params or {}), 'instType': pos_inst}
        return await original(symbols, since, limit, params)

    ex.watch_positions = watch_positions


def _patch_ws_foreign_inst(ex: Any) -> None:
    """An orders / orders-algo event for an instId that is not among the session's markets (another type of the same
    key, a market listed after load_markets) is skipped with a log line instead of ``market()`` raising in the receive
    loop: ccxt turns the exception into ``client.reset`` and rejects every pending future of the connection (WS
    orders, login). positions are parsed via ``safe_market`` — it does not raise, left as is."""
    if not hasattr(ex, 'handle_orders'):
        return
    seen: set = set()

    def own(message: Any) -> Any:
        by_id = getattr(ex, 'markets_by_id', None)
        data = message.get('data') if isinstance(message, dict) else None
        if not by_id or not isinstance(data, list):
            return message
        keep = []
        for item in data:
            inst_id = item.get('instId') if isinstance(item, dict) else None
            if inst_id and inst_id not in by_id:
                if inst_id not in seen:
                    seen.add(inst_id)
                    logger.warning(f'okx WS {ex.safe_string(message.get("arg") or {}, "channel")}: {inst_id} '
                                   f'is not among the session markets — event skipped')
                continue
            keep.append(item)
        return message if len(keep) == len(data) else ({**message, 'data': keep} if keep else None)

    original = ex.handle_orders

    def handle_orders(client, message, *args):
        message = own(message)
        if message is not None:
            return original(client, message, *args)

    ex.handle_orders = handle_orders


def _patch_ws_relogin(ex: Any) -> None:
    """Login after ``client.reset`` (connection still open): reset drops the ``authenticated`` future while
    ``subscriptions['authenticated']`` stays — ccxt ``authenticate`` created a new future and never sent login:
    it waited forever (every following WS order of the session hung). No live future — log in again."""
    if not hasattr(ex, 'authenticate'):
        return
    original = ex.authenticate

    async def authenticate(params={}):
        url = ex.get_url('users', (params or {}).get('access') or 'private')
        client = (ex.clients or {}).get(url)
        if client is not None and 'authenticated' in client.subscriptions and 'authenticated' not in client.futures:
            del client.subscriptions['authenticated']
        return await original(params)

    ex.authenticate = authenticate


def apply(exchange: Any) -> None:
    """ccxt okx instance patches (repeated call is a no-op)."""
    if getattr(exchange, '_bytx_okx_fixes', False):
        return
    exchange._bytx_okx_fixes = True
    _patch_parse_market(exchange)
    _patch_parse_funding_rate(exchange)
    _patch_parse_trade(exchange)
    _patch_create_order_request(exchange)
    _patch_order_book_checksum(exchange)
    _patch_ws_fills(exchange)
    _patch_ws_notice(exchange)
    _patch_ws_order_trade_fee(exchange)
    _patch_ws_trade_inst_id_code(exchange)
    _patch_ws_port(exchange)
    _patch_ws_own_inst_type(exchange)
    _patch_ws_foreign_inst(exchange)
    _patch_ws_relogin(exchange)
