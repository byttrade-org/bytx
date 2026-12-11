"""ccxt 4.4.65 fixes for bybit (see tests/ground_truth).

Reference — Bybit V5 docs (https://bybit-exchange.github.io/docs/v5):

- market/instrument: ``lotSizeFilter.minNotionalValue`` (linear/inverse) — minimum
  order notional; ccxt sets ``limits.cost.min = None``;
- market/orderbook, websocket/public/orderbook: ``u`` — Update ID; ccxt doesn't fill
  the book ``nonce`` in either REST or WS;
- order/open-order: for ``linear``/``spot`` ``cumExecFee`` is Deprecated, the fee is
  in ``cumFeeDetail`` ({coin: amount}); ccxt reads only ``cumExecFee``;
- position/position: realized PnL of the current position is ``curRealisedPnl``; ccxt takes
  ``closedPnl``, which position/list and WS position lack (it exists only in closed-pnl);
- websocket/private/position: in hedge mode ``positionIdx`` 1 is the Buy side, 2 — Sell; an empty side has
  ``side`` = ``""``. ccxt treats an empty ``side`` as closing BOTH sides and zeroes in the cache the long that
  just arrived in the same push (demo 2026-10-30: an open 0.01 was always 0 in the stream — the Bybit position
  stream «didn't respond», 4 answers out of 378 reads).
- order/history: a terminal order (Cancelled, Rejected, Deactivated) has ``leavesQty`` = "0" — ccxt takes it as
  ``remaining``, and a canceled order looks fully filled; remaining ← qty − cumExecQty.
- order/batch-cancel: each order's code is ``retExtInfo.list`` at the same index (docs example: rejection 170213
  «Order does not exist.», empty ``orderId``). ccxt 4.4.65 merges the code into the ``result.list`` row for
  create-batch and amend-batch, but not for cancel-batch: an item rejection (including rate limit 10006) looked
  like a cancel.
- websocket/private/order, spot: ccxt ``parse_ws_spot_order`` takes the fee currency from ``N`` (a v3 field), v5
  has no such field — the fee came without a currency. Currency ← ``cumFeeDetail`` → ``feeCurrency`` → the enum
  rule «Spot Fee Currency Instruction»: fee > 0 — buy in base, sell in the settle currency; < 0 (maker rebate) —
  the other way round.
- order/history (since 2026-12-03): without ``orderStatus`` Cancelled, Rejected and Deactivated are not returned —
  only when the status is given explicitly (for 24 h), and an explicit Cancelled excludes partially filled orders.
  ccxt 4.4.65 ``fetch_canceled_and_closed_orders`` sends no status — cancelled orders were lost; each of the three
  statuses is now requested separately (demo still follows the old rule and rejects a comma-separated list, 10001
  «Order status is wrong.»; a single status works on both).
- websocket/private/order, execution, position: for the unified account ccxt subscribes to the all-in-one topics
  ``order`` / ``execution`` / ``position`` (all categories) — a spot order event of the same key reached the swap
  session, where ``DOGEUSDT`` exists only as linear, and was parsed as the perp order ``DOGE/USDT:USDT`` (and vice
  versa in a spot session). Subscription — the session's categorised topics (``order.spot`` / ``order.linear`` +
  ``order.inverse``; the docs do not allow all-in-one and categorised topics in one request). Positions — the
  all-in-one topic ``position``: demo (stream-demo, 2026-12-11) rejects ``position.inverse``, and on a rejected
  subscription ccxt rejects every pending wait of the connection — orders/fills of a swap session went silent; the
  topic has no spot positions, foreign categories are dropped by the SDK stream.
"""
from __future__ import annotations

from typing import Any

_PATCHED_ATTR = '_bytx_bybit_fixes'


def apply(exchange: Any) -> None:
    """ccxt bybit instance patches (repeated call is a no-op)."""
    if getattr(exchange, _PATCHED_ATTR, False):
        return
    _patch_future_markets(exchange)
    _patch_order_book_nonce(exchange)
    _patch_order_fee(exchange)
    _patch_ws_spot_order_fee(exchange)
    _patch_order_remaining(exchange)
    _patch_position_realized_pnl(exchange)
    _patch_ws_order_book_levels(exchange)
    _patch_ticker_time(exchange)
    _patch_ws_hedge_position_side(exchange)
    _patch_cancel_batch_codes(exchange)
    _patch_canceled_and_closed_orders(exchange)
    _patch_ws_private_categories(exchange)
    setattr(exchange, _PATCHED_ATTR, True)


def _patch_future_markets(ex: Any) -> None:
    """limits.cost.min ← lotSizeFilter.minNotionalValue (market/instrument, linear/inverse)."""
    orig = ex.fetch_future_markets

    async def fetch_future_markets(params):
        markets = await orig(params)
        for m in markets:
            lot = (m.get('info') or {}).get('lotSizeFilter') or {}
            min_notional = ex.safe_number(lot, 'minNotionalValue')
            if min_notional is None:
                continue
            cost = m.setdefault('limits', {}).setdefault('cost', {})
            if cost.get('min') is None:
                cost['min'] = min_notional
        return markets

    ex.fetch_future_markets = fetch_future_markets


def _patch_order_book_nonce(ex: Any) -> None:
    """Book nonce ← ``u`` (Update ID) — REST market/orderbook and WS orderbook."""
    orig_parse = ex.parse_order_book

    def parse_order_book(orderbook, *args, **kwargs):
        result = orig_parse(orderbook, *args, **kwargs)
        if result.get('nonce') is None and isinstance(orderbook, dict):
            result['nonce'] = ex.safe_integer(orderbook, 'u')
        return result

    ex.parse_order_book = parse_order_book

    if not hasattr(ex, 'handle_order_book'):  # REST instance without ccxt.pro
        return
    orig_handle = ex.handle_order_book

    def handle_order_book(client, message):
        # snapshot: nonce arrives via parse_order_book → reset(snapshot);
        # delta: ccxt doesn't touch nonce — set it before resolve inside the handler
        data = message.get('data')
        symbol = None
        if message.get('type') == 'delta' and isinstance(data, dict):
            market_type = 'spot' if 'spot' in (client.url or '') else 'contract'
            symbol = ex.safe_market(data.get('s'), None, None, market_type)['symbol']
            book = ex.orderbooks.get(symbol)
            if book is not None:
                book['nonce'] = ex.safe_integer(data, 'u')
        orig_handle(client, message)
        if symbol is not None and symbol in ex.orderbooks:
            ex.orderbooks[symbol]['nonce'] = ex.safe_integer(data, 'u')

    ex.handle_order_book = handle_order_book


def _patch_order_fee(ex: Any) -> None:
    """linear/spot order fee ← cumFeeDetail (order/open-order: cumExecFee Deprecated)."""
    orig = ex.parse_order

    def parse_order(order, market=None):
        result = orig(order, market)
        detail = order.get('cumFeeDetail') if isinstance(order, dict) else None
        if not isinstance(detail, dict) or not detail:
            return result
        category = order.get('category')
        if category is None:
            m = ex.safe_market(order.get('symbol'), market)
            category = 'spot' if m.get('spot') else 'linear' if m.get('linear') else None
        if category not in ('linear', 'spot'):
            return result  # inverse/option: cumExecFee is the current field
        return _set_detail_fees(ex, result, detail)

    ex.parse_order = parse_order


def _set_detail_fees(ex: Any, result: dict, detail: dict) -> dict:
    fees = [{'cost': ex.parse_number(cost), 'currency': ex.safe_currency_code(coin)}
            for coin, cost in detail.items() if cost not in (None, '')]
    if fees:
        result['fees'] = fees
        result['fee'] = dict(fees[0]) if len(fees) == 1 else None
    return result


def _patch_ws_spot_order_fee(ex: Any) -> None:
    """Spot order fee currency from WS ``order`` (ccxt reads v3 ``N``): ``cumFeeDetail`` → ``feeCurrency`` →
    the Bybit rule by side and fee sign."""
    if not hasattr(ex, 'parse_ws_spot_order'):  # REST instance without ccxt.pro
        return
    orig = ex.parse_ws_spot_order

    def parse_ws_spot_order(order, market=None):
        result = orig(order, market)
        if not isinstance(order, dict):
            return result
        detail = order.get('cumFeeDetail')
        if isinstance(detail, dict) and detail:
            return _set_detail_fees(ex, result, detail)
        fee = result.get('fee')
        if not fee or fee.get('currency') is not None:
            return result
        code = ex.safe_currency_code(order['feeCurrency']) if order.get('feeCurrency') else None
        if code is None:
            m = ex.safe_market(order.get('symbol'), market, None, 'spot')
            cost = ex.safe_number(fee, 'cost') or 0
            base_side = 'buy' if cost > 0 else 'sell'   # < 0 — maker rebate: buy pays in the settle currency
            code = m.get('base') if result.get('side') == base_side else m.get('quote')
        result['fee'] = {**fee, 'currency': code}
        return result

    ex.parse_ws_spot_order = parse_ws_spot_order


def _patch_order_remaining(ex: Any) -> None:
    """Terminal order remaining ← qty − cumExecQty (order/history: Cancelled has ``leavesQty`` = "0").

    ccxt takes remaining from ``leavesQty``, so a canceled (including partially filled) order looks
    fully filled — the consumer doesn't re-create the canceled level.
    """
    orig = ex.parse_order

    def parse_order(order, market=None):
        result = orig(order, market)
        amount, filled = result.get('amount'), result.get('filled')
        if result.get('status') in ('canceled', 'rejected', 'expired') and amount and filled is not None:
            result['remaining'] = ex.parse_number(ex.number_to_string(max(amount - filled, 0)))
        return result

    ex.parse_order = parse_order


def _patch_position_realized_pnl(ex: Any) -> None:
    """Position realizedPnl ← curRealisedPnl (position/list, WS position)."""
    orig = ex.parse_position

    def parse_position(position, market=None):
        result = orig(position, market)
        # closed-pnl (fetch_positions_history) — closedPnl is documented there, left alone
        if isinstance(position, dict) and 'closedPnl' not in position and 'curRealisedPnl' in position:
            result['realizedPnl'] = ex.safe_number(position, 'curRealisedPnl')
        return result

    ex.parse_position = parse_position


# ─── WS order book: depth levels per current docs ───────────────────────────

# Docs websocket/public/orderbook: linear/inverse and spot — 1, 50, 200, 1000; option — 25, 100.
# ccxt 4.4.65 subscribes contracts to 500 by default (the level was removed — the exchange answers
# «handler not found») and doesn't allow 1000.
WS_BOOK_LEVELS = (1, 50, 200, 1000)
WS_BOOK_LEVELS_OPTION = (25, 100)


def ws_book_limit(depth: Any, option: bool = False) -> int:
    """Subscription level for the requested depth: the smallest ≥ depth (default 50 / 25)."""
    levels = WS_BOOK_LEVELS_OPTION if option else WS_BOOK_LEVELS
    if depth is None:
        return levels[0] if option else 50
    for level in levels:
        if level >= int(depth):
            return level
    return levels[-1]


def _patch_ws_order_book_levels(ex: Any) -> None:
    if not hasattr(ex, 'watch_order_book_for_symbols'):
        return  # REST instance

    async def watch_order_book_for_symbols(symbols, limit=None, params={}):  # noqa: B006 — ccxt signature
        await ex.load_markets()
        if not symbols:
            raise ex.ArgumentsRequired(ex.id + ' watchOrderBookForSymbols() requires a non-empty array of symbols') \
                if hasattr(ex, 'ArgumentsRequired') else ValueError('at least one symbol is required')
        symbols = ex.market_symbols(symbols)
        url = await ex.get_url_by_market_type(symbols[0], False, 'watchOrderBook', params)
        params = ex.clean_params(params)
        market = ex.market(symbols[0])
        option = bool(market.get('option'))
        levels = WS_BOOK_LEVELS_OPTION if option else WS_BOOK_LEVELS
        if limit is None or int(limit) not in levels:
            limit = ws_book_limit(limit, option)
        topics = [f'orderbook.{limit}.{ex.market_id(s)}' for s in symbols]
        hashes = [f'orderbook:{s}' for s in symbols]
        orderbook = await ex.watch_topics(url, hashes, topics, params)
        return orderbook.limit()

    ex.watch_order_book_for_symbols = watch_order_book_for_symbols


def _patch_ticker_time(ex: Any) -> None:
    """Ticker time: market/tickers returns it at the response root («time»), not in the list
    items — ccxt reads ticker['time'] and leaves timestamp=None (live check)."""
    original = getattr(ex, 'publicGetV5MarketTickers', None)
    if original is None:
        return

    async def public_get_v5_market_tickers(params={}, *args, **kwargs):  # noqa: B006 — ccxt signature
        response = await original(params, *args, **kwargs)
        stamp = response.get('time') if isinstance(response, dict) else None
        items = ((response or {}).get('result') or {}).get('list') if isinstance(response, dict) else None
        if stamp is not None and isinstance(items, list):
            for item in items:
                if isinstance(item, dict) and item.get('time') is None:
                    item['time'] = stamp
        return response

    ex.publicGetV5MarketTickers = public_get_v5_market_tickers
    ex.public_get_v5_market_tickers = public_get_v5_market_tickers


def _patch_cancel_batch_codes(ex: Any) -> None:
    """order/batch-cancel: the per-order code ``retExtInfo.list[i]`` goes into the ``result.list[i]`` row (as ccxt does
    for create-batch and amend-batch): an item with a non-zero ``code`` is parsed as a rejection, not a cancel."""
    original = getattr(ex, 'privatePostV5OrderCancelBatch', None)
    if original is None:
        return

    async def private_post_v5_order_cancel_batch(params={}, *args, **kwargs):  # noqa: B006 — ccxt signature
        response = await original(params, *args, **kwargs)
        result = response.get('result') if isinstance(response, dict) else None
        info = response.get('retExtInfo') if isinstance(response, dict) else None
        rows = result.get('list') if isinstance(result, dict) else None
        codes = info.get('list') if isinstance(info, dict) else None
        if isinstance(rows, list) and isinstance(codes, list):
            for row, code in zip(rows, codes):
                if isinstance(row, dict) and isinstance(code, dict) and str(code.get('code', 0)) not in ('0', ''):
                    row.update(code)
        return response

    ex.privatePostV5OrderCancelBatch = private_post_v5_order_cancel_batch
    ex.private_post_v5_order_cancel_batch = private_post_v5_order_cancel_batch


# order/history: statuses not returned without orderStatus (V5 changelog, 2026-12-03)
_HIDDEN_STATUSES = ('Cancelled', 'Rejected', 'Deactivated')


def _patch_canceled_and_closed_orders(ex: Any) -> None:
    """fetch_canceled_and_closed_orders without ``orderStatus`` — a request without a status (filled and partially
    filled) plus one request for each of Cancelled, Rejected, Deactivated; duplicates by id dropped, ``limit`` — latest."""
    original = getattr(ex, 'fetch_canceled_and_closed_orders', None)
    if original is None:
        return

    async def fetch_canceled_and_closed_orders(symbol=None, since=None, limit=None, params={}):  # noqa: B006 — ccxt
        paginate, _ = ex.handle_option_and_params(params, 'fetchCanceledAndClosedOrders', 'paginate')
        if paginate or 'orderStatus' in params or 'cursor' in params:
            return await original(symbol, since, limit, params)
        rows = await original(symbol, since, limit, params)
        for status in _HIDDEN_STATUSES:
            rows += await original(symbol, since, limit, {**params, 'orderStatus': status})
        by_id: dict = {}
        for o in rows:
            by_id.setdefault(o.get('id'), o)
        out = sorted(by_id.values(), key=lambda o: o.get('timestamp') or 0)
        return out[-limit:] if limit else out

    ex.fetch_canceled_and_closed_orders = fetch_canceled_and_closed_orders


_HEDGE_IDX_SIDE = {1: 'Buy', 2: 'Sell'}


def _patch_ws_hedge_position_side(ex: Any) -> None:
    """WS position: empty ``side`` of a hedge side ← side by ``positionIdx`` (1 Buy, 2 Sell)."""
    if not hasattr(ex, 'handle_positions'):  # REST instance without ccxt.pro
        return
    orig_handle = ex.handle_positions

    def handle_positions(client, message):
        for row in (message.get('data') or []) if isinstance(message, dict) else []:
            if isinstance(row, dict) and not row.get('side'):
                side = _HEDGE_IDX_SIDE.get(ex.safe_integer(row, 'positionIdx'))
                if side is not None:
                    row['side'] = side
        orig_handle(client, message)

    ex.handle_positions = handle_positions


_CATEGORY_TOPICS = ('order', 'execution')   # position — all-in-one topic (see the module)


def session_categories(ex: Any) -> list[str]:
    """Session categories: spot — ['spot']; swap — linear/inverse among the loaded markets (both by default)."""
    if ex.options.get('defaultType') == 'spot':
        return ['spot']
    loaded = ex.options.get('fetchMarkets') or ['linear', 'inverse']
    return [c for c in ('linear', 'inverse') if c in loaded] or ['linear', 'inverse']


def _patch_ws_private_categories(ex: Any) -> None:
    """Private topics of the unified account — the session's categorised topics (see module, websocket/private/order)."""
    if not hasattr(ex, 'watch_topics'):
        return

    def own(url: Any, topics: Any) -> Any:
        if 'v5/private' not in str(url) or not isinstance(topics, list):
            return topics
        cats = session_categories(ex)
        out = []
        for t in topics:
            cs = cats if t in _CATEGORY_TOPICS else []
            out.extend(f'{t}.{c}' for c in cs) if cs else out.append(t)
        return out

    watch_topics, un_watch_topics = ex.watch_topics, ex.un_watch_topics

    async def watch_topics_own(url, messageHashes, topics, params={}):
        return await watch_topics(url, messageHashes, own(url, topics), params)

    async def un_watch_topics_own(url, topic, symbols, messageHashes, subMessageHashes, topics, params={},
                                  subExtension={}):
        return await un_watch_topics(url, topic, symbols, messageHashes, subMessageHashes, own(url, topics), params,
                                     subExtension)

    ex.watch_topics, ex.un_watch_topics = watch_topics_own, un_watch_topics_own
