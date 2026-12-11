"""Public WS streams: order book, ticker, best prices, trades, candles, liquidations.

Each function builds a :class:`FeedSpec` — how to call ccxt ``watch_*`` and how to parse
the response into :mod:`bytx.types` models (amounts in base coin, via :mod:`bytx.convert`).
"""
from __future__ import annotations

import asyncio
import inspect
import time
from typing import Any, Optional

from bytx import convert
from bytx.errors import NotSupported
from bytx.streams.orderbook import check_book, reset_book_state, to_book
from bytx.streams.supervisor import Feed, FeedSpec
from bytx.types import Market


def symbol_tokens(symbol: str, market: Optional[Market]) -> tuple[str, ...]:
    """Substrings used to find the stream's ccxt client in ``exchange.clients``.

    Numeric ids (hyperliquid: '0', '1'…) and too-short strings are skipped —
    they would match other subscriptions.
    """
    tokens = {symbol}
    if market is not None and market.id:
        for mid in (market.id, market.id.lower()):
            if len(mid) >= 3 and any(c.isalpha() for c in mid):
                tokens.add(mid)
    return tuple(sorted(tokens))


def _unwatch(ccxt_ex: Any, method: str, *args: Any) -> Any:
    """Topic unsubscribe via ccxt ``un_watch_*`` (None — ccxt has none for this exchange).

    ccxt base class stubs (raising NotSupported) do not count as an unsubscribe.
    """
    fn = getattr(ccxt_ex, method, None)
    if fn is None:
        return None
    if method not in getattr(ccxt_ex, '__dict__', {}):
        owner = next((k for k in type(ccxt_ex).__mro__ if method in k.__dict__), None)
        if owner is None or owner.__module__.startswith(('ccxt.base.', 'ccxt.async_support.base.')):
            return None
    return lambda: fn(*args)


def _require(ccxt_ex: Any, capability: str, name: str) -> None:
    if not ccxt_ex.has.get(capability):
        raise NotSupported(f'{capability} is not supported', exchange=name)


class BookMode:
    """Book mode: diffs ('diff') or a partial snapshot ('partial') and automatic switching between them.

    Diffs lagging by more than ``lag_ms`` for longer than ``lag_for`` s in a row (narrow WS bandwidth to the exchange)
    switch to a snapshot of ``levels`` levels. Back to diffs — a probe no earlier than in ``hold`` s; if the probe lags
    again, the next delay is twice as long (up to ``hold_max``): subscriptions do not flip in a loop.
    """

    lag_ms = 3000.0
    lag_for = 10.0
    hold = 300.0
    hold_max = 3600.0

    def __init__(self, levels: int, auto: bool, forced: bool) -> None:
        self.levels, self.auto, self.forced = levels, auto, forced
        self.mode = 'partial' if forced else 'diff'
        self.reason: Optional[str] = 'partial requested' if forced else None
        self._over_since: Optional[float] = None   # since when diffs have been lagging in a row
        self._until = 0.0                          # partial: no diff probe before this
        self._probe_at: Optional[float] = None     # a diff probe is running (since this moment)
        self._hold = self.hold

    def observe(self, lag_ms: Optional[float], now: float) -> Optional[str]:
        """Delivery delay of the next message → new mode or None."""
        if self.forced or not self.auto:
            return None
        if self.mode == 'partial':
            if now < self._until:
                return None
            self.mode, self.reason, self._probe_at, self._over_since = \
                'diff', f'diff probe after {self._hold:.0f} s of snapshots', now, None
            return 'diff'
        if lag_ms is None or lag_ms <= self.lag_ms:
            self._over_since = None
            if self._probe_at is not None and now - self._probe_at >= self.hold:
                self._probe_at, self._hold = None, self.hold      # the probe passed: the delay is base again
            return None
        if self._over_since is None:
            self._over_since = now
        if now - self._over_since < self.lag_for:
            return None
        if self._probe_at is not None:                            # the probe failed — longer on snapshots
            self._hold = min(self._hold * 2, self.hold_max)
        self.mode, self._probe_at, self._over_since, self._until = 'partial', None, None, now + self._hold
        self.reason = (f'diffs lag > {self.lag_ms / 1000:.0f} s for longer than {self.lag_for:.0f} s '
                       f'(last delay {lag_ms / 1000:.1f} s)')
        return 'partial'


def order_book(hub: Any, symbol: str, market: Optional[Market], *, limit: Optional[int] = None,
               depth: Optional[int] = None, params: Optional[dict] = None, partial: Optional[int] = None,
               auto_partial: bool = True) -> FeedSpec:
    """Order book. ``limit`` goes to ccxt (exchange subscription depth, values differ per exchange);
    the consumer depth (``depth``) is sliced locally, and consumers with different
    depths share one subscription.

    ``partial`` (5/10/20) — partial book: a snapshot of N levels instead of diffs (Binance — its own stream
    ``depth{N}@100ms``; OKX — ``books5``, Bitget — ``books5``/``books15`` via ccxt). ``auto_partial`` (Binance,
    default): diffs lagging > 3 s for longer than 10 s switch to a 20-level snapshot, back — a probe in 5 min and
    later; an ``on_state`` event with ``state='mode'``, the mode — in ``stats()`` (``mode``, ``mode_reason``).
    """
    from bytx.native import binance_partial
    ex = hub.ccxt
    _require(ex, 'watchOrderBook', hub.name)
    p = dict(params or {})
    if partial is not None and ex.id != 'binance':
        if ex.id == 'okx' and partial <= 5:
            limit = 5                                   # books5
        elif ex.id == 'bitget' and partial <= 15:
            limit = 5 if partial <= 5 else 15           # books5 / books15
        else:
            raise NotSupported(f'partial book of {partial} levels: binance 5/10/20, okx 5, bitget 5/15',
                               exchange=hub.name)
        partial = None                                  # the ccxt subscription itself delivers the snapshot
    if limit is None and depth is not None:
        limit = ws_book_limit(ex.id, market, depth)
    native_ok = binance_partial.available(ex.id, market) and not p
    if partial is not None and not native_ok:
        raise NotSupported('Binance partial book: spot and USDⓈ-M without params', exchange=hub.name)
    mode = BookMode(partial or 20, auto_partial and native_ok, partial is not None) if native_ok else None
    watcher = (binance_partial.Watcher(ex, market.id, mode.levels, market.type == 'spot')
               if mode is not None else None)
    tasks: set = set()

    def watch() -> Any:
        if mode is not None and mode.mode == 'partial':
            return watcher.next()
        return ex.watch_order_book(symbol, limit, p)

    def switch(feed: Feed, new: str) -> None:
        reset_book_state(feed)
        feed.stats.mode, feed.stats.mode_reason = new, mode.reason
        if new == 'diff':
            stop: Any = watcher.stop()
        else:
            un = _unwatch(ex, 'un_watch_order_book', symbol, p)
            stop = un() if un is not None else None
        if stop is not None and inspect.isawaitable(stop):
            task = asyncio.ensure_future(stop)
            tasks.add(task)
            task.add_done_callback(lambda t: (tasks.discard(t), t.cancelled() or t.exception()))
        feed.hub._emit('mode', feed, reason=f'{new}: {mode.reason}')

    def conv(raw: Any, feed: Feed) -> list:
        if raw is None:
            return []
        if mode is not None:
            if feed.stats.mode is None:
                feed.stats.mode, feed.stats.mode_reason = mode.mode, mode.reason
            if mode.mode == 'partial' and 'bids' not in raw:
                raw = binance_partial.to_raw(raw, symbol)
            ts = raw.get('timestamp')
            new = mode.observe(None if not ts else feed.hub.exchange_now_ms() - ts, time.time())
            if new is not None:
                switch(feed, new)
                return []   # a book of the old mode: its nonce after the reset would cause a false resync on the first book of the new one
        return [to_book(raw, market, feed.depth)]

    diff_unwatch = _unwatch(ex, 'un_watch_order_book', symbol, p)

    def unwatch() -> Any:
        if mode is not None and mode.mode == 'partial':
            return watcher.stop()
        return diff_unwatch() if diff_unwatch is not None else asyncio.sleep(0)

    def close() -> None:
        if watcher is not None and mode is not None and mode.mode == 'partial':
            task = asyncio.ensure_future(watcher.stop())
            tasks.add(task)
            task.add_done_callback(lambda t: (tasks.discard(t), t.cancelled() or t.exception()))

    key = ('order_book', symbol, limit, _frozen(p)) if partial is None else ('order_book', symbol, limit, _frozen(p),
                                                                              'partial', partial)
    return FeedSpec(kind='order_book', key=key, symbol=symbol,
                    watch=watch, convert=conv, policy='latest', tokens=symbol_tokens(symbol, market),
                    check=check_book, on_reconnect=reset_book_state,
                    unwatch=unwatch if mode is not None or diff_unwatch is not None else None, close=close)


def ws_book_limit(exchange_id: str, market: Optional[Market], depth: int) -> Optional[int]:
    """Exchange subscription depth for the depth the consumer needs (None — ccxt default)."""
    if exchange_id == 'bybit':
        from bytx.exchanges.bybit.ccxt_fixes import ws_book_limit as bybit_limit
        return bybit_limit(depth, option=bool(market and market.raw.get('option')))
    return None


def ticker(hub: Any, symbol: str, market: Optional[Market], *, params: Optional[dict] = None) -> FeedSpec:
    ex = hub.ccxt
    _require(ex, 'watchTicker', hub.name)
    p = dict(params or {})

    def watch() -> Any:
        return ex.watch_ticker(symbol, p)

    def conv(raw: Any, feed: Feed) -> list:
        return [convert.ticker(raw, market)] if raw else []

    return FeedSpec(kind='ticker', key=('ticker', symbol, _frozen(p)), symbol=symbol, watch=watch,
                    convert=conv, policy='latest', tokens=symbol_tokens(symbol, market),
                    unwatch=_unwatch(ex, 'un_watch_ticker', symbol, p))


def best_bid_ask(hub: Any, symbol: str, market: Optional[Market], *,
                 params: Optional[dict] = None) -> FeedSpec:
    """Best bid/ask: ``watch_bids_asks`` (bookTicker / bbo) where the exchange supports it, otherwise the ticker."""
    ex = hub.ccxt
    p = dict(params or {})
    if not ex.has.get('watchBidsAsks'):
        _require(ex, 'watchTicker', hub.name)
        unwatch = _unwatch(ex, 'un_watch_ticker', symbol, p)

        def watch() -> Any:
            return ex.watch_ticker(symbol, p)

        def conv(raw: Any, feed: Feed) -> list:
            return [convert.ticker(raw, market)] if raw else []
    else:
        unwatch = _unwatch(ex, 'un_watch_bids_asks', [symbol], p)

        def watch() -> Any:
            return ex.watch_bids_asks([symbol], p)

        def conv(raw: Any, feed: Feed) -> list:
            t = (raw or {}).get(symbol)
            return [convert.ticker(t, market)] if t else []

    return FeedSpec(kind='best_bid_ask', key=('best_bid_ask', symbol, _frozen(p)), symbol=symbol,
                    watch=watch, convert=conv, policy='latest', tokens=symbol_tokens(symbol, market),
                    unwatch=unwatch)


def trades(hub: Any, symbol: str, market: Optional[Market], *, params: Optional[dict] = None) -> FeedSpec:
    """Trade tape. ccxt (newUpdates) returns only trades new since the previous call."""
    ex = hub.ccxt
    _require(ex, 'watchTrades', hub.name)
    p = dict(params or {})

    def watch() -> Any:
        return ex.watch_trades(symbol, None, None, p)

    def conv(raw: Any, feed: Feed) -> list:
        return [convert.trade(t, market) for t in raw or []]

    return FeedSpec(kind='trades', key=('trades', symbol, _frozen(p)), symbol=symbol, watch=watch,
                    convert=conv, policy='queue', tokens=symbol_tokens(symbol, market),
                    unwatch=_unwatch(ex, 'un_watch_trades', symbol, p))


def candles(hub: Any, symbol: str, market: Optional[Market], *, timeframe: str = '1m',
            params: Optional[dict] = None) -> FeedSpec:
    """Candles: every update of the current candle (and the close of the previous one)."""
    ex = hub.ccxt
    _require(ex, 'watchOHLCV', hub.name)
    p = dict(params or {})

    def watch() -> Any:
        return ex.watch_ohlcv(symbol, timeframe, None, None, p)

    def conv(raw: Any, feed: Feed) -> list:
        return [convert.candle(c, ex.id, market) for c in raw or []]

    return FeedSpec(kind='candles', key=('candles', symbol, timeframe, _frozen(p)), symbol=symbol,
                    watch=watch, convert=conv, policy='queue', tokens=symbol_tokens(symbol, market),
                    timestamp=lambda c: None,   # candle open time is not the message time
                    unwatch=_unwatch(ex, 'un_watch_ohlcv', symbol, timeframe, p))


def _frozen(params: dict) -> Optional[tuple]:
    return tuple(sorted((k, repr(v)) for k, v in params.items())) or None


def liquidations(hub: Any, symbol: str, market: Optional[Market], *, params: Optional[dict] = None) -> FeedSpec:
    """Market liquidations (:class:`~bytx.types.Liquidation`): Binance, Bybit, OKX, Bitget, Gate — linear perps.

    Subscription and parsing are our own, per the docs (:mod:`bytx.native.liquidations`); the connection is the ccxt client's.
    """
    from bytx.native.liquidations import Watcher, message_hash
    from bytx.types import Liquidation
    if market is None or not market.id or market.type != 'swap' or not market.raw.get('linear'):
        raise NotSupported(f'{symbol}: liquidations — linear perpetuals only', exchange=hub.name)
    w = Watcher(hub.ccxt, hub.ccxt.id, market.id)

    def conv(raw: Any, feed: Feed) -> list:
        return [Liquidation(symbol, side, price, size, value, ts, w.sampled,
                            {'id': mid, 'side': side, 'price': price, 'size': size, 'value': value, 'ts': ts})
                for mid, side, price, size, value, ts in raw or []]

    return FeedSpec(kind='liquidations', key=('liquidations', symbol), symbol=symbol, watch=w.next, convert=conv,
                    policy='queue', tokens=(message_hash(market.id),), close=w.stop)


BUILDERS = {
    'order_book': order_book,
    'ticker': ticker,
    'best_bid_ask': best_bid_ask,
    'trades': trades,
    'candles': candles,
    'liquidations': liquidations,
}

__all__ = ['BUILDERS', 'order_book', 'ticker', 'best_bid_ask', 'trades', 'candles', 'liquidations', 'symbol_tokens']
