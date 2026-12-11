"""Binance partial book (``<symbol>@depth{5|10|20}@100ms``): a snapshot of N levels instead of diffs.

ccxt does not support it (always ``@depth`` diffs). Needed where WS bandwidth to Binance is narrow: BTC diffs are
~7 KB × 10/s, a depth20 snapshot ~1.5 KB × 10/s (measured 2026-12-03: with ~5–10 KB/s per connection diffs lagged up
to 20 s, depth20 arrived with ~40 ms delay).

The connection is the ccxt client (proxy, ping, reconnect); a ``SUBSCRIBE`` on the combined route
(``/public/stream`` USDⓈ-M, ``/stream`` spot): the message carries the stream name — several symbols and depths on one
connection. Fields per the «Partial Book Depth Streams» docs: USDⓈ-M — ``E``, ``T``, ``s``, ``U``, ``u``, ``pu``,
``b``, ``a``; spot — ``lastUpdateId``, ``bids``, ``asks`` (no event time).
"""
from __future__ import annotations

import itertools
from typing import Any, Optional

from bytx.errors import ExchangeError, NotSupported

LEVELS = (5, 10, 20)
_ATTR = '_bytx_pbook'
_IDS = itertools.count(920001)


def url(ex: Any, spot: bool) -> str:
    if spot:
        base = ex.urls['api']['ws']['spot'].rstrip('/')
        return (base[:-3] if base.endswith('/ws') else base) + '/stream'
    base = ex.urls['api']['ws']['future'].rstrip('/')
    for tail in ('/ws', '/market', '/public'):
        base = base[:-len(tail)] if base.endswith(tail) else base
    return base + '/public/stream'   # depth is a high-frequency stream, the /public route (like diffs in the SDK)


def stream_name(market_id: str, levels: int) -> str:
    if levels not in LEVELS:
        raise NotSupported(f'Binance partial book: {", ".join(map(str, LEVELS))} levels, not {levels}',
                           exchange='binance')
    return f'{market_id.lower()}@depth{levels}@100ms'


def to_raw(data: dict, symbol: str) -> dict:
    """Exchange message → book dict in ccxt form (for ``streams.orderbook.to_book``)."""
    bids = data.get('b') if 'b' in data else data.get('bids')
    asks = data.get('a') if 'a' in data else data.get('asks')
    return {'symbol': symbol, 'bids': [[float(p), float(q)] for p, q in bids or ()],
            'asks': [[float(p), float(q)] for p, q in asks or ()],
            'timestamp': data.get('E'), 'nonce': data.get('u', data.get('lastUpdateId'))}


def _state(ex: Any) -> dict:
    st = getattr(ex, _ATTR, None)
    if st is None:
        st = {'latest': {}, 'ids': set()}
        setattr(ex, _ATTR, st)
    return st


def _hook(ex: Any, client: Any) -> None:
    original = client.on_message_callback
    if getattr(original, _ATTR, False):
        return

    def on_message(c: Any, message: Any) -> Any:
        st = _state(ex)
        if isinstance(message, dict):
            name = message.get('stream')
            if isinstance(name, str) and name in st['latest']:
                st['latest'][name] = message.get('data')
                c.resolve(True, name)
                return None
            if message.get('id') in st['ids']:
                if message.get('error'):
                    err = ExchangeError(f"binance partial depth: {message['error']}", exchange='binance')
                    for name in list(st['latest']):
                        c.reject(err, name)
                return None
        return original(c, message)

    setattr(on_message, _ATTR, True)
    client.on_message_callback = on_message


class Watcher:
    """Reading snapshots of one stream: ``await next()`` → the latest message (older ones are not needed)."""

    def __init__(self, ex: Any, market_id: str, levels: int, spot: bool) -> None:
        self.ex, self.name, self.url = ex, stream_name(market_id, levels), url(ex, spot)

    async def next(self) -> dict:
        st = _state(self.ex)
        if st['latest'].get(self.name) is None:
            st['latest'].setdefault(self.name, None)
            _hook(self.ex, self.ex.client(self.url))
            rid = next(_IDS)
            st['ids'].add(rid)
            await self.ex.watch(self.url, self.name, {'method': 'SUBSCRIBE', 'params': [self.name], 'id': rid},
                                self.name)
        data, st['latest'][self.name] = st['latest'][self.name], None
        return data

    async def stop(self) -> None:
        """Unsubscribe the stream (the connection stays for other symbols)."""
        st = _state(self.ex)
        if st['latest'].pop(self.name, ()) == ():
            return
        client = self.ex.clients.get(self.url)
        if client is None:
            return
        client.subscriptions.pop(self.name, None)
        rid = next(_IDS)
        st['ids'].add(rid)
        try:
            await client.send({'method': 'UNSUBSCRIBE', 'params': [self.name], 'id': rid})
        except Exception:   # the connection is already closed — there is no subscription anyway
            pass


def available(ex_id: str, market: Optional[Any]) -> bool:
    """Binance partial book exists for spot and USDⓈ-M (COIN-M is another host, not connected)."""
    if ex_id != 'binance' or market is None:
        return False
    return market.type == 'spot' or bool(market.raw.get('linear'))
