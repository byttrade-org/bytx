"""Public liquidations stream: subscription and parsing per the exchange docs on top of ccxt.pro WS clients.

Connection, proxy, ping and reconnect are the ccxt client's; only the subscribe message and parsing are our own. The
handler is set on the client itself (``on_message_callback``) and takes only messages of its channel, the rest goes to
ccxt. Where the exchange allows — one subscription for all symbols (Binance, OKX, Bitget, Gate), symbols are filtered
here; Bybit — per symbol.

ccxt 4.4.65 does not fit here (checked 2026-12-03): Binance — the old ``/ws`` route (silent), amount from ``l``;
Bybit — the removed ``liquidation.*`` topic; OKX — only ``details[0]``; none has the side; Bitget and Gate have no public
stream.

``Liquidation.side`` — the side of the liquidated position:
- Binance ``forceOrder``: ``S`` — the liquidation order side, SELL → long;
- Bybit ``allLiquidation``: ``S`` — the position side, «Buy update — a long was liquidated»;
- OKX ``liquidation-orders``: ``posSide``; with ``net`` — by the order side (sell → long);
- Bitget v3 ``liquidation``: ``side`` — the position, buy → long; ``amount`` in USDT;
- Gate ``futures.public_liquidates``: ``size`` in contracts with the order sign, < 0 (sell) → long.

``sampled`` — the exchange does not send all liquidations: Binance (the largest per 1 s per symbol), OKX (docs: «not the
full number»), Bitget (aggregate: one largest per side per 1 s).
"""
from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Callable, Optional

from bytx.errors import ExchangeError, NotSupported

#: how many unprocessed liquidations of a symbol to keep until read (a stream with policy='queue' reads them at once)
BUFFER = 2000
_ATTR = '_bytx_liq'


def _f(v: Any) -> Optional[float]:
    try:
        return None if v is None or v == '' else float(v)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class Venue:
    url: Callable[[Any], str]
    subscribe: Callable[[Optional[str]], Optional[dict]]   # mid=None — a shared subscription for all symbols
    per_symbol: bool
    match: Callable[[Any], Any]          # None — not ours; a list of raw rows; an exception — subscription rejected
    parse: Callable[[Any, Any], tuple]   # (row, ccxt) → (market_id, side, price, size, value, ts)
    sampled: bool


def _cs(ex: Any, mid: str) -> float:
    for m in (getattr(ex, 'markets_by_id', None) or {}).get(mid) or ():
        if m.get('swap') and m.get('linear'):
            return m.get('contractSize') or 1.0
    return 1.0


def _row(mid: str, side: str, price: Optional[float], size: Optional[float], value: Optional[float] = None,
         ts: Any = None) -> tuple:
    price, size = price or 0.0, size or 0.0
    return mid, side, price, size, value if value is not None else price * size, None if ts is None else int(ts)


# ─── Binance USDⓈ-M ────────────────────────────────────────────────────────

_BN_SUB_ID = 910001   # id of our SUBSCRIBE: the {"result": null, "id": …} reply is parsed here, not in ccxt


def _bn_url(ex: Any) -> str:
    # forceOrder goes only over the /market route (checked 2026-12-03: on the old /ws — no events in 60 s,
    # on /market/ws — 33). A path without a stream name: the SDK router (exchanges/binance) would take it for a listenKey.
    base = ex.urls['api']['ws']['future'].rstrip('/')
    for tail in ('/ws', '/market', '/public'):
        base = base[:-len(tail)] if base.endswith(tail) else base
    return base + '/market/ws'


def _bn_match(msg: Any) -> Any:
    if not isinstance(msg, dict):
        return None
    if msg.get('e') == 'forceOrder':
        return [msg['o']]
    if msg.get('id') == _BN_SUB_ID:
        return ExchangeError(f"binance forceOrder: {msg['error']}", exchange='binance') if msg.get('error') else []
    return None


def _bn_parse(o: dict, ex: Any) -> tuple:
    size = _f(o.get('z')) or _f(o.get('q'))
    return _row(o['s'], 'long' if o.get('S') == 'SELL' else 'short', _f(o.get('ap')) or _f(o.get('p')), size,
                ts=o.get('T'))


# ─── Bybit v5 linear ───────────────────────────────────────────────────────

def _bb_match(msg: Any) -> Any:
    if not isinstance(msg, dict):
        return None
    if str(msg.get('topic', '')).startswith('allLiquidation.'):
        return msg.get('data') or []
    if str(msg.get('req_id', '')).startswith('bytx-liq'):
        return [] if msg.get('success') else ExchangeError(f"bybit allLiquidation: {msg.get('ret_msg')}",
                                                            exchange='bybit')
    return None


def _bb_parse(r: dict, ex: Any) -> tuple:
    return _row(r['s'], 'long' if r.get('S') == 'Buy' else 'short', _f(r.get('p')), _f(r.get('v')), ts=r.get('T'))


# ─── OKX v5 ────────────────────────────────────────────────────────────────

def _ok_match(msg: Any) -> Any:
    if not isinstance(msg, dict) or (msg.get('arg') or {}).get('channel') != 'liquidation-orders':
        return None
    if msg.get('event') == 'error':
        return ExchangeError(f"okx liquidation-orders: {msg.get('msg')}", exchange='okx')
    return [(d['instId'], det) for d in msg.get('data') or () for det in d.get('details') or ()]


def _ok_parse(item: tuple, ex: Any) -> tuple:
    mid, d = item
    ps = d.get('posSide')
    side = ps if ps in ('long', 'short') else ('long' if d.get('side') == 'sell' else 'short')
    sz = _f(d.get('sz'))
    return _row(mid, side, _f(d.get('bkPx')), None if sz is None else sz * _cs(ex, mid), ts=d.get('ts'))


# ─── Bitget v3 (UTA) ───────────────────────────────────────────────────────

def _bg_match(msg: Any) -> Any:
    if not isinstance(msg, dict) or (msg.get('arg') or {}).get('topic') != 'liquidation':
        return None
    if msg.get('event') == 'error':
        return ExchangeError(f"bitget liquidation: {msg.get('msg')}", exchange='bitget')
    return msg.get('data') or []


def _bg_parse(r: dict, ex: Any) -> tuple:
    price, amount = _f(r.get('price')), _f(r.get('amount'))
    size = amount / price if amount is not None and price else None
    return _row(r['symbol'], 'long' if r.get('side') == 'buy' else 'short', price, size, amount, r.get('ts'))


# ─── Gate futures usdt ─────────────────────────────────────────────────────

def _gt_match(msg: Any) -> Any:
    if not isinstance(msg, dict) or msg.get('channel') != 'futures.public_liquidates':
        return None
    if msg.get('error'):
        return ExchangeError(f"gate public_liquidates: {msg['error']}", exchange='gate')
    return msg.get('result') if msg.get('event') == 'update' and isinstance(msg.get('result'), list) else []


def _gt_parse(r: dict, ex: Any) -> tuple:
    sz = _f(r.get('size')) or 0.0
    return _row(r['contract'], 'long' if sz < 0 else 'short', _f(r.get('price')), abs(sz) * _cs(ex, r['contract']),
                ts=r.get('time_ms') or r.get('time'))


VENUES: dict[str, Venue] = {
    'binance': Venue(_bn_url, lambda mid: {'method': 'SUBSCRIBE', 'params': ['!forceOrder@arr'], 'id': _BN_SUB_ID},
                     False, _bn_match, _bn_parse, True),
    'bybit': Venue(lambda ex: ex.implode_hostname(ex.urls['api']['ws']['public']['linear']),
                   lambda mid: {'op': 'subscribe', 'req_id': f'bytx-liq-{mid}', 'args': [f'allLiquidation.{mid}']},
                   True, _bb_match, _bb_parse, False),
    'okx': Venue(lambda ex: ex.implode_hostname(ex.urls['api']['ws']) + '/public',
                 lambda mid: {'op': 'subscribe', 'args': [{'channel': 'liquidation-orders', 'instType': 'SWAP'}]},
                 False, _ok_match, _ok_parse, True),
    'bitget': Venue(lambda ex: ex.urls['api']['ws']['public'].replace('/v2/ws/', '/v3/ws/'),
                    lambda mid: {'op': 'subscribe', 'args': [{'instType': 'usdt-futures', 'topic': 'liquidation'}]},
                    False, _bg_match, _bg_parse, True),
    'gate': Venue(lambda ex: ex.urls['api']['swap']['usdt'],
                  lambda mid: {'time': int(time.time()), 'channel': 'futures.public_liquidates', 'event': 'subscribe',
                               'payload': ['!all']},
                  False, _gt_match, _gt_parse, False),
}


def message_hash(mid: str) -> str:
    return f'bytx-liq:{mid}'


def _state(ex: Any) -> dict:
    st = getattr(ex, _ATTR, None)
    if st is None:
        st = {}
        setattr(ex, _ATTR, st)
    return st


def _hook(ex: Any, client: Any, venue: Venue) -> None:
    """Intercepts messages of our channel on the ccxt client (again for a new client after reconnect)."""
    original = client.on_message_callback
    if getattr(original, _ATTR, False):
        return

    def on_message(c: Any, message: Any) -> Any:
        got = venue.match(message)
        if got is None:
            return original(c, message)
        st = _state(ex)
        if isinstance(got, BaseException):
            for mid in list(st):
                c.reject(got, message_hash(mid))
            return None
        for item in got:
            try:
                row = venue.parse(item, ex)
            except (KeyError, TypeError, ValueError):
                continue   # a foreign/broken row must not bring down the connection stream
            q = st.get(row[0])
            if q is not None:
                q.append(row)
                c.resolve(True, message_hash(row[0]))
        return None

    setattr(on_message, _ATTR, True)
    client.on_message_callback = on_message


class Watcher:
    """Reading liquidations of one market: ``await next()`` → a list of ``(mid, side, price, size, value, ts)`` rows."""

    def __init__(self, ex: Any, venue_name: str, mid: str) -> None:
        venue = VENUES.get(venue_name)
        if venue is None:
            raise NotSupported('liquidations stream: binance, bybit, okx, bitget, gate', exchange=venue_name)
        self.ex, self.venue, self.mid = ex, venue, mid
        self.sampled = venue.sampled

    async def next(self) -> list:
        st = _state(self.ex)
        q = st.setdefault(self.mid, deque(maxlen=BUFFER))
        if not q:
            url = self.venue.url(self.ex)
            _hook(self.ex, self.ex.client(url), self.venue)
            sub_hash = f'bytx-liq-sub:{self.mid}' if self.venue.per_symbol else 'bytx-liq-sub'
            await self.ex.watch(url, message_hash(self.mid), self.venue.subscribe(self.mid), sub_hash)
        rows = list(q)
        q.clear()
        return rows

    def stop(self) -> None:
        """The symbol is no longer needed: its rows do not accumulate. A Bybit per-symbol subscription lives until reconnect."""
        _state(self.ex).pop(self.mid, None)
