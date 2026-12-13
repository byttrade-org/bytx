"""Public derivatives series by symbol and timeframe, per the exchange docs (not ccxt): open interest, long/short
(all accounts, top traders by accounts and by positions), taker buy/sell volume, mark / index / premium-index candles,
liquidation history.

One interface for every exchange: :func:`market_series` → ``list[SeriesPoint]`` in ascending time, values in
``SeriesPoint.values`` (keys per kind — :data:`FIELDS`). What an exchange does not publish raises ``NotSupported``;
:func:`support` lists kinds, timeframes and the history depth per exchange (from the docs). Live data — the same call
with ``since`` = the last point (the exchange computes these series per period), liquidations — the WS stream
``ex.stream.liquidations`` (:mod:`bytx.native.liquidations`).

Requests go through the ccxt instance's ``fetch`` (proxy, limiter, exchange error parsing), as in :mod:`.deriv`.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

import ccxt

from bytx.errors import NotSupported
from bytx.native.deriv import _f, _get, _host

KINDS = ('open_interest', 'long_short_accounts', 'long_short_top_accounts', 'long_short_top_positions',
         'taker_volume', 'mark_price', 'index_price', 'premium_index', 'liquidations')
_CANDLE = ('open', 'high', 'low', 'close')
#: kind → keys of ``SeriesPoint.values``
FIELDS: dict[str, tuple[str, ...]] = {
    'open_interest': ('size', 'value'),                       # size — base coin, value — quote (USDT)
    'long_short_accounts': ('long_pct', 'short_pct', 'ratio'),
    'long_short_top_accounts': ('long_pct', 'short_pct', 'ratio'),
    'long_short_top_positions': ('long_pct', 'short_pct', 'ratio'),
    'taker_volume': ('buy', 'sell', 'ratio'),                 # base coin (OKX — coin by unit=0); ratio = buy / sell
    'mark_price': _CANDLE, 'index_price': _CANDLE, 'premium_index': _CANDLE,
    'liquidations': ('price', 'size', 'side'),                # side — of the liquidated position: 'long' / 'short'
}


@dataclass(slots=True)
class SeriesPoint:
    timestamp: int
    values: dict
    raw: Any = field(repr=False, default=None)


_STAT_TF = ('5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d')
_BN_KLINE_TF = ('1m', '3m', '5m', '15m', '30m', '1h', '2h', '4h', '6h', '8h', '12h', '1d')
_BB_STAT = {'5m': '5min', '15m': '15min', '30m': '30min', '1h': '1h', '4h': '4h', '1d': '1d'}
_BB_KLINE = {'1m': '1', '3m': '3', '5m': '5', '15m': '15', '30m': '30', '1h': '60', '2h': '120', '4h': '240',
             '6h': '360', '12h': '720', '1d': 'D'}
_OKX_STAT = {'5m': '5m', '15m': '15m', '30m': '30m', '1h': '1H', '2h': '2H', '4h': '4H', '6h': '6Hutc',
             '12h': '12Hutc', '1d': '1Dutc'}
_OKX_BAR = {'1m': '1m', '3m': '3m', **_OKX_STAT}
_GATE_STAT = ('5m', '15m', '30m', '1h', '4h', '1d')
_GATE_KLINE = ('1m', '5m', '15m', '30m', '1h', '4h', '8h', '1d')
_BG_STAT = ('5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d')
_BG_KLINE = {'1m': '1m', '3m': '3m', '5m': '5m', '15m': '15m', '30m': '30m', '1h': '1H', '4h': '4H', '6h': '6H',
             '12h': '12H', '1d': '1D'}

#: (exchange, kind) → (timeframes, history depth from the docs, docs link)
SUPPORT: dict[tuple[str, str], tuple[tuple[str, ...], str, str]] = {}


def _reg(venue: str, kinds: tuple, tfs: Any, depth: str, doc: str) -> None:
    for kind in kinds:
        SUPPORT[(venue, kind)] = (tuple(tfs), depth, doc)


_BN = 'https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api'
_reg('binance', ('open_interest', 'long_short_accounts', 'long_short_top_accounts', 'long_short_top_positions',
                 'taker_volume'), _STAT_TF, '30 days', _BN)
_reg('binance', ('mark_price', 'index_price', 'premium_index'), _BN_KLINE_TF, 'full (1500 per request)', _BN)
_BB = 'https://bybit-exchange.github.io/docs/v5/market'
_reg('bybit', ('open_interest', 'long_short_accounts'), _BB_STAT, '≥ 800 days (checked 2026-12-07)', _BB)
_reg('bybit', ('mark_price', 'index_price', 'premium_index'), _BB_KLINE, 'full (1000 per request)', _BB)
_OK = 'https://www.okx.com/docs-v5/en/#trading-statistics-rest-api'
_reg('okx', ('open_interest', 'long_short_accounts', 'long_short_top_accounts', 'long_short_top_positions',
             'taker_volume'), _OKX_STAT, '1H: ≥ 40 and < 200 days (checked 2026-12-07; longer periods go deeper)', _OK)
_reg('okx', ('mark_price', 'index_price'), _OKX_BAR, '≥ 800 days (100 per request)', _OK)
_reg('okx', ('liquidations',), ('raw',), 'recent only, < 40 days (100 per request)', _OK)
_GT = 'https://www.gate.com/docs/developers/apiv4/en/#futures-stats'
_reg('gate', ('open_interest', 'long_short_accounts', 'long_short_top_accounts', 'long_short_top_positions',
              'taker_volume'), _GATE_STAT, '≤ 180 days (exchange limit; 100 per request)', _GT)
_reg('gate', ('mark_price', 'index_price', 'premium_index'), _GATE_KLINE, 'premium ≤ 180 days; mark/index — recent points only (2026-12-07: 40 days ok, 200 days rejected)', _GT)
_reg('gate', ('liquidations',), ('raw',), 'one request covers ≤ 1 hour (from/to)', _GT)
_BGD = 'https://www.bitget.com/api-doc/contract/market'
_reg('bitget', ('long_short_accounts', 'long_short_top_positions', 'taker_volume'), _BG_STAT,
     'latest points only (no time parameters)', _BGD)
_reg('bitget', ('mark_price', 'index_price'), _BG_KLINE, '≥ 800 days (200 per request)', _BGD)


def support(venue: Optional[str] = None) -> dict:
    """``{exchange: {kind: {'timeframes', 'depth', 'doc'}}}`` (or one exchange)."""
    out: dict = {}
    for (v, kind), (tfs, depth, doc) in SUPPORT.items():
        out.setdefault(v, {})[kind] = {'timeframes': list(tfs), 'depth': depth, 'doc': doc}
    return out.get(venue, {}) if venue else out


def _pct(long_share: Optional[float], short_share: Optional[float], ratio: Optional[float]) -> dict:
    """Shares 0..1 (or only the ratio) → {'long_pct', 'short_pct', 'ratio'}."""
    if long_share is None and ratio is not None:
        long_share = ratio / (1 + ratio)
        short_share = 1 - long_share
    if ratio is None and long_share is not None and short_share:
        ratio = long_share / short_share
    return {'long_pct': None if long_share is None else long_share * 100,
            'short_pct': None if short_share is None else short_share * 100, 'ratio': ratio}


def _page_end(tf: str, since: Optional[int], until: Optional[int], page: int) -> Optional[int]:
    """Upper bound for ``since`` without ``until``: OKX (docs: before alone returns the latest data), Bybit stats and
    Bitget candles (live 2026-12-12) answer with the latest page, not the page from ``since`` — one page from since."""
    if since is None or until is not None:
        return until
    return since + page * int(ccxt.Exchange.parse_timeframe(tf)) * 1000 - 1


def _candle(ts: Any, row: list, raw: Any = None) -> SeriesPoint:
    return SeriesPoint(int(ts), dict(zip(_CANDLE, (_f(x) for x in row[:4]))), raw if raw is not None else row)


def _taker(buy: Optional[float], sell: Optional[float], ratio: Optional[float] = None) -> dict:
    if ratio is None and buy is not None and sell:
        ratio = buy / sell
    return {'buy': buy, 'sell': sell, 'ratio': ratio}


# ─── per exchange ───────────────────────────────────────────────────────────

async def _binance(ex: Any, kind: str, m: dict, tf: str, since: Optional[int], until: Optional[int],
                   limit: Optional[int]) -> list[SeriesPoint]:
    mid = m['id']
    if kind in ('mark_price', 'index_price', 'premium_index'):
        path, key = {'mark_price': ('markPriceKlines', 'symbol'), 'index_price': ('indexPriceKlines', 'pair'),
                     'premium_index': ('premiumIndexKlines', 'symbol')}[kind]
        raw = await _get(ex, ex.urls['api']['fapiPublic'], path,
                         {key: mid, 'interval': tf, 'startTime': since, 'endTime': until,
                          'limit': min(limit or 500, 1500)}, 'fapiPublic')
        return [_candle(r[0], r[1:5]) for r in raw]
    path = {'open_interest': 'openInterestHist', 'long_short_accounts': 'globalLongShortAccountRatio',
            'long_short_top_accounts': 'topLongShortAccountRatio',
            'long_short_top_positions': 'topLongShortPositionRatio', 'taker_volume': 'takerlongshortRatio'}[kind]
    raw = await _get(ex, ex.urls['api']['fapiData'], path,
                     {'symbol': mid, 'period': tf, 'startTime': since, 'endTime': until,
                      'limit': min(limit or 500, 500)}, 'fapiData')
    out = []
    for r in raw:
        if kind == 'open_interest':
            v = {'size': _f(r.get('sumOpenInterest')), 'value': _f(r.get('sumOpenInterestValue'))}
        elif kind == 'taker_volume':
            v = _taker(_f(r.get('buyVol')), _f(r.get('sellVol')), _f(r.get('buySellRatio')))
        else:   # docs example longShortRatio does not always match the shares — computed from the shares
            v = _pct(_f(r.get('longAccount')), _f(r.get('shortAccount')), None)
        out.append(SeriesPoint(int(r['timestamp']), v, r))
    return out


async def _bybit(ex: Any, kind: str, m: dict, tf: str, since: Optional[int], until: Optional[int],
                 limit: Optional[int]) -> list[SeriesPoint]:
    base, mid = _host(ex, lambda u: u['public']), m['id']
    if kind in ('mark_price', 'index_price', 'premium_index'):
        path = {'mark_price': 'mark-price-kline', 'index_price': 'index-price-kline',
                'premium_index': 'premium-index-price-kline'}[kind]
        raw = await _get(ex, base, f'v5/market/{path}',
                         {'category': 'linear', 'symbol': mid, 'interval': _BB_KLINE[tf], 'start': since, 'end': until,
                          'limit': min(limit or 200, 1000)}, 'public')
        return [_candle(r[0], r[1:5]) for r in raw['result']['list']]
    page = 200 if kind == 'open_interest' else 500
    until = _page_end(tf, since, until, min(limit or page, page))
    if kind == 'open_interest':
        raw = await _get(ex, base, 'v5/market/open-interest',
                         {'category': 'linear', 'symbol': mid, 'intervalTime': _BB_STAT[tf], 'startTime': since,
                          'endTime': until, 'limit': min(limit or 200, 200)}, 'public')
        return [SeriesPoint(int(r['timestamp']), {'size': _f(r.get('openInterest')), 'value': None}, r)
                for r in raw['result']['list']]
    raw = await _get(ex, base, 'v5/market/account-ratio',
                     {'category': 'linear', 'symbol': mid, 'period': _BB_STAT[tf], 'startTime': since,
                      'endTime': until, 'limit': min(limit or 500, 500)}, 'public')
    return [SeriesPoint(int(r['timestamp']), _pct(_f(r.get('buyRatio')), _f(r.get('sellRatio')), None), r)
            for r in raw['result']['list']]


async def _okx(ex: Any, kind: str, m: dict, tf: str, since: Optional[int], until: Optional[int],
               limit: Optional[int]) -> list[SeriesPoint]:
    base, mid = _host(ex, lambda u: u['rest']), m['id']
    if kind == 'liquidations':
        raw = await _get(ex, base, 'api/v5/public/liquidation-orders',
                         {'instType': 'SWAP', 'instFamily': m['info'].get('instFamily') or f"{m['base']}-{m['quote']}",
                          'state': 'filled', 'before': since, 'after': until, 'limit': min(limit or 100, 100)},
                         'public')
        cs = float(m.get('contractSize') or 1)
        out = []
        for item in raw['data']:
            if item.get('instId') not in (None, mid):
                continue
            for d in item.get('details') or []:
                side = d.get('posSide') if d.get('posSide') in ('long', 'short') else (
                    'long' if d.get('side') == 'sell' else 'short')
                size = _f(d.get('sz'))
                out.append(SeriesPoint(int(d['ts']), {'price': _f(d.get('bkPx')),
                                                      'size': None if size is None else size * cs, 'side': side}, d))
        return out
    # after/end — records earlier than ts, before/begin — newer than ts (both strict)
    until = _page_end(tf, since, until, min(limit or 100, 100))
    lo, hi = (None if since is None else since - 1), (None if until is None else until + 1)
    if kind in ('mark_price', 'index_price'):
        path, inst = (('history-mark-price-candles', mid) if kind == 'mark_price'
                      else ('history-index-candles', f"{m['base']}-{m['quote']}"))
        raw = await _get(ex, base, f'api/v5/market/{path}',
                         {'instId': inst, 'bar': _OKX_BAR[tf], 'after': hi, 'before': lo,
                          'limit': min(limit or 100, 100)}, 'public')
        return [_candle(r[0], r[1:5]) for r in raw['data']]
    p = _OKX_STAT[tf]
    path = {'open_interest': 'contracts/open-interest-history',
            'long_short_accounts': 'contracts/long-short-account-ratio-contract',
            'long_short_top_accounts': 'contracts/long-short-account-ratio-contract-top-trader',
            'long_short_top_positions': 'contracts/long-short-position-ratio-contract-top-trader',
            'taker_volume': 'taker-volume-contract'}[kind]
    params = {'instId': mid, 'period': p, 'begin': lo, 'end': hi, 'limit': min(limit or 100, 100)}
    if kind == 'taker_volume':
        params['unit'] = '0'   # 0 — coin
    raw = await _get(ex, base, f'api/v5/rubik/stat/{path}', params, 'public')
    out = []
    for r in raw['data']:
        if kind == 'open_interest':   # [ts, oi (contracts), oiCcy (coin), oiUsd]
            v = {'size': _f(r[2]), 'value': _f(r[3])}
        elif kind == 'taker_volume':  # [ts, sellVol, buyVol]
            v = _taker(_f(r[2]), _f(r[1]))
        else:                         # [ts, ratio] — the shares are derived from the ratio
            v = _pct(None, None, _f(r[1]))
        out.append(SeriesPoint(int(r[0]), v, r))
    return out


async def _gate(ex: Any, kind: str, m: dict, tf: str, since: Optional[int], until: Optional[int],
                limit: Optional[int]) -> list[SeriesPoint]:
    base, mid = ex.urls['api']['public']['futures'], m['id']
    cs = float(m.get('contractSize') or 1)
    sec = (lambda t: None if t is None else t // 1000)
    if kind == 'liquidations':
        if since is not None:   # «range from/to must in 1 hour» (exchange error 2026-12-07)
            until = min(until, since + 3_600_000) if until is not None else since + 3_600_000
        raw = await _get(ex, base, 'futures/usdt/liq_orders',
                         {'contract': mid, 'from': sec(since), 'to': sec(until), 'limit': min(limit or 100, 1000)},
                         'public')
        return [SeriesPoint(int(r['time']) * 1000, {
            'price': _f(r.get('fill_price')) or _f(r.get('order_price')),
            'size': None if _f(r.get('size')) is None else abs(_f(r['size'])) * cs,     # type: ignore[arg-type]
            # size — the liquidated position (+ long, − short); order_size has the opposite sign
            'side': 'long' if (_f(r.get('size')) or 0) > 0 else 'short'}, r) for r in raw]
    if kind in ('mark_price', 'index_price', 'premium_index'):
        if kind == 'premium_index':
            raw = await _get(ex, base, 'futures/usdt/premium_index',
                             {'contract': mid, 'interval': tf, 'from': sec(since), 'to': sec(until),
                              'limit': None if since and until else min(limit or 100, 1000)}, 'public')
        else:
            prefix = 'mark_' if kind == 'mark_price' else 'index_'
            raw = await _get(ex, base, 'futures/usdt/candlesticks',
                             {'contract': prefix + mid, 'interval': tf, 'from': sec(since), 'to': sec(until),
                              'limit': None if since and until else min(limit or 100, 2000)}, 'public')
        return [SeriesPoint(int(r['t']) * 1000, {k: _f(r.get(k[0])) for k in _CANDLE}, r) for r in raw]
    raw = await _get(ex, base, 'futures/usdt/contract_stats',
                     {'contract': mid, 'interval': tf, 'from': sec(since), 'limit': min(limit or 100, 100)}, 'public')
    out = []
    for r in raw:
        if kind == 'open_interest':
            oi = _f(r.get('open_interest'))
            v = {'size': None if oi is None else oi * cs, 'value': _f(r.get('open_interest_usd'))}
        elif kind == 'long_short_accounts':
            lu, su = _f(r.get('long_users')), _f(r.get('short_users'))
            shares = (lu / (lu + su), su / (lu + su)) if lu is not None and su is not None and lu + su else (None, None)
            v = _pct(*shares, _f(r.get('lsr_account')))
        elif kind == 'long_short_top_accounts':
            v = _pct(None, None, _f(r.get('top_lsr_account')))
        elif kind == 'long_short_top_positions':
            v = _pct(None, None, _f(r.get('top_lsr_size')))
        else:   # lsr_taker — long / short taker size ratio only
            v = _taker(None, None, _f(r.get('lsr_taker')))
        out.append(SeriesPoint(int(r['time']) * 1000, v, r))
    return out


async def _bitget(ex: Any, kind: str, m: dict, tf: str, since: Optional[int], until: Optional[int],
                  limit: Optional[int]) -> list[SeriesPoint]:
    base, mid = _host(ex, lambda u: u['mix']), m['id']
    if kind in ('mark_price', 'index_price'):
        until = _page_end(tf, since, until, min(limit or 100, 200))
        path = 'history-mark-candles' if kind == 'mark_price' else 'history-index-candles'
        raw = await _get(ex, base, f'api/v2/mix/market/{path}',
                         {'symbol': mid, 'productType': 'USDT-FUTURES', 'granularity': _BG_KLINE[tf],
                          # live 2026-12-12: endTime = open of the last candle drops it, +1 ms adds the candle before
                          # since — one bar more, the extra is cut by the [since, until] filter
                          'startTime': since,
                          'endTime': None if until is None else until + int(ccxt.Exchange.parse_timeframe(tf)) * 1000,
                          'limit': min(limit or 100, 200)}, 'public')
        return [_candle(r[0], r[1:5]) for r in raw['data']]
    path = {'long_short_accounts': 'account-long-short', 'long_short_top_positions': 'position-long-short',
            'taker_volume': 'taker-buy-sell'}[kind]
    raw = await _get(ex, base, f'api/v2/mix/market/{path}', {'symbol': mid, 'period': tf}, 'public')
    out = []
    for r in raw['data']:
        if kind == 'taker_volume':
            v = _taker(_f(r.get('buyVolume')), _f(r.get('sellVolume')))
        elif kind == 'long_short_accounts':
            v = _pct(_f(r.get('longAccountRatio')), _f(r.get('shortAccountRatio')), _f(r.get('longShortAccountRatio')))
        else:
            v = _pct(_f(r.get('longPositionRatio')), _f(r.get('shortPositionRatio')),
                     _f(r.get('longShortPositionRatio')))
        out.append(SeriesPoint(int(r['ts']), v, r))
    return out


_VENUES: dict[str, Callable[..., Any]] = {'binance': _binance, 'bybit': _bybit, 'okx': _okx, 'gate': _gate,
                                          'bitget': _bitget}


async def market_series(ex: Any, venue: str, kind: str, m: dict, timeframe: str, since: Optional[int] = None,
                        until: Optional[int] = None, limit: Optional[int] = None) -> list[SeriesPoint]:
    """Series ``kind`` of market ``m`` (ccxt market dict) in ascending time, within [since, until] (ms)."""
    if kind not in KINDS:
        raise NotSupported(f'series kind {kind!r}; available: {", ".join(KINDS)}', exchange=venue)
    spec = SUPPORT.get((venue, kind))
    if spec is None:
        raise NotSupported(f'{kind}: the exchange does not publish it '
                           f'(available: {", ".join(support(venue)) or "—"})', exchange=venue)
    if spec[0] != ('raw',) and timeframe not in spec[0]:
        raise NotSupported(f'{kind}: timeframe {timeframe!r}; available: {", ".join(spec[0])}', exchange=venue)
    rows = await _VENUES[venue](ex, kind, m, timeframe, since, until, limit)
    rows = sorted((r for r in rows if (since is None or r.timestamp >= since) and (until is None or r.timestamp <= until)),
                  key=lambda r: r.timestamp)
    if limit:
        rows = rows[:limit] if since is not None else rows[-limit:]
    return rows


__all__ = ['FIELDS', 'KINDS', 'SUPPORT', 'SeriesPoint', 'market_series', 'support']
