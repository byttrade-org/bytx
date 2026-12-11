"""Derivatives statistics per the exchange docs: open interest history and long/short by accounts.

ccxt 4.4.65 diverges from the docs here (checked 2026-12-03): OKX takes OI by coin instead of instrument, Bybit and
OKX do not translate the period, Gate sends ``from`` in ms, Bitget has no OI history, long/short shares are lost. So
the request and parsing are our own; sending is the ccxt instance's ``fetch`` (proxy, limiter, exchange error parsing).

Units: ``OpenInterest.size`` — base coin, ``value`` — quote (USDT); time — ms UTC; the series is in ascending time.
``LongShort.long_pct``/``short_pct`` — percent 0..100.
"""
from __future__ import annotations

from typing import Any, Callable, Optional
from urllib.parse import urlencode

from bytx.errors import NotSupported
from bytx.net.metrics import _ENDPOINT, endpoint_label
from bytx.types import LongShort, OpenInterest

# SDK periods → exchange value (docs: Binance «Open Interest Statistics», Bybit «Get Open Interest»/«Get Long Short
# Ratio», OKX «Contract open interest history» (6H+ is UTC+8, we take the utc variant), Bitget v3 «Open Interest History»,
# Gate «Futures stats»).
_PERIODS: dict[str, dict[str, str]] = {
    'binance': {p: p for p in ('5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d')},
    'bybit': {'5m': '5min', '15m': '15min', '30m': '30min', '1h': '1h', '4h': '4h', '1d': '1d'},
    'okx': {'5m': '5m', '15m': '15m', '30m': '30m', '1h': '1H', '2h': '2H', '4h': '4H', '6h': '6Hutc',
            '12h': '12Hutc', '1d': '1Dutc'},
    'bitget': {p: p for p in ('5m', '15m', '30m', '1h', '2h', '4h', '6h', '12h', '1d')},
    'gate': {p: p for p in ('5m', '15m', '30m', '1h', '4h', '1d')},
}
VENUES = frozenset(_PERIODS)


def _f(v: Any) -> Optional[float]:
    try:
        return None if v is None or v == '' else float(v)
    except (TypeError, ValueError):
        return None


def _period(venue: str, period: str) -> str:
    try:
        return _PERIODS[venue][period]
    except KeyError:
        raise NotSupported(f'period {period!r}; {venue} has: {", ".join(_PERIODS.get(venue, {}))}',
                           exchange=venue) from None


async def _get(ex: Any, base: str, path: str, params: dict, label: str) -> Any:
    query = urlencode({k: v for k, v in params.items() if v is not None})
    token = _ENDPOINT.set(endpoint_label(label, 'GET', path))
    try:
        await ex.throttle(1)
        return await ex.fetch(f'{base}/{path}?{query}', 'GET', None, None)
    finally:
        _ENDPOINT.reset(token)


def _host(ex: Any, key: Callable[[dict], str]) -> str:
    url = key(ex.urls['api'])
    return ex.implode_hostname(url) if '{hostname}' in url else url


def _window(rows: list, since: Optional[int], limit: Optional[int]) -> list:
    rows = sorted((r for r in rows if r.timestamp is not None and (since is None or r.timestamp >= since)),
                  key=lambda r: r.timestamp)
    if not limit:
        return rows
    return rows[:limit] if since is not None else rows[-limit:]   # without since — the last limit points


def _pct(long_share: Optional[float], short_share: Optional[float], ratio: Optional[float]) -> tuple:
    """Shares 0..1 → percent; if the exchange gives only the ratio, the share is derived from it (r / (1 + r))."""
    if long_share is None and ratio is not None:
        long_share = ratio / (1 + ratio)
        short_share = 1 - long_share
    if ratio is None and long_share is not None and short_share:
        ratio = long_share / short_share
    return (None if long_share is None else long_share * 100, None if short_share is None else short_share * 100,
            ratio)


# ─── open interest history ──────────────────────────────────────────────────

async def open_interest_history(ex: Any, venue: str, symbol: str, market_id: str, contract_size: float,
                                timeframe: str, since: Optional[int], limit: Optional[int]) -> list[OpenInterest]:
    p = _period(venue, timeframe)
    if venue == 'binance':
        # weight 0, 1000 requests / 5 min per IP; last 30 days only; limit ≤ 500; ascending series
        raw = await _get(ex, ex.urls['api']['fapiData'], 'openInterestHist',
                         {'symbol': market_id, 'period': p, 'startTime': since, 'limit': min(limit or 500, 500)},
                         'fapiData')
        rows = [OpenInterest(symbol, _f(r.get('sumOpenInterest')), _f(r.get('sumOpenInterestValue')),
                             int(r['timestamp']), r) for r in raw]
    elif venue == 'bybit':
        # linear: openInterest in base coin; limit ≤ 200; newest first
        raw = await _get(ex, _host(ex, lambda u: u['public']), 'v5/market/open-interest',
                         {'category': 'linear', 'symbol': market_id, 'intervalTime': p, 'startTime': since,
                          'limit': min(limit or 200, 200)}, 'public')
        rows = [OpenInterest(symbol, _f(r.get('openInterest')), None, int(r['timestamp']), r)
                for r in raw['result']['list']]
    elif venue == 'okx':
        # by instrument: [ts, oi (contracts), oiCcy (coin), oiUsd]; limit ≤ 100; newest first
        raw = await _get(ex, _host(ex, lambda u: u['rest']), 'api/v5/rubik/stat/contracts/open-interest-history',
                         {'instId': market_id, 'period': p, 'begin': since, 'limit': min(limit or 100, 100)}, 'public')
        rows = [OpenInterest(symbol, _f(r[2]), _f(r[3]), int(r[0]), {'row': r}) for r in raw['data']]
    elif venue == 'bitget':
        # v3: the last 30 points, the exchange does not accept startTime/limit — the window is cut here; newest first
        raw = await _get(ex, _host(ex, lambda u: u['mix']), 'api/v3/market/open-interest-history',
                         {'symbol': market_id, 'category': 'USDT-FUTURES', 'period': p}, 'public')
        rows = [OpenInterest(symbol, _f(r.get('openInterest')), _f(r.get('openInterestValue')), int(r['timestamp']), r)
                for r in raw['data']['list']]
    elif venue == 'gate':
        # open_interest in contracts, from in seconds, time in seconds
        raw = await _get(ex, ex.urls['api']['public']['futures'], 'futures/usdt/contract_stats',
                         {'contract': market_id, 'interval': p, 'from': None if since is None else since // 1000,
                          'limit': limit}, 'public')
        rows = [OpenInterest(symbol, None if _f(r.get('open_interest')) is None else _f(r['open_interest']) * contract_size,
                             _f(r.get('open_interest_usd')), int(r['time']) * 1000, r) for r in raw]
    else:
        raise NotSupported('open interest history', exchange=venue)
    return _window(rows, since, limit)


# ─── long/short by accounts ─────────────────────────────────────────────────

async def long_short_ratio(ex: Any, venue: str, symbol: str, market_id: str, period: str) -> LongShort:
    p = _period(venue, period)
    if venue == 'binance':
        # shares 0..1; the docs example has a mixed-up longShortRatio — computed from the shares
        raw = await _get(ex, ex.urls['api']['fapiData'], 'globalLongShortAccountRatio',
                         {'symbol': market_id, 'period': p, 'limit': 1}, 'fapiData')
        r = raw[-1]
        ls, ss, ts = _f(r.get('longAccount')), _f(r.get('shortAccount')), r.get('timestamp')
        ratio = None
    elif venue == 'bybit':
        raw = await _get(ex, _host(ex, lambda u: u['public']), 'v5/market/account-ratio',
                         {'category': 'linear', 'symbol': market_id, 'period': p, 'limit': 1}, 'public')
        r = raw['result']['list'][0]
        ls, ss, ts, ratio = _f(r.get('buyRatio')), _f(r.get('sellRatio')), r.get('timestamp'), None
    elif venue == 'okx':
        # by instrument, ratio only: the shares are derived from it (raw['derived'])
        raw = await _get(ex, _host(ex, lambda u: u['rest']),
                         'api/v5/rubik/stat/contracts/long-short-account-ratio-contract',
                         {'instId': market_id, 'period': p, 'limit': 1}, 'public')
        row = raw['data'][0]
        r = {'row': row, 'derived': True}
        ls, ss, ts, ratio = None, None, row[0], _f(row[1])
    elif venue == 'bitget':
        raw = await _get(ex, _host(ex, lambda u: u['mix']), 'api/v3/market/futures-account-long-short',
                         {'symbol': market_id, 'category': 'USDT-FUTURES', 'period': p}, 'public')
        r = max(raw['data'], key=lambda x: int(x['ts']))
        ls, ss, ts = _f(r.get('longAccountRatio')), _f(r.get('shortAccountRatio')), r.get('ts')
        ratio = _f(r.get('longShortAccountRatio'))
    elif venue == 'gate':
        # no separate endpoint: lsr_account and the long_users/short_users account counts in contract_stats
        raw = await _get(ex, ex.urls['api']['public']['futures'], 'futures/usdt/contract_stats',
                         {'contract': market_id, 'interval': p, 'limit': 1}, 'public')
        r = raw[-1]
        lu, su = _f(r.get('long_users')), _f(r.get('short_users'))
        ls, ss = (lu / (lu + su), su / (lu + su)) if lu is not None and su is not None and lu + su else (None, None)
        ratio, ts = _f(r.get('lsr_account')), int(r['time']) * 1000
    else:
        raise NotSupported('long/short', exchange=venue)
    long_pct, short_pct, ratio = _pct(ls, ss, ratio)
    return LongShort(symbol, long_pct, short_pct, ratio, period, 'accounts', None if ts is None else int(ts), r)
