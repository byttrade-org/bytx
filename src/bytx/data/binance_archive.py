"""Binance USDⓈ-M ``metrics`` archive (data.binance.vision): 5-minute open interest, long/short and taker ratio history
deeper than the REST 30 days (altcoins from 2021-12-01, BTCUSDT from 2020-09).

License: since 2025-08 the data.binance.vision archives are for non-commercial use. This module only downloads them
to the user's own machine (the local cache :func:`default_dir`) — do not serve or proxy them from servers.

Archive columns → :mod:`bytx.native.series` kinds (values — the same keys as ``series.FIELDS``):
``sum_open_interest`` / ``sum_open_interest_value`` → open_interest; ``count_long_short_ratio`` → long_short_accounts;
``count_toptrader_long_short_ratio`` → long_short_top_accounts; ``sum_toptrader_long_short_ratio`` →
long_short_top_positions; ``sum_taker_long_short_vol_ratio`` → taker_volume (ratio only).

Timestamp trap: until 2024-05-09 the open interest of a row stamped k was measured at k; from 2024-05-10 — at k + 5 min.
Open interest points from that date are returned with timestamp k + 5 min (when the value became known), so a
backtest does not look 5 minutes ahead. The taker ratio of row k is the window [k, k + 5 min).
"""
from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import os
import urllib.error
import urllib.request
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from loguru import logger

from bytx.errors import ConfigError
from bytx.native.series import SeriesPoint, _pct, _taker

BASE = 'https://data.binance.vision/data/futures/um/daily/metrics'
OI_SHIFT_FROM = date(2024, 5, 10)
OI_SHIFT_MS = 5 * 60_000
KINDS = ('open_interest', 'long_short_accounts', 'long_short_top_accounts', 'long_short_top_positions', 'taker_volume')


def default_dir() -> Path:
    """``$BYTX_CACHE_DIR/binance-metrics``, else ``$XDG_CACHE_HOME/bytx/binance-metrics`` or ``~/.cache/…``."""
    env = os.environ.get('BYTX_CACHE_DIR')
    base = Path(env).expanduser() if env else Path(os.environ.get('XDG_CACHE_HOME') or Path.home() / '.cache') / 'bytx'
    return base / 'binance-metrics'


def _url(symbol: str, day: date) -> str:
    return f'{BASE}/{symbol}/{symbol}-metrics-{day.isoformat()}.zip'


def _get(url: str) -> Optional[bytes]:
    try:
        with urllib.request.urlopen(url, timeout=60) as r:   # noqa: S310 — fixed https host
            return r.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def _fetch_day(symbol: str, day: date, root: Path) -> Optional[bytes]:
    """The day's zip from the local cache or the archive (checked against its .CHECKSUM); no file — None."""
    path = root / symbol / f'{symbol}-metrics-{day.isoformat()}.zip'
    if path.exists():
        return path.read_bytes()
    data = _get(_url(symbol, day))
    if data is None:
        return None
    checksum = _get(_url(symbol, day) + '.CHECKSUM')
    if checksum is not None and checksum.split()[0].decode() != hashlib.sha256(data).hexdigest():
        raise ConfigError(f'binance archive {path.name}: checksum mismatch', exchange='binance')
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    tmp.write_bytes(data)
    os.replace(tmp, path)
    return data


def _ms(text: str) -> int:
    return int(datetime.strptime(text, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc).timestamp() * 1000)


def _num(v: Optional[str]) -> Optional[float]:
    try:
        return None if v in (None, '') else float(v)
    except ValueError:
        return None


def parse(data: bytes, kind: str, day: date) -> list[SeriesPoint]:
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        text = z.read(z.namelist()[0]).decode('utf-8')
    shift = OI_SHIFT_MS if kind == 'open_interest' and day >= OI_SHIFT_FROM else 0
    out = []
    for r in csv.DictReader(io.StringIO(text)):
        ts = _ms(r['create_time']) + shift
        if kind == 'open_interest':
            v = {'size': _num(r.get('sum_open_interest')), 'value': _num(r.get('sum_open_interest_value'))}
        elif kind == 'taker_volume':
            v = _taker(None, None, _num(r.get('sum_taker_long_short_vol_ratio')))
        else:
            col = {'long_short_accounts': 'count_long_short_ratio',
                   'long_short_top_accounts': 'count_toptrader_long_short_ratio',
                   'long_short_top_positions': 'sum_toptrader_long_short_ratio'}[kind]
            v = _pct(None, None, _num(r.get(col)))
        out.append(SeriesPoint(ts, v, r))
    return out


async def metrics(kind: str, symbol: str, since: int, until: int, *, cache_dir: Optional[Path] = None
                  ) -> list[SeriesPoint]:
    """Series ``kind`` of ``symbol`` (Binance id, e.g. BTCUSDT) in [since, until] ms, 5-minute step, from the archive
    (downloaded day by day into ``cache_dir`` on this machine; days missing in the archive are skipped and logged)."""
    if kind not in KINDS:
        raise ConfigError(f'binance archive: kind {kind!r}; available: {", ".join(KINDS)}', exchange='binance')
    root = Path(cache_dir) if cache_dir else default_dir()
    first = datetime.fromtimestamp(since / 1000, timezone.utc).date() - timedelta(days=1)   # OI shift crosses midnight
    last = datetime.fromtimestamp(until / 1000, timezone.utc).date()
    out: list[SeriesPoint] = []
    missing = []
    day = first
    while day <= last:
        data = await asyncio.to_thread(_fetch_day, symbol, day, root)
        if data is None:
            missing.append(day.isoformat())
        else:
            out.extend(p for p in parse(data, kind, day) if since <= p.timestamp <= until)
        day += timedelta(days=1)
    if missing:
        logger.info('bytx: binance archive {} has no {} day(s): {}', symbol, len(missing), ', '.join(missing[:5]))
    return sorted(out, key=lambda p: p.timestamp)


__all__ = ['KINDS', 'OI_SHIFT_FROM', 'default_dir', 'metrics', 'parse']
