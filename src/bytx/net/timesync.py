"""Clock synchronization with the exchange.

Binance/Bybit/OKX/KuCoin/BingX signatures use ``milliseconds() - options['timeDifference']``;
ccxt fills the offset in ``load_time_difference()`` (a ``fetch_time`` request): local time AFTER the
response minus server time — overstated by the response path (~half the RTT), so a signature timestamp never
runs ahead of the server. The offset of the clocks themselves (the request midpoint: minus half the RTT) is
``clock_offset_ms`` / ``options['bytxClockOffset']``: the WS latency «exchange → us» is measured by it (by the ccxt
offset it is understated by the response path — demo 2026-11-04: −4…4 ms at RTT ~200 ms). Here:
one-off sync, coalescing of concurrent resyncs (a burst of TimestampError → one
request) and an optional background resync every ``interval`` seconds.
A single probe at a large RTT is off by the path asymmetry (demo, RTT 0.9–2.4 s: up to 2 s), so a
sync is several probes: the first gives a rough offset at once (startup does not wait), another
:data:`REFINE_PROBES` run back to back in the background within :data:`REFINE_BUDGET_SEC`, and the probe
with the minimal RTT wins (its possible error is the smallest — no more than RTT/2).
Hyperliquid does not return time (``has['fetchTime'] = False``) — sync is skipped.

Clock offset is a property of the host (and channel), not the account: instances with the same key
(exchange + network + market type + limiter key) share one offset. A neighbor's fresh result
is copied into ``options['timeDifference']`` without a request: on connect() if it is not older than
:data:`SHARED_MAX_AGE_SEC`, in the background if not older than ~interval (one request per key per interval).
"""
from __future__ import annotations

import asyncio
import time
import weakref
from typing import Any, Optional

from loguru import logger

from bytx.errors import ConfigError

MIN_GAP_SEC = 1.0  # no need to resync more than once a second: coalesce error bursts
SHARED_MAX_AGE_SEC = 60.0  # connect(): a neighbor's offset this old is still good
REFINE_PROBES = 4  # refinement probes after the first one (5 in total)
REFINE_BUDGET_SEC = 10.0  # total refinement budget; if exceeded, the best of what was received wins


class _State:
    """Clock offset per key (shared by instances) or per single instance."""

    __slots__ = ('offset_ms', 'clock_ms', 'rtt_ms', 'last_sync', 'last_mono', 'gen', 'lock', 'members')

    def __init__(self) -> None:
        self.offset_ms: Optional[int] = None
        self.clock_ms: Optional[float] = None
        self.last_sync: Optional[float] = None
        self.last_mono: float = float('-inf')
        self.rtt_ms: float = float('inf')  # RTT of the probe that gave the current offset
        self.gen = 0  # sync number: refinement of an old sync does not overwrite a new one
        self.lock = asyncio.Lock()
        self.members: 'weakref.WeakSet[TimeSync]' = weakref.WeakSet()  # who receives the refinement


# loop → key → shared state (the lock is bound to the loop)
_shared: 'weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[Any, _State]]' = \
    weakref.WeakKeyDictionary()


def reset_shared() -> None:
    """Resets shared offsets (for tests)."""
    _shared.clear()


class TimeSync:
    """Clock offset of one ccxt instance."""

    def __init__(self, exchange: Any, interval: Optional[float] = None, *, key: Any = None) -> None:
        if interval is not None and interval <= 0:
            raise ConfigError('time_sync_interval: seconds > 0 or None')
        self._ex = exchange
        self.interval = interval
        self.key = key  # None — offset of this instance only
        self.offset_ms: Optional[int] = None
        #: local − exchange clock by the time request midpoint, ms (offset_ms − RTT/2)
        self.clock_offset_ms: Optional[float] = None
        self.last_sync: Optional[float] = None  # unix time of the last successful sync
        self._own: Optional[_State] = None
        self._task: Optional[asyncio.Task] = None
        self._refine: Optional[asyncio.Task] = None

    def _state(self) -> _State:
        if self.key is None:
            if self._own is None:
                self._own = _State()
                self._own.members.add(self)
            return self._own
        by_key = _shared.get(asyncio.get_running_loop())
        if by_key is None:
            by_key = _shared[asyncio.get_running_loop()] = {}
        st = by_key.get(self.key)
        if st is None:
            st = by_key[self.key] = _State()
        st.members.add(self)
        return st

    def _adopt(self, st: _State) -> Optional[int]:
        """Takes the offset from shared state (including into ccxt ``options['timeDifference']``)."""
        if st.offset_ms is not None:
            self._ex.options['timeDifference'] = st.offset_ms
        if st.clock_ms is not None:
            self._ex.options['bytxClockOffset'] = st.clock_ms
        self.offset_ms = st.offset_ms
        self.clock_offset_ms = st.clock_ms
        self.last_sync = st.last_sync
        return self.offset_ms

    @property
    def supported(self) -> bool:
        return bool(self._ex.has.get('fetchTime')) and self._ex.id != 'hyperliquid'

    async def sync(self, *, force: bool = False, max_age: Optional[float] = None) -> Optional[int]:
        """Synchronizes the clock; returns the offset in ms (local − exchange) or None.

        Without ``force``, a result obtained (by this or a sibling instance of the key) no earlier
        than ``max_age`` seconds before the call (default :data:`MIN_GAP_SEC`) is used without a request.
        """
        if not self.supported:
            return None
        st = self._state()
        started = time.monotonic()
        window = MIN_GAP_SEC if max_age is None else max_age
        async with st.lock:
            # while we waited for the lock, another call already synced — no need to repeat
            if not force and st.last_mono >= started - window:
                return self._adopt(st)
            offset, rtt_ms = await self._probe()
            st.gen += 1
            self._apply(st, offset, rtt_ms)
            result = self._adopt(st)
        if offset is not None and REFINE_PROBES > 0 and not self.refining:
            self._refine = asyncio.get_running_loop().create_task(
                self._refine_run(st, st.gen, offset, rtt_ms), name='bytx-time-refine')
        return result

    async def _probe(self) -> tuple[Optional[float], float]:
        """One time request: (ccxt offset after − server, RTT ms)."""
        sent = time.perf_counter()
        offset = await self._ex.load_time_difference()
        return offset, (time.perf_counter() - sent) * 1000.0

    @staticmethod
    def _apply(st: _State, offset: Optional[float], rtt_ms: float) -> None:
        # integer: ccxt subtracts the offset from milliseconds(), and a fraction yields timestamp '…722.0'
        # (Binance -1100, Bybit 10001, Bitget 40008 on demo 2026-10-26)
        st.offset_ms = int(round(offset)) if offset is not None else None
        # ccxt: after − server; the request midpoint is half the RTT earlier
        st.clock_ms = float(offset) - rtt_ms / 2 if offset is not None else None
        st.rtt_ms = rtt_ms
        st.last_sync = time.time()
        st.last_mono = time.monotonic()

    async def _refine_run(self, st: _State, gen: int, offset: float, rtt_ms: float) -> None:
        """Background: more probes back to back, the offset comes from the probe with the minimal RTT."""
        best = (rtt_ms, offset)
        deadline = time.monotonic() + REFINE_BUDGET_SEC
        try:
            for _ in range(REFINE_PROBES):
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                try:
                    probe_offset, probe_rtt = await asyncio.wait_for(self._probe(), left)
                finally:
                    # ccxt writes timeDifference on every probe — keep the current one until the choice
                    if st.offset_ms is not None:
                        self._ex.options['timeDifference'] = st.offset_ms
                if probe_offset is not None and probe_rtt < best[0]:
                    best = (probe_rtt, probe_offset)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # refinement is optional: what was collected so far stays
            logger.debug('bytx: time refinement {} interrupted: {}', self._ex.id, e)
        if st.gen != gen or best[0] >= st.rtt_ms:
            return  # a new sync happened meanwhile — it takes precedence
        self._apply(st, best[1], best[0])
        for member in list(st.members):
            member._adopt(st)

    @property
    def refining(self) -> bool:
        """Background refinement of the offset is running."""
        return self._refine is not None and not self._refine.done()

    def start(self) -> None:
        """Starts the background resync (if interval is set and the exchange supports it)."""
        if self.interval is None or not self.supported:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = asyncio.get_running_loop().create_task(self._run(), name='bytx-time-sync')

    async def _run(self) -> None:
        assert self.interval is not None
        while True:
            await asyncio.sleep(self.interval)
            try:
                # key siblings with the same interval: one makes the request, the others copy
                await self.sync(max_age=self.interval * 0.9)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # the background task never dies: next attempt after interval
                logger.debug('bytx: background time sync {} failed: {}', self._ex.id, e)

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def stop(self) -> None:
        for task in (self._task, self._refine):
            if task is None or task.done():
                continue
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        self._task = self._refine = None


__all__ = ['REFINE_BUDGET_SEC', 'REFINE_PROBES', 'SHARED_MAX_AGE_SEC', 'TimeSync', 'reset_shared']
