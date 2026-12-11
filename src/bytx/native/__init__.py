"""Native exchange connectors: requests and response parsing per the exchange docs, without the unified ccxt methods.

Engine mode — ``create_exchange(engine=...)``, otherwise ``BYTX_ENGINE_<EXCHANGE>``, otherwise ``BYTX_ENGINE``, otherwise
``auto``:

- ``ccxt`` — everything as before, native code is not used;
- ``auto`` — native code only for operations from the accepted list, the rest via ccxt;
- ``native`` — native code for everything it supports; the rest via ccxt.
"""
from __future__ import annotations

import os
from typing import Any, Optional

from bytx.errors import ConfigError

MODES = ('auto', 'native', 'ccxt')


def engine_mode(name: str, engine: Optional[str] = None) -> str:
    raw = engine or os.environ.get(f'BYTX_ENGINE_{name.upper()}') or os.environ.get('BYTX_ENGINE') or 'auto'
    mode = raw.strip().lower()
    if mode not in MODES:
        raise ConfigError(f'engine: {raw!r}; allowed: {", ".join(MODES)}', exchange=name)
    return mode


def load(name: str, ccxt_exchange: Any, mode: str) -> Optional[Any]:
    """Native engine of the exchange for the mode or None (ccxt mode / no native code for the exchange)."""
    if mode == 'ccxt':
        return None
    if name == 'binance':
        from bytx.native.binance import BinancePublic
        return BinancePublic(ccxt_exchange, mode)
    return None


def load_private(name: str, ccxt_exchange: Any, mode: str, market_type: str) -> Optional[Any]:
    """Native private operations with ccxt signatures or None. Binance USDⓈ-M only for now."""
    if mode == 'ccxt' or name != 'binance' or market_type != 'swap':
        return None
    from bytx.native.binance import BinanceUsdm
    return BinanceUsdm(ccxt_exchange, mode)
