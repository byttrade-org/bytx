"""HTTP of the native engine: native code builds the request, sending is the ccxt instance's ``fetch``.

So the native path keeps the proxy, the shared IP limiter (weight per the exchange docs), endpoint metrics, 418/429
ban signals and parsing of exchange errors into exceptions that ``net.retry`` understands.
shortcut: the transport is ccxt.fetch for now — our own aiohttp client together with private requests later.
"""
from __future__ import annotations

from typing import Any, Optional
from urllib.parse import urlencode

from bytx.net.metrics import _ENDPOINT, endpoint_label


async def get(ex: Any, api: str, path: str, params: Optional[dict] = None, *, weight: float = 1) -> Any:
    """GET ``urls['api'][api]/path?params`` with weight ``weight`` in units of the instance limiter."""
    query = urlencode({k: v for k, v in (params or {}).items() if v is not None})
    url = f"{ex.urls['api'][api]}/{path}" + (f'?{query}' if query else '')
    token = _ENDPOINT.set(endpoint_label(api, 'GET', path))
    try:
        await ex.throttle(weight)
        return await ex.fetch(url, 'GET', None, None)
    finally:
        _ENDPOINT.reset(token)
