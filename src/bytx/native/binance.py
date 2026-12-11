"""Binance public data: tickers, order book, candles, funding — spot (/api/v3) and USDⓈ-M (/fapi/v1).

Source — the Binance docs:
- Spot: Market Data endpoints (24hr ticker, Order book, Kline);
- USDⓈ-M Futures: Market Data (24hr Ticker, Order Book, Kline, Mark Price = premiumIndex).

Weights come from the same sections. Native code does not handle COIN-M (dapi) — it stays on ccxt.
"""
from __future__ import annotations

import asyncio
from typing import Any, Optional

from bytx.native._http import get
from bytx.types import Candle, FundingRate, OrderBook, Ticker

OPS = frozenset({'ticker', 'tickers', 'order_book', 'candles', 'funding_rate', 'funding_rates'})
#: operations that passed acceptance (auto mode); native mode takes everything from OPS.
#: 2026-12-03: docs reference samples, comparison with ccxt on live data (spot and USDⓈ-M), demo-fapi, spot and futures
#: testnet; CPU for parsing all tickers is 3–4× lower.
ACCEPTED: frozenset = OPS
_SWAP_ONLY = frozenset({'funding_rate', 'funding_rates'})


def _f(x: Any) -> Optional[float]:
    return None if x is None or x == '' else float(x)


def _px(x: Any) -> Optional[float]:
    """Price: '0.00000000' for a pair without orders and trades means no price (None), not 0."""
    v = _f(x)
    return v or None


def _units(spot: bool, weight: float) -> float:
    """Docs weight → units of the shared instance limiter (20 per second = 1200 weight per minute).
    Spot: IP limit 6000 per minute — weight / 5; USDⓈ-M: counted as 1200 per minute (margin to the docs' 2400) — like
    ccxt, so the native and the ccxt path share one scale."""
    return weight / 5 if spot else weight


def _depth_weight(spot: bool, limit: Optional[int]) -> int:
    n = limit or (100 if spot else 500)   # docs defaults: spot 100, futures 500
    if spot:
        return 5 if n <= 100 else 25 if n <= 500 else 50 if n <= 1000 else 250
    return 2 if n <= 50 else 5 if n <= 100 else 10 if n <= 500 else 20


def _kline_weight(spot: bool, limit: Optional[int]) -> int:
    if spot:
        return 2
    n = limit or 500
    return 1 if n < 100 else 2 if n < 500 else 5 if n <= 1000 else 10


class BinancePublic:
    def __init__(self, ccxt_exchange: Any, mode: str) -> None:
        self._ex = ccxt_exchange
        self.mode = mode
        self._ids: tuple[int, bool, dict] = (0, False, {})

    # ─── which market is ours ───────────────────────────────────────────────
    def takes(self, op: str, spot: bool, market: Optional[dict] = None) -> bool:
        """Whether native code handles the operation: mode, market (spot or linear USDⓈ-M), host in the instance urls."""
        if op not in (OPS if self.mode == 'native' else ACCEPTED):
            return False
        if spot and op in _SWAP_ONLY:
            return False
        if market is not None and not (market.get('spot') if spot else market.get('linear')):
            return False
        return self._api(spot) in (self._ex.urls.get('api') or {})

    @staticmethod
    def _api(spot: bool) -> str:
        return 'public' if spot else 'fapiPublic'

    def _id_map(self, spot: bool) -> dict:
        """exchange id → ccxt symbol among markets of this type (rebuilt after markets reload)."""
        markets = self._ex.markets or {}
        key, kind, ids = self._ids
        if key != id(markets) or kind != spot:
            ids = {m['id']: s for s, m in markets.items()
                   if (m.get('spot') if spot else (m.get('linear') and not m.get('spot')))}
            self._ids = (id(markets), spot, ids)
        return ids

    # ─── tickers ────────────────────────────────────────────────────────────
    @staticmethod
    def _ticker(r: dict, symbol: str, book: Optional[dict] = None) -> Ticker:
        """24hr ticker; best prices from it (spot) or from ``book`` (USDⓈ-M bookTicker: futures 24hr has none)."""
        b = book if book is not None else r
        bid, ask = _px(b.get('bidPrice')), _px(b.get('askPrice'))
        return Ticker(
            symbol=symbol, bid=bid, ask=ask, last=_px(r.get('lastPrice')),
            bid_size=_f(b.get('bidQty')), ask_size=_f(b.get('askQty')),
            high=_px(r.get('highPrice')), low=_px(r.get('lowPrice')),
            base_volume=_f(r.get('volume')), quote_volume=_f(r.get('quoteVolume')),
            # no open price (pair without trades) means no change percent
            change_pct=_f(r.get('priceChangePercent')) if _px(r.get('openPrice')) else None,
            timestamp=int(r['closeTime']) if r.get('closeTime') is not None else None,
            raw={'symbol': symbol, 'info': r},
        )

    async def ticker(self, symbol: str, market_id: str, spot: bool) -> Ticker:
        if spot:
            return self._ticker(await get(self._ex, 'public', 'ticker/24hr', {'symbol': market_id}, weight=_units(True, 2)), symbol)
        # USDⓈ-M: 24hr (weight 1) and bookTicker (weight 2) in parallel
        r, book = await asyncio.gather(
            get(self._ex, 'fapiPublic', 'ticker/24hr', {'symbol': market_id}, weight=1),
            get(self._ex, 'fapiPublic', 'ticker/bookTicker', {'symbol': market_id}, weight=2))
        return self._ticker(r, symbol, book)

    async def tickers(self, symbols: Optional[dict], spot: bool) -> dict[str, Ticker]:
        """``symbols`` — {exchange id: symbol} or None (all markets of this type)."""
        if spot and symbols and len(symbols) <= 100:
            # spot accepts a list: weight 2 up to 20 symbols, 40 up to 100 (futures have no list — all only)
            arg = '[' + ','.join(f'"{i}"' for i in symbols) + ']'
            rows = await get(self._ex, 'public', 'ticker/24hr', {'symbols': arg},
                             weight=_units(True, 2 if len(symbols) <= 20 else 40))
        else:
            rows = await get(self._ex, self._api(spot), 'ticker/24hr', weight=_units(spot, 80 if spot else 40))
        ids = symbols if symbols else self._id_map(spot)
        return {ids[r['symbol']]: self._ticker(r, ids[r['symbol']]) for r in rows if r.get('symbol') in ids}

    # ─── order book and candles ─────────────────────────────────────────────
    async def order_book(self, symbol: str, market_id: str, spot: bool, depth: Optional[int],
                         contract_size: float) -> OrderBook:
        r = await get(self._ex, self._api(spot), 'depth', {'symbol': market_id, 'limit': depth},
                      weight=_units(spot, _depth_weight(spot, depth)))
        return OrderBook(
            symbol=symbol,
            bids=[(float(p), float(q) * contract_size) for p, q, *_ in r.get('bids') or []],
            asks=[(float(p), float(q) * contract_size) for p, q, *_ in r.get('asks') or []],
            timestamp=None if spot else r.get('T'), nonce=r.get('lastUpdateId'),
        )

    async def candles(self, market_id: str, spot: bool, timeframe: str, since: Optional[int],
                      limit: Optional[int], until: Optional[int]) -> list[Candle]:
        rows = await get(self._ex, self._api(spot), 'klines',
                         {'symbol': market_id, 'interval': timeframe, 'startTime': since, 'endTime': until,
                          'limit': limit}, weight=_units(spot, _kline_weight(spot, limit)))
        return [Candle(int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5] or 0))
                for k in rows]

    # ─── funding (premiumIndex) ─────────────────────────────────────────────
    @staticmethod
    def _funding(r: dict, symbol: str) -> FundingRate:
        return FundingRate(
            symbol=symbol, rate=_f(r.get('lastFundingRate')),
            next_funding_time=int(r['nextFundingTime']) if r.get('nextFundingTime') else None,
            mark_price=_f(r.get('markPrice')), index_price=_f(r.get('indexPrice')),
            timestamp=int(r['time']) if r.get('time') is not None else None,
            raw={'symbol': symbol, 'info': r},
        )

    async def funding_rate(self, symbol: str, market_id: str) -> FundingRate:
        return self._funding(await get(self._ex, 'fapiPublic', 'premiumIndex', {'symbol': market_id}, weight=1),
                             symbol)

    async def funding_rates(self, symbols: Optional[dict]) -> dict[str, FundingRate]:
        rows = await get(self._ex, 'fapiPublic', 'premiumIndex', weight=10)
        ids = symbols if symbols else self._id_map(False)
        return {ids[r['symbol']]: self._funding(r, ids[r['symbol']]) for r in rows if r.get('symbol') in ids}


# ─── USDⓈ-M, private ────────────────────────────────────────────────────────
# Methods repeat the ccxt signature and response shape (what convert.* and Exchange read), but the request and parsing
# follow the USDⓈ-M docs: Account Information V3, Position Information V3, Current All Open Orders, Query Order,
# Account Trade List. Sending — the ccxt instance's ``exchange.request``: signing, the broker client id prefix
# (on the transport), the limiter and metrics stay as before. Parameters native code does not know send the whole
# call to ccxt.
# shortcut: signing and transport are ccxt for now — our own (HMAC per the docs test vectors) with our own HTTP client.

PRIVATE_OPS = frozenset({'fetch_balance', 'fetch_positions', 'fetch_open_orders', 'fetch_order', 'fetch_my_trades',
                         'create_order', 'edit_order', 'cancel_order'})
#: private operations that passed acceptance (auto mode)
PRIVATE_ACCEPTED: frozenset = PRIVATE_OPS   # accepted 2026-12-03: comparison with ccxt on demo-fapi

_STATUS = {'NEW': 'open', 'PARTIALLY_FILLED': 'open', 'FILLED': 'closed', 'CANCELED': 'canceled',
           'REJECTED': 'rejected', 'EXPIRED': 'expired', 'EXPIRED_IN_MATCH': 'expired'}


def _pos_num(x: Any) -> Optional[float]:
    """A docs number where 0 means «no value» (avgPrice, stopPrice, price of a market order)."""
    v = _f(x)
    return v if v else None


def _int(x: Any) -> Optional[int]:
    return int(x) if x not in (None, '', '0', 0) else None


class BinanceUsdm:
    """USDⓈ-M (fapi) private operations with ccxt signatures; ``Exchange`` takes them via ``_m(name)``."""

    def __init__(self, ccxt_exchange: Any, mode: str) -> None:
        self._ex = ccxt_exchange
        self.mode = mode

    def takes(self, op: str) -> bool:
        if op not in (PRIVATE_OPS if self.mode == 'native' else PRIVATE_ACCEPTED):
            return False
        return 'fapiPrivate' in (self._ex.urls.get('api') or {})

    async def _req(self, path: str, api: str, params: dict, method: str = 'GET') -> Any:
        return await self._ex.request(path, api, method, {k: v for k, v in params.items() if v is not None})

    def _sym(self, market_id: str) -> Optional[str]:
        for m in (self._ex.markets_by_id or {}).get(market_id) or ():
            if m.get('linear') and not m.get('spot'):
                return m['symbol']
        return None

    # ─── balance and positions ──────────────────────────────────────────────
    async def fetch_balance(self, params: Optional[dict] = None) -> dict:
        if params:
            return await self._ex.fetch_balance(params)
        r = await self._req('account', 'fapiPrivateV3', {})
        out: dict = {'info': r, 'timestamp': None, 'datetime': None, 'free': {}, 'used': {}, 'total': {}}
        for a in r.get('assets') or ():
            code = self._ex.safe_currency_code(a.get('asset'))
            acc = {'free': _f(a.get('availableBalance')), 'used': _f(a.get('initialMargin')),
                   'total': _f(a.get('marginBalance'))}
            out[code] = acc
            for k in ('free', 'used', 'total'):
                out[k][code] = acc[k]
        return out

    def _position(self, r: dict, symbol: str) -> dict:
        amt = _f(r.get('positionAmt')) or 0.0
        ps = r.get('positionSide')
        side = 'long' if ps == 'LONG' else 'short' if ps == 'SHORT' else ('short' if amt < 0 else 'long')
        isolated = bool(_f(r.get('isolatedWallet')) or _f(r.get('isolatedMargin')))
        notional = _f(r.get('notional'))
        return {
            'info': r, 'id': None, 'symbol': symbol, 'contracts': abs(amt),
            'contractSize': float((self._ex.markets.get(symbol) or {}).get('contractSize') or 1),
            'side': side, 'hedged': ps not in (None, 'BOTH'),
            'entryPrice': _pos_num(r.get('entryPrice')), 'markPrice': _pos_num(r.get('markPrice')),
            'liquidationPrice': _pos_num(r.get('liquidationPrice')),
            'unrealizedPnl': _f(r.get('unRealizedProfit')), 'realizedPnl': None,
            'notional': abs(notional) if notional is not None else None,
            'initialMargin': _f(r.get('initialMargin')), 'leverage': None,
            'marginMode': 'isolated' if isolated else 'cross', 'timestamp': _int(r.get('updateTime')),
        }

    async def fetch_positions(self, symbols: Optional[list] = None, params: Optional[dict] = None) -> list:
        if params:
            return await self._ex.fetch_positions(symbols, params)
        rows = await self._req('positionRisk', 'fapiPrivateV3', {})
        out = []
        for r in rows or ():
            s = self._sym(r.get('symbol'))
            if s is not None and (not symbols or s in symbols):
                out.append(self._position(r, s))
        return out

    # ─── orders and trades ──────────────────────────────────────────────────
    def _order(self, r: dict) -> dict:
        s = self._sym(r.get('symbol')) or r.get('symbol')
        amount, filled = _f(r.get('origQty')), _f(r.get('executedQty'))
        tif = r.get('timeInForce')
        typ = str(r.get('origType') or r.get('type') or '').lower() or None
        trigger = _pos_num(r.get('stopPrice'))
        return {
            'info': r, 'id': str(r['orderId']) if r.get('orderId') is not None else None,
            'clientOrderId': r.get('clientOrderId'), 'symbol': s,
            'timestamp': _int(r.get('time')) or _int(r.get('updateTime')), 'datetime': None,
            'lastTradeTimestamp': None, 'lastUpdateTimestamp': _int(r.get('updateTime')),
            'type': typ, 'timeInForce': 'PO' if tif == 'GTX' else tif, 'postOnly': tif == 'GTX',
            'reduceOnly': r.get('reduceOnly'), 'side': str(r.get('side') or '').lower() or None,
            'price': _pos_num(r.get('price')), 'triggerPrice': trigger, 'stopPrice': trigger,
            'takeProfitPrice': None, 'stopLossPrice': None,
            'amount': amount, 'filled': filled,
            'remaining': None if amount is None or filled is None else max(amount - filled, 0.0),
            'cost': _f(r.get('cumQuote')), 'average': _pos_num(r.get('avgPrice')),
            'status': _STATUS.get(r.get('status'), r.get('status')), 'fee': None, 'fees': [], 'trades': [],
        }

    async def fetch_open_orders(self, symbol: Optional[str] = None, since: Optional[int] = None,
                                limit: Optional[int] = None, params: Optional[dict] = None) -> list:
        if params or since is not None or limit is not None:
            return await self._ex.fetch_open_orders(symbol, since, limit, params or {})
        mid = self._ex.market(symbol)['id'] if symbol else None
        return [self._order(r) for r in await self._req('openOrders', 'fapiPrivate', {'symbol': mid}) or ()]

    async def fetch_order(self, id: Optional[str], symbol: Optional[str] = None,
                          params: Optional[dict] = None) -> dict:
        p = dict(params or {})
        cid = p.pop('clientOrderId', None) or p.pop('origClientOrderId', None)
        if p or symbol is None or (id is None and cid is None):
            return await self._ex.fetch_order(id, symbol, params or {})
        req = {'symbol': self._ex.market(symbol)['id']}
        req.update({'orderId': id} if id is not None else {'origClientOrderId': cid})
        return self._order(await self._req('order', 'fapiPrivate', req))

    async def fetch_my_trades(self, symbol: Optional[str] = None, since: Optional[int] = None,
                              limit: Optional[int] = None, params: Optional[dict] = None) -> list:
        p = dict(params or {})
        req = {'orderId': p.pop('orderId', None), 'endTime': p.pop('until', None)}
        if p or symbol is None:
            return await self._ex.fetch_my_trades(symbol, since, limit, params or {})
        req.update(symbol=self._ex.market(symbol)['id'], startTime=since, limit=limit)
        out = []
        for t in await self._req('userTrades', 'fapiPrivate', req) or ():
            out.append({
                'info': t, 'id': str(t['id']) if t.get('id') is not None else None,
                'order': str(t['orderId']) if t.get('orderId') is not None else None,
                'timestamp': _int(t.get('time')), 'datetime': None, 'symbol': self._sym(t.get('symbol')) or symbol,
                'type': None, 'side': str(t.get('side') or '').lower() or None,
                'takerOrMaker': 'maker' if t.get('maker') else 'taker',
                'price': _f(t.get('price')), 'amount': _f(t.get('qty')), 'cost': _f(t.get('quoteQty')),
                'fee': {'cost': _f(t.get('commission')), 'currency': self._ex.safe_currency_code(t.get('commissionAsset'))},
            })
        return out

    # ─── placement, modification, cancellation (docs: New Order, Modify Order, Cancel Order) ──
    #: ccxt parameters native create_order translates into the request; any other sends the whole call to ccxt
    _CREATE_KNOWN = frozenset({'positionSide', 'hedged', 'postOnly', 'timeInForce', 'newClientOrderId',
                               'clientOrderId', 'reduceOnly'})

    async def create_order(self, symbol: str, type: str, side: str, amount: float, price: Optional[float] = None,
                           params: Optional[dict] = None) -> dict:
        p = dict(params or {})
        if type not in ('limit', 'market') or set(p) - self._CREATE_KNOWN or (type == 'limit' and price is None):
            return await self._ex.create_order(symbol, type, side, amount, price, params or {})
        m = self._ex.market(symbol)
        req: dict = {'symbol': m['id'], 'side': side.upper(), 'type': type.upper(),
                     'quantity': self._ex.amount_to_precision(symbol, amount), 'newOrderRespType': 'RESULT',
                     'newClientOrderId': p.get('newClientOrderId') or p.get('clientOrderId'),
                     'positionSide': p.get('positionSide')}
        if type == 'limit':
            req['price'] = self._ex.price_to_precision(symbol, price)
            req['timeInForce'] = 'GTX' if p.get('postOnly') else (p.get('timeInForce') or 'GTC')
        elif p.get('postOnly') or p.get('timeInForce'):
            return await self._ex.create_order(symbol, type, side, amount, price, params or {})
        if p.get('reduceOnly'):
            req['reduceOnly'] = 'true'
        return self._order(await self._req('order', 'fapiPrivate', req, 'POST'))

    async def edit_order(self, id: str, symbol: str, type: str, side: str, amount: Optional[float] = None,
                         price: Optional[float] = None, params: Optional[dict] = None) -> dict:
        if params or type != 'limit' or amount is None or price is None:
            return await self._ex.edit_order(id, symbol, type, side, amount, price, params or {})
        req = {'symbol': self._ex.market(symbol)['id'], 'side': side.upper(), 'orderId': id,
               'quantity': self._ex.amount_to_precision(symbol, amount),
               'price': self._ex.price_to_precision(symbol, price)}
        return self._order(await self._req('order', 'fapiPrivate', req, 'PUT'))

    async def cancel_order(self, id: Optional[str], symbol: Optional[str] = None,
                           params: Optional[dict] = None) -> dict:
        p = dict(params or {})
        cid = p.pop('origClientOrderId', None) or p.pop('clientOrderId', None)
        if p or symbol is None or (id is None and cid is None):
            return await self._ex.cancel_order(id, symbol, params or {})
        req = {'symbol': self._ex.market(symbol)['id']}
        req.update({'orderId': id} if id is not None else {'origClientOrderId': cid})
        return self._order(await self._req('order', 'fapiPrivate', req, 'DELETE'))
