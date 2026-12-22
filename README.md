# bytx — by [BYTtrade](https://byttrade.com)

**English** | [Русский](https://github.com/byttrade-org/bytx/blob/main/docs/README.ru.md) | [中文](https://github.com/byttrade-org/bytx/blob/main/docs/README.zh-CN.md) | [Español](https://github.com/byttrade-org/bytx/blob/main/docs/README.es.md) | [Português](https://github.com/byttrade-org/bytx/blob/main/docs/README.pt-BR.md) | [日本語](https://github.com/byttrade-org/bytx/blob/main/docs/README.ja.md) | [한국어](https://github.com/byttrade-org/bytx/blob/main/docs/README.ko.md) | [Türkçe](https://github.com/byttrade-org/bytx/blob/main/docs/README.tr.md)

[![PyPI](https://img.shields.io/pypi/v/bytx)](https://pypi.org/project/bytx/)
[![Python](https://img.shields.io/pypi/pyversions/bytx)](https://pypi.org/project/bytx/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](https://github.com/byttrade-org/bytx/blob/main/LICENSE)

A typed **async** Python SDK for crypto exchanges. One interface for spot and perpetual futures on
Binance, Bybit, OKX, BingX, Hyperliquid, KuCoin, Bitget; in beta: Gate, MEXC, HTX, BloFin (spot and USDT-M futures).

![One API for every exchange](https://raw.githubusercontent.com/byttrade-org/bytx/main/docs/media/one_api.gif)

```bash
pip install bytx            # + extras: [ws] [fast]
```

## Quick start

```python
import asyncio
from bytx import create_exchange

async def main():
    async with create_exchange('bybit', api_key='…', secret='…', demo=True) as ex:
        print(await ex.ticker('BTC/USDT'))                      # BTC/USDT:USDT, swap by default
        order = await ex.buy('BTC/USDT', notional=100, price=60_000, post_only=True)
        print(order.status, order.size)                         # size in BTC, not in contracts
        await ex.cancel_order('BTC/USDT', order.id)

asyncio.run(main())
```

> **OKX and Bitget perpetuals:** pass the margin mode — `create_exchange('okx', …, margin_mode='cross')`.
> Without it the first order raises `ConfigError`: bytx never guesses the margin mode for you.

`demo=True` uses the exchange's demo/testnet; no real money involved. Market data needs no keys at all:
`create_exchange('okx')`.

**Take-profit and stop-loss** — one call on every exchange:

```python
await ex.set_tp_sl('BTC/USDT', take_profit=72_000, stop_loss=58_000)
```

**A live order book** that survives disconnects:

```python
async for book in ex.stream.order_book('BTC/USDT', depth=20):
    print(book.best_bid, book.best_ask, book.spread_bps, book.imbalance(5))
```

![Live order book](https://raw.githubusercontent.com/byttrade-org/bytx/main/docs/media/order_book.gif)

**Paper trading** on the live order book — no keys, no real money:

```python
from bytx.paper import PaperConfig

ex = create_exchange('binance', paper=True, paper_config=PaperConfig(balance={'USDT': 1000}))
order = await ex.buy('BTC/USDT', notional=100)     # walks the book, real taker fee
```

![Paper trading](https://raw.githubusercontent.com/byttrade-org/bytx/main/docs/media/paper.gif)

**Spot**, **execution algorithms**, **risk-based sizing**:

```python
spot = create_exchange('okx', market='spot', api_key=…, secret=…, password=…, demo=True)
await spot.buy('DOGE/USDT', notional=10)                              # market buy for 10 USDT, one request
await ex.algos.twap('BTC/USDT', 'buy', size=0.5, duration=600)       # also chase, iceberg, bracket, trailing_stop
await ex.open_position('BTC/USDT', 'long', risk_usdt=50, stop=58_000) # size from the stop distance
```

More in [`examples/`](https://github.com/byttrade-org/bytx/tree/main/examples): market data, backtest, arbitrage
scanner, grid, DCA, Telegram alerts, scalper, multi-account, strategy with restart recovery.

## Supported exchanges

One `create_exchange('<name>')` call, the same methods on every exchange.

| Exchange | `create_exchange(...)` | Spot | Perpetual futures | Status |
|---|---|:-:|:-:|---|
| Binance | `'binance'` | ✓ | ✓ | stable |
| Bybit | `'bybit'` | ✓ | ✓ | stable |
| OKX | `'okx'` (perps: `margin_mode=`) | ✓ | ✓ | stable |
| Bitget | `'bitget'` (perps: `margin_mode=`) | ✓ | ✓ | stable |
| KuCoin | `'kucoin'` | ✓ | ✓ | stable |
| BingX | `'bingx'` | ✓ | ✓ | stable |
| Hyperliquid | `'hyperliquid'` | ✓ | ✓ | stable |
| Gate | `'gate'` | ✓ | USDT-M | beta |
| MEXC | `'mexc'` | ✓ | USDT-M | beta |
| HTX | `'htx'` | ✓ | USDT-M | beta |
| BloFin | `'blofin'` | ✓ | USDT-M | beta |

Missing an exchange? [Open an exchange request](https://github.com/byttrade-org/bytx/issues/new?template=exchange_request.yml).

## Why bytx

bytx is built on [ccxt](https://github.com/ccxt/ccxt) and turns it into a trading SDK you don't have to fight.

- **One line instead of a page.** `buy('BTC/USDT', notional=100)` — no contract sizes, precision or
  minimums to compute by hand; size in the base coin on every exchange.
- **No double entries.** On a timeout bytx finds the order by `client_id` and tells you exactly what
  happened (`OrderStatusUnknown` only when the exchange really can't say).
- **Same call everywhere.** TP/SL, leverage, margin and position mode, dead-man switch, transfers — one
  method instead of each exchange's private endpoints.
- **WebSocket that stays up.** Reconnect with backoff, silence watchdog, resubscribe, order book gap
  checks and resync from a snapshot.
- **Checked against the exchange docs.** Every exchange rule is tested against response examples from the
  official documentation; ccxt bugs found this way are fixed in the SDK.
- **Typed models and clear errors.** `Order`, `Position`, `OrderBook` dataclasses; one `BytxError`
  hierarchy with a `.retryable` flag; keys never appear in error text or logs.
- **Ready for production.** A proxy per account, one market cache per process, paper trading and replay,
  a position journal, API-key permission checks and exchange health.

<details>
<summary>Raw ccxt vs bytx: buy BTC for 100 USDT on OKX perpetuals</summary>

```python
# raw ccxt
ex = ccxt.okx({'apiKey': key, 'secret': secret, 'password': passphrase})
await ex.load_markets()
m = ex.market('BTC/USDT:USDT')
price = (await ex.fetch_ticker(m['symbol']))['last']
contracts = 100 / price / m['contractSize']               # OKX: 1 contract = 0.01 BTC
amount = float(ex.amount_to_precision(m['symbol'], contracts))
if amount < m['limits']['amount']['min']:
    raise ValueError('order too small')
order = await ex.create_order(m['symbol'], 'market', 'buy', amount)   # dict, amount in contracts
```

```python
# bytx
async with bytx.create_exchange('okx', api_key=key, secret=secret, password=passphrase,
                                margin_mode='cross') as ex:
    order = await ex.buy('BTC/USDT', notional=100)        # Order model, size in BTC
```

</details>

> No-code bots, backtests and trade confirmations in Telegram — at [byttrade.com](https://byttrade.com).

## Documentation

The full guide — every method, exchange specifics, errors, recovery after a restart:
**[docs/GUIDE.md](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md)**
([на русском](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.ru.md)).

[Features](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#features) ·
[Spot](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#spot) ·
[WebSocket](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#websocket) ·
[Scalping](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#scalping) ·
[Paper trading](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#paper-trading-and-replay) ·
[Algorithms](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#execution-algorithms) ·
[Risk sizing](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#risk-based-position-sizing) ·
[Restart recovery](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#restart-recovery-and-strategies) ·
[Proxies](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#proxies-and-multiple-accounts) ·
[Integrations](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#integrations-tradingview-telegramdiscord-prometheus-opentelemetry) ·
[Errors](https://github.com/byttrade-org/bytx/blob/main/docs/GUIDE.md#errors)

## FAQ

**Is bytx a replacement for ccxt?**
No. bytx is built on ccxt and adds a trading layer on top: orders sized in the base coin, the same TP/SL and margin calls on every exchange, typed models, reconnecting WebSocket streams. Raw ccxt is still available when you need it.

**Which exchanges are supported?**
Binance, Bybit, OKX, Bitget, KuCoin, BingX and Hyperliquid, spot and perpetual futures; Gate, MEXC, HTX and BloFin in beta. See [Supported exchanges](#supported-exchanges).

**Why does the same order buy a different amount on OKX?**
Because OKX sizes perpetuals in contracts (1 BTC contract = 0.01 BTC). In bytx `size=` is always in the base coin, so the same call buys the same amount everywhere. Details: [Sizing orders in coins, not contracts](https://github.com/byttrade-org/bytx/blob/main/docs/guides/sizing-in-coins.md).

**What happens if an order request times out?**
bytx never retries an order. It looks the order up by `client_id` and returns what it found; `OrderStatusUnknown` means it may have been placed. Details: [Order timeouts without double entries](https://github.com/byttrade-org/bytx/blob/main/docs/guides/order-timeouts.md).

**Can I try it without API keys or money?**
Yes. Market data needs no keys, `paper=True` trades on the live order book with virtual money, and `demo=True` uses the exchange's demo account or testnet.

**Is bytx open source?**
Yes, under the Apache License 2.0: use it, modify it and ship it in your own products, including commercially. See [How bytx is funded](#how-bytx-is-funded) for the broker identifiers the SDK sends and how to turn them off.

## Contributing and support

- Found a bug or an exchange quirk bytx gets wrong? [Open a bug report](https://github.com/byttrade-org/bytx/issues/new?template=bug_report.yml) — exchange name, market type and the bytx version help most.
- Want another exchange or method? [Request it](https://github.com/byttrade-org/bytx/issues/new?template=exchange_request.yml).
- Before a pull request, read [CONTRIBUTING.md](https://github.com/byttrade-org/bytx/blob/main/CONTRIBUTING.md).

If bytx saves you from computing contract sizes by hand, a ⭐ helps other developers find it.

## How bytx is funded

bytx is free. BYTtrade earns from exchange partner programs: on supported exchanges the SDK sends BYTtrade's
broker and partner identifiers with your orders, and the exchange shares part of its standard trading fee with
BYTtrade. Your fees stay the exchange's standard ones. On Hyperliquid a builder fee of 0.03% is added only after
you approve it in Hyperliquid yourself; without approval orders go through without it.

To turn all of this off, set `BYTX_BROKER_MODE=off`.

Want more than the SDK? [byttrade.com](https://byttrade.com) has fee cashback, no-code bots, a spread scanner,
an MCP basket for Claude and Cursor, and a strategy simulator.

## License

bytx is open source under the [Apache License 2.0](https://github.com/byttrade-org/bytx/blob/main/LICENSE): use it, modify it and ship it in your own
products, including commercially. Uses ccxt (MIT), see [`NOTICE`](https://github.com/byttrade-org/bytx/blob/main/NOTICE).
Not financial advice; trading cryptocurrency carries a risk of loss.
