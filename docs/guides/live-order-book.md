# A live order book that survives disconnects

A WebSocket order book fails in two ways. The loud one: the connection drops and the library raises. The quiet one is worse: the connection stays open, updates stop arriving or a delta is lost, and the bot keeps trading on a book that is seconds or minutes old.

This guide shows what bytx does about both and how to use its streams.

## The whole loop

```python
import bytx

async with bytx.create_exchange('binance') as ex:          # market data needs no keys
    async for book in ex.stream.order_book('BTC/USDT', depth=20):
        print(book.best_bid, book.best_ask, book.spread_bps, book.microprice, book.imbalance(5))
```

There is no reconnect loop in this code, and that is the point: it lives inside the SDK.

## What happens under the hood

- **Disconnect** — the stream reconnects with backoff and jitter and resubscribes.
- **Silence** — if the order book or ticker is quiet longer than the threshold, that topic is resubscribed; if the whole connection goes quiet, it is reconnected. Trades and candles have no silence threshold by default, because a quiet market is normal for them.
- **Gaps and crossed books** — the book is checked for missing updates and for bid ≥ ask; a broken book is rebuilt from a REST snapshot.
- **One stream per topic** — all subscribers in the process share it, so ten strategies reading the same book open one subscription, not ten.

## Watching the state

To log or alert on reconnects, subscribe to state events:

```python
ex.stream.on_state(lambda ev: print(ev.state, ev.stream, ev.attempt))
```

## Callbacks instead of `async for`

```python
handle = ex.stream.subscribe('trades', 'BTC/USDT', on_trade)
```

Available streams: `order_book`, `ticker`, `best_bid_ask`, `trades`, `candles`, and with keys the private `orders`, `fills`, `positions` and `balance`.

## Many bots in one process

`bytx.hubs` shares connections between bots: one private connection per account and one public ticker subscription per symbol, with reference counting.

```python
from bytx import hubs

mkt = await hubs.market('binance', demo=False)     # one per exchange
await mkt.watch('ETH/USDT:USDT')                   # +1 consumer of the symbol
mkt.price('ETH/USDT:USDT')                         # None — no fresh ticker
await mkt.unwatch('ETH/USDT:USDT')                 # the last one unsubscribes on the exchange
await hubs.release(mkt)                            # the last release closes the connection
```

A hub never places or cancels orders; it only reads.

## What the book gives you

| Field | Meaning |
|---|---|
| `best_bid`, `best_ask` | top of the book |
| `spread_bps` | spread in basis points |
| `microprice` | size-weighted mid price |
| `imbalance(n)` | bid/ask volume imbalance over the top `n` levels |

## Further reading

- [Full guide: WebSocket](../GUIDE.md#websocket)
- [Order timeouts without double entries](order-timeouts.md)

Not financial advice. Trading cryptocurrency carries a risk of loss.
