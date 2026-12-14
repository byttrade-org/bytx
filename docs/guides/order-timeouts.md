# Order timeouts without double entries

The most expensive bug in a trading bot looks harmless. The bot sends an order, the exchange executes it, and the response is lost on the way back. Python sees an ordinary timeout. A simple `except` block concludes that nothing happened and sends the order again. Now there are two positions instead of one — and if the signal keeps firing, three or four.

This guide shows how bytx handles this case and what your code should do.

## What bytx does on a timeout

1. **Every order has a `client_id`.** Pass your own or let the SDK generate one. The SDK never replaces your id; an id that does not fit the exchange format raises `InvalidOrder` before sending.
2. **Orders are never retried automatically.** A retry of a placement request is exactly how double entries happen, so the SDK does not do it.
3. **On a timeout or an ambiguous response the SDK reconciles.** It looks the order up on the exchange by `client_id` and returns what it found.
4. **Only if reconciliation cannot answer** do you get `errors.OrderStatusUnknown`.

## What `OrderStatusUnknown` means

The request was sent, and there was no response or it was ambiguous, and the lookup by `client_id` did not find the order or could not check. **The order may have been placed.** The error carries `client_order_id`, `exchange_order_id` (if known), `symbol`, `side` and `amount`, and `retryable` is `False`.

How to handle it:

1. **Do not place the order again** — neither with the same nor with a new `client_id`.
2. Check the position: `await ex.position(e.symbol)`.
3. Look the order up: `await ex.find_order(e.symbol, e.client_order_id, timeout=8)`. An order — account for it. `None` — not found within the window, which is not proof: the matching engine may still accept it. `RequestTimeout` — the check itself failed; try again later.
4. Decide on a new order only after that, and with the same `client_id`, so the exchange rejects a duplicate.

```python
from bytx import errors

try:
    order = await ex.buy('BTC/USDT', size=0.01, client_id=cid)
except errors.OrderStatusUnknown as e:
    order = await ex.find_order(e.symbol, e.client_order_id)   # None — not found within the window
```

## When "not found" really means "not there"

Some exchanges can look up an order by `client_id` in any status, some cannot. `ex.client_id_lookup_exact` tells you which case you are in:

- `True` (Binance, Bybit, OKX, KuCoin, Bitget, Hyperliquid, MEXC, BloFin swap) — "not found" from `order` / `find_order` means there is no such order;
- `False` (Gate, BingX, HTX, spot) — "not found" is not a proof.

## Persist the intent before sending

To survive a crash between "decided to buy" and "got a response", save the order before it goes out:

```python
async def save_intent(request):
    await db.save(request)              # your storage

ex = bytx.create_exchange('bybit', api_key=key, secret=secret, pre_submit=save_intent)
```

The hook runs before each placement request with the final `client_id`. If it raises, the request is cancelled. After a restart, look up the saved ids with `find_order` before placing anything new; [`examples/10_strategy_restart.py`](../../examples/10_strategy_restart.py) shows a strategy that recovers after a restart using a position journal and an intent store.

## Retries that are safe

Every SDK error subclasses `errors.BytxError` and has a `.retryable` flag: network errors, rate limits and an unavailable exchange are retryable; business rejections (funds, parameters, symbol, key) are not. `OrderStatusUnknown` is deliberately not retryable.

```python
try:
    await ex.cancel_order('BTC/USDT', order_id)
except errors.BytxError as e:
    if e.retryable:
        ...   # safe to try again
```

To bound the whole call, including reconciliation, use `with ex.deadline(15): ...`. `errors.RateLimited.retry_after` holds the pause from the exchange's `Retry-After` header.

## Further reading

- [Full guide: client_id and errors](../GUIDE.md#client_id)
- [Sizing orders in coins, not contracts](sizing-in-coins.md)

Not financial advice. Trading cryptocurrency carries a risk of loss.
