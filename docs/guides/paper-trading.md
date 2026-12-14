# Paper trading on the live order book, and deterministic replay

A simple paper-trading mode fills an order at the last price. That hides the two things that hurt in real trading: walking the book on a large order, and the taker fee. bytx paper trading fills against the live order book with the exchange's documented fees, and needs no API keys.

## Start

```python
from bytx import create_exchange
from bytx.paper import PaperConfig

ex = create_exchange('binance', paper=True, paper_config=PaperConfig(balance={'USDT': 1000}))
o = await ex.buy('BTC/USDT', notional=50)   # walks the book, default-tier taker fee
print(ex.summary())                          # realized and unrealized PnL, fees, funding
```

`paper=True` returns the same `Exchange` interface as a live client: units, rounding, minimums, `client_id`, TP/SL, `close_position`, `kill_switch`, private streams. Strategy code does not change between paper and live.

## How orders fill

- **Market** orders walk the book levels as a taker.
- A **limit** order that crosses the book is a taker up to its price; the rest rests on the book. IOC expires the rest, FOK is all or nothing.
- A **resting limit** fills as a maker at its price when the book or a trade crosses it. Partial fills are supported.
- **Post-only** that would cross and **market** with no liquidity behave as each exchange documents: rejected on some exchanges, created and cancelled on others.
- **Reduce-only** with no position raises `PositionAlreadyClosed`; the fill is capped at the position.
- **TP/SL** trigger on mark (or last) price and fill against the book.

## Fees, positions, funding

Fees are each exchange's default tier from its documentation; set your own with `PaperConfig(fees=(maker, taker))`. Positions support one-way and hedge mode, leverage and margin; funding is applied at the funding rate at `next_funding_time`.

## Record and replay

Record live streams to a file, then run a strategy against the same data with a virtual clock and no network:

```python
from bytx.paper import Recorder, replay_exchange

with Recorder(live_ex, 'btc.jsonl.gz'):     # record ex.stream streams
    ...

ex = replay_exchange('btc.jsonl.gz')
result = await ex.replay.run(strategy)      # strategy(ex) — regular code on ex.stream / ex.buy
result.fingerprint()                        # same inputs → same fills
```

Replay is deterministic as long as the strategy sleeps through `ex.clock.sleep` rather than real time; generated client_ids and randomized TWAP or iceberg slices come from a generator seeded with `PaperConfig(seed=)`.

## Limits

- Liquidation is simplified, and the raw data says so (`raw['paper']['liquidation_model'] == 'simplified'`).
- `cancel_all_after` and `transfer` are not emulated.
- Paper trading does not replace the exchange's demo account or testnet; use `demo=True` before going live.

## Further reading

- [Full guide: paper trading and replay](../GUIDE.md#paper-trading-and-replay)
- [Position size from the stop](risk-based-sizing.md)

Not financial advice. Trading cryptocurrency carries a risk of loss.
