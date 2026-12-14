# Sizing orders in coins, not contracts

The same "buy 0.01 BTC" means different things on different exchanges. On OKX perpetuals one BTC contract is 0.01 BTC, so an order for `1` buys 0.01 BTC, not 1 BTC. On other exchanges the amount is already in coins. Port a bot from one exchange to another without accounting for this, and the first order is a hundred times too small or too large.

This guide shows where the difference comes from and how bytx removes it.

## Where the difference comes from

Exchanges describe a perpetual contract with a few numbers that ccxt passes through as is:

- `contractSize` — how much of the base coin one contract represents;
- amount precision — the step the order size must be a multiple of;
- `limits.amount.min` and minimum notional — the smallest order the exchange accepts.

With raw ccxt the amount you pass to `create_order` is in contracts, and you convert it yourself:

```python
# raw ccxt: buy BTC for 100 USDT on OKX perpetuals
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

Every line here is a place to make a mistake, and the details change from exchange to exchange.

## The same order in bytx

```python
import bytx

async with bytx.create_exchange('okx', api_key=key, secret=secret, password=passphrase,
                                margin_mode='cross') as ex:
    order = await ex.buy('BTC/USDT', notional=100)        # Order model, size in BTC
    print(order.size)                                     # in BTC on every exchange
```

`BTC/USDT` means the USDT perpetual by default; pass `market='spot'` to `create_exchange` for spot.

## Three ways to say how much

| Argument | Unit | Example |
|---|---|---|
| `size=` | base coin | `ex.buy('BTC/USDT', size=0.01)` — 0.01 BTC |
| `notional=` | quote currency (USDT) | `ex.buy('BTC/USDT', notional=100)` — 100 USDT worth |
| `contracts=` | exchange contracts | `ex.buy('BTC/USDT', contracts=1)` — when you really mean contracts |

The conversion to contracts and the rounding happen inside the SDK, and the size is rounded **down** to the exchange step, so an order never ends up larger than you asked.

## Too-small orders are caught before sending

The step size and minimum notional are checked before the request goes out. Instead of a rejection from the exchange with an exchange-specific code you get a typed error:

```python
from bytx import errors

try:
    await ex.buy('BTC/USDT', size=0.0000001)
except errors.OrderTooSmall:
    ...  # below the exchange minimum
except errors.InvalidOrder:
    ...  # does not fit the market rules
```

## Margin mode is never guessed

For OKX and Bitget perpetuals the margin mode is part of the order. bytx does not pick one for you: create the client with `margin_mode='cross'` or `margin_mode='isolated'`. Without it the first order raises `ConfigError` rather than trading in a mode you did not choose.

## Trying it without money

```python
from bytx import create_exchange
from bytx.paper import PaperConfig

ex = create_exchange('binance', paper=True, paper_config=PaperConfig(balance={'USDT': 1000}))
order = await ex.buy('BTC/USDT', notional=100)   # walks the live book, real taker fee
```

Paper trading needs no API keys. `demo=True` instead uses the exchange's own demo account or testnet.

## Further reading

- [Full guide](../GUIDE.md) — every method and the exchange specifics
- [Order timeouts without double entries](order-timeouts.md)

Not financial advice. Trading cryptocurrency carries a risk of loss.
