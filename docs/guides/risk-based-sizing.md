# Position size from the stop, not from a guess

"How much should I put into this trade?" has a precise answer once the stop is known: the size at which hitting the stop loses exactly the amount you are willing to lose. bytx computes that size, places the entry and the stop, and rolls back if the stop cannot be placed.

## The formula

Loss per unit of the base coin:

```math
\text{loss} = |\text{entry} - \text{stop exit}| + \text{fee\_rate} \times (\text{entry} + \text{exit})
```

Size in contracts:

```math
\text{contracts} = \frac{\text{risk\_usdt}}{\text{loss} \times \text{contractSize}}
```

The result is rounded **down** to the exchange step, so the actual risk, fees included, never exceeds `risk_usdt`. For a market entry the best opposite price is used, and `slippage_bps` worsens both the entry and the stop exit. `fee_rate` defaults to the exchange's default-tier taker fee.

Leverage does not change the risk. It changes the margin, which is checked against free collateral, and the liquidation estimate: in isolated mode a stop beyond liquidation is rejected.

## Plan first, without orders

```python
plan = await ex.risk_size('BTC/USDT:USDT', 'long', risk_usdt=50, stop=66_000)
print(plan.contracts, plan.risk)       # size and planned risk with fees
```

If even the exchange minimum would risk more than `risk_usdt`, you get `errors.MinSizeExceedsRisk` with `min_contracts` and `min_risk` in `details`, and nothing is sent.

## Open the position

```python
res = await ex.open_position('BTC/USDT:USDT', 'long', risk_usdt=50, stop=66_000,
                             take_profit=72_000, leverage=5, slippage_bps=5)
res.plan.contracts, res.plan.risk, res.risk     # planned size and risk, actual risk after the fill
res.stop_mode                                   # 'attached' or 'separate'
```

## How the stop is placed

- **Attached** — where the exchange docs allow a stop-loss on the entry order itself (Bybit, OKX, BingX, KuCoin), SL and TP go in the same request as the market entry.
- **Separate** — on Binance, Hyperliquid, for a limit entry or with `stop_mode='separate'`, a reduce-only stop is placed right after the fill.
- **Rollback** — if the stop fails, the placed take-profit is cancelled, the position is closed with a reduce-only market order and `errors.ProtectionNotPlaced` is raised. With `on_stop_fail='keep'` the position stays open.

`open_position` only opens a new position: if one already exists on the symbol, it raises `errors.PositionOpenError`.

## Try it on paper first

```python
from bytx import create_exchange
from bytx.paper import PaperConfig

ex = create_exchange('bybit', paper=True, paper_config=PaperConfig(balance={'USDT': 1000}))
res = await ex.open_position('BTC/USDT:USDT', 'long', risk_usdt=10, stop=66_000)
```

Paper trading uses the live order book and needs no API keys. Its liquidation and margin models are simplified, so it does not replace the exchange's demo account.

## Further reading

- [Full guide: risk-based position sizing](../GUIDE.md#risk-based-position-sizing)
- [Sizing orders in coins, not contracts](sizing-in-coins.md)

Not financial advice. Trading cryptocurrency carries a risk of loss.
