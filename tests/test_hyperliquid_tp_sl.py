from __future__ import annotations

import pytest

from bytx.testing.venue import fake_exchange, make_exchange


@pytest.mark.asyncio
async def test_hyperliquid_tp_sl_passes_trigger_price_for_post_trigger_slippage_bound() -> None:
    ex, venue = fake_exchange('hyperliquid', price=3000.0)
    symbol = 'ETH/USDC:USDC'

    await ex.buy(symbol, size=1.0)
    orders = await ex.set_tp_sl(symbol, stop_loss=2700.0, take_profit=3300.0)
    assert len(orders) == 2

    trigger_calls = [
        call for call in venue.calls
        if call[0] == 'create_order' and ('stopLossPrice' in call[6] or 'takeProfitPrice' in call[6])
    ]
    assert len(trigger_calls) == 2

    sl_call, tp_call = trigger_calls
    assert sl_call[3] == 'sell'
    assert sl_call[5] == pytest.approx(2700.0)
    assert sl_call[6]['stopLossPrice'] == pytest.approx(2700.0)

    assert tp_call[3] == 'sell'
    assert tp_call[5] == pytest.approx(3300.0)
    assert tp_call[6]['takeProfitPrice'] == pytest.approx(3300.0)

    # Verify ccxt.hyperliquid wire serialization computes post-trigger limit bound `p` around triggerPx.
    hl = make_exchange('hyperliquid')
    long_sl_req = hl.ccxt.create_orders_request([
        {
            'symbol': symbol,
            'type': 'market',
            'side': sl_call[3],
            'amount': sl_call[4],
            'price': sl_call[5],
            'params': sl_call[6],
        }
    ])
    long_sl_wire = long_sl_req['action']['orders'][0]
    assert long_sl_wire['t']['trigger']['triggerPx'] == '2700'
    assert float(long_sl_wire['p']) == pytest.approx(2565.0)
    assert float(long_sl_wire['p']) < float(long_sl_wire['t']['trigger']['triggerPx'])

    long_tp_req = hl.ccxt.create_orders_request([
        {
            'symbol': symbol,
            'type': 'market',
            'side': tp_call[3],
            'amount': tp_call[4],
            'price': tp_call[5],
            'params': tp_call[6],
        }
    ])
    long_tp_wire = long_tp_req['action']['orders'][0]
    assert long_tp_wire['t']['trigger']['triggerPx'] == '3300'
    assert float(long_tp_wire['p']) == pytest.approx(3135.0)
    assert float(long_tp_wire['p']) > 3000.0


@pytest.mark.asyncio
async def test_hyperliquid_short_tp_sl_wire_bound_is_above_short_stop_trigger() -> None:
    ex, venue = fake_exchange('hyperliquid', price=3000.0)
    symbol = 'ETH/USDC:USDC'

    await ex.sell(symbol, size=1.0)
    orders = await ex.set_tp_sl(symbol, stop_loss=3300.0, take_profit=2700.0)
    assert len(orders) == 2

    sl_call, tp_call = [
        call for call in venue.calls
        if call[0] == 'create_order' and ('stopLossPrice' in call[6] or 'takeProfitPrice' in call[6])
    ]
    assert sl_call[3] == 'buy'
    assert sl_call[5] == pytest.approx(3300.0)
    assert tp_call[3] == 'buy'
    assert tp_call[5] == pytest.approx(2700.0)

    hl = make_exchange('hyperliquid')
    short_sl_req = hl.ccxt.create_orders_request([
        {
            'symbol': symbol,
            'type': 'market',
            'side': sl_call[3],
            'amount': sl_call[4],
            'price': sl_call[5],
            'params': sl_call[6],
        }
    ])
    short_sl_wire = short_sl_req['action']['orders'][0]
    assert short_sl_wire['t']['trigger']['triggerPx'] == '3300'
    assert float(short_sl_wire['p']) == pytest.approx(3465.0)
    assert float(short_sl_wire['p']) > float(short_sl_wire['t']['trigger']['triggerPx'])
