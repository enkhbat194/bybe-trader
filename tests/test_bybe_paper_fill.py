# SPDX-License-Identifier: GPL-3.0-or-later
"""Real OctoBot backtesting exchange, planner and market-order consumer.
No network orders, API keys or mocked order/fill implementation.
"""
import asyncio
import copy
import decimal
import socket
import time
from unittest.mock import patch
import pytest
import octobot_tentacles_manager.api as tentacles_manager_api
import octobot_trading.api as trading_api
import octobot_trading.enums as trading_enums
import octobot_trading.exchanges as exchanges
import octobot_commons.symbols as symbols
import octobot_copy.enums as copy_enums
from tentacles.Trading.Mode.ai_trading_mode import ai_index_trading as ai_mode
from tentacles.Trading.Mode.index_trading_mode.tests import test_index_trading_mode as fixtures

D = decimal.Decimal

@pytest.mark.asyncio
async def test_paper_consumer_actual_market_fill_and_replay():
    def deny(*args, **kwargs):
        raise AssertionError("External network forbidden in BYBE paper-fill test")
    with patch.object(socket.socket, "connect", deny), patch.object(socket.socket, "connect_ex", deny), patch.object(socket, "getaddrinfo", deny):
        trader = None
        existing_tasks = set(asyncio.all_tasks())
        try:
            tentacles_manager_api.reload_tentacle_info()
            mode, trader = await asyncio.wait_for(fixtures._get_tools(), timeout=30)
            exchange = trader.exchange_manager
            assert isinstance(trader, exchanges.TraderSimulator)
            assert exchange.is_backtesting and ai_mode.paper_spot_only(exchange)
            mode, producer, _, trader = await fixtures._init_mode(
                (mode, trader), fixtures._get_config((mode, trader), {}))
            exchange.exchange_config.traded_symbols = [symbols.parse_symbol("BTC/USDT")]
            portfolio = exchange.exchange_personal_data.portfolio_manager.portfolio.portfolio
            for asset, entry in portfolio.items():
                entry.available = entry.total = D(2000 if asset == "USDT" else 0)
            assert portfolio["USDT"].total == D(2000)
            trading_api.force_set_mark_price(exchange, "BTC/USDT", 1000)
            mode.reference_market_ratio = D(1)
            mode.ratio_per_asset = {
                "BTC": {copy_enums.DistributionKeys.NAME: "BTC", copy_enums.DistributionKeys.VALUE: D(20)},
                "USDT": {copy_enums.DistributionKeys.NAME: "USDT", copy_enums.DistributionKeys.VALUE: D(80)},
            }
            mode.total_ratio_per_asset = D(100)
            mode.indexed_coins = ["BTC"]
            mode.requires_initializing_appropriate_coins_distribution = False
            required, details = producer._get_rebalance_details()
            assert required, details
            consumer = ai_mode.AIIndexTradingModeConsumer(mode)
            mode._bybe_permit = None
            before = ai_mode.portfolio_snapshot(exchange)
            assert await consumer.create_new_orders(None, None, trading_enums.EvaluatorStates.NEUTRAL.value,
                                                    data=details) == []
            assert ai_mode.portfolio_snapshot(exchange) == before
            mode._bybe_permit = {"id": 123, "expires": time.monotonic() + 30,
                                 "holdings": before, "targets": copy.deepcopy(mode.ratio_per_asset),
                                 "details": copy.deepcopy(details)}
            payload = dict(details, _bybe_permit_id=123)
            orders = await consumer.create_new_orders(None, None, trading_enums.EvaluatorStates.NEUTRAL.value,
                                                       data=payload)
            assert orders, "No simulated order produced"
            for _ in range(100):
                if all(order.is_filled() for order in orders):
                    break
                await asyncio.sleep(.05)
            assert all(order.is_filled() for order in orders), "Simulated market order did not fill"
            assert portfolio["BTC"].total > 0
            assert portfolio["USDT"].total < D(2000)
            btc_value = portfolio["BTC"].total * D(1000)
            btc_ratio = btc_value / (btc_value + portfolio["USDT"].total)
            assert D(".18") <= btc_ratio <= D(".22"), f"Actual allocation mismatch: {btc_ratio}"
            after = ai_mode.portfolio_snapshot(exchange)
            assert await consumer.create_new_orders(None, None, trading_enums.EvaluatorStates.NEUTRAL.value,
                                                    data=payload) == []
            assert ai_mode.portfolio_snapshot(exchange) == after
        finally:
            try:
                if trader is not None:
                    await asyncio.wait_for(fixtures._stop(trader.exchange_manager), timeout=15)
            finally:
                pending = set(asyncio.all_tasks()) - existing_tasks - {asyncio.current_task()}
                for task in pending:
                    task.cancel()
                if pending:
                    _, remaining = await asyncio.wait(pending, timeout=5)
                    assert not remaining, "Simulator tasks failed to stop"
        print("BYBE_REAL_SIMULATOR_FILL_PASS", flush=True)
