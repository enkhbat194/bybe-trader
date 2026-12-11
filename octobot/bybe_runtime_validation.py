# SPDX-License-Identifier: GPL-3.0-or-later
"""Offline runtime integration gate: imports installed packages and real tentacle classes.
The exchange I/O and final order boundary are mocked; no real or simulated fills are claimed.
Run from an isolated directory with the matching local tentacles installed.
"""
import asyncio
import decimal
import logging
import os
import socket
import threading
import time
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

D = decimal.Decimal


def run():
    # Windows asyncio uses a loopback TCP socketpair internally. Permit only
    # numeric loopback connects during that synchronous, thread-local operation.
    # All normal socket connects (including loopback) and DNS remain forbidden.
    original_socketpair = socket.socketpair
    original_connect = socket.socket.connect
    original_connect_ex = socket.socket.connect_ex
    internal = threading.local()

    def blocked(*args, **kwargs):
        raise AssertionError("Network forbidden in BYBE offline runtime validation")

    def guarded_socketpair(*args, **kwargs):
        previous = getattr(internal, "active", False)
        internal.active = True
        try:
            return original_socketpair(*args, **kwargs)
        finally:
            internal.active = previous

    def guarded_connect(sock, address):
        if (getattr(internal, "active", False)
                and isinstance(address, tuple) and address[0] in ("127.0.0.1", "::1")):
            return original_connect(sock, address)
        return blocked()

    def guarded_connect_ex(sock, address):
        if (getattr(internal, "active", False)
                and isinstance(address, tuple) and address[0] in ("127.0.0.1", "::1")):
            return original_connect_ex(sock, address)
        return blocked()

    with (patch.object(socket, "socketpair", guarded_socketpair),
          patch.object(socket.socket, "connect", guarded_connect),
          patch.object(socket.socket, "connect_ex", guarded_connect_ex),
          patch.object(socket, "getaddrinfo", blocked)):
        from tentacles.Trading.Mode.ai_trading_mode import ai_index_trading as mode
        from tentacles.Services.Services_feeds.coindesk_service_feed import coindesk_feed as feed
        from tentacles.Services.Services_bases.gpt_service import nvidia_governor
        from octobot_agents.agent.channels import bybe_read_only_cache
        from octobot_agents.agent.channels.ai_agent import AbstractAIAgentChannelProducer
        from tentacles.Evaluator.Strategies.ai_strategies_evaluator import ai_strategies
        from octobot_trading.enums import EvaluatorStates

        class RuntimeTests(unittest.IsolatedAsyncioTestCase):
            def setUp(self):
                self.exchange = NS(is_trader_simulated=True, is_future=False, is_option=False)
                self.holdings = {"USDT": NS(total=D("100"), available=D("100"))}
                self.targets = {"BTC": {"name": "BTC", "value": D("20")}, "USDT": {"name": "USDT", "value": D("80")}}
                self.details = {"buy_more": {"BTC": D("0.2")}}
                self.trading_mode = NS(_bybe_permit=None, ratio_per_asset=self.targets, is_processing_rebalance=False)
                self.consumer = mode.AIIndexTradingModeConsumer.__new__(mode.AIIndexTradingModeConsumer)
                self.consumer.trading_mode = self.trading_mode
                self.consumer.exchange_manager = self.exchange
                self.consumer.logger = logging.getLogger("BYBE-test")
                self.rebalance = AsyncMock(return_value=["mock-paper-order"])
                self.consumer._rebalance_portfolio = self.rebalance
                self.patchers = [
                    patch.object(mode.trading_api, "get_open_orders", return_value=[]),
                    patch.object(mode.trading_api, "get_portfolio", side_effect=lambda *a: self.holdings),
                ]
                for p in self.patchers:
                    p.start()
                    self.addCleanup(p.stop)

            def grant(self, expired=False):
                self.trading_mode._bybe_permit = {
                    "id": 7, "expires": time.monotonic() + (-1 if expired else 30),
                    "holdings": {"USDT": D("100")}, "targets": self.targets.copy(),
                    "details": self.details,
                }

            async def submit(self, data=None):
                return await self.consumer.create_new_orders(None, None, EvaluatorStates.NEUTRAL.value,
                    data=data if data is not None else dict(self.details, _bybe_permit_id=7))

            async def test_offline_guard_allows_internal_socketpair_only(self):
                first, second = socket.socketpair()
                try:
                    first.sendall(b"bybe")
                    self.assertEqual(second.recv(4), b"bybe")
                finally:
                    first.close()
                    second.close()
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                    for address in (("127.0.0.1", 1), ("192.0.2.1", 443)):
                        with self.assertRaisesRegex(AssertionError, "Network forbidden"):
                            sock.connect(address)
                        with self.assertRaisesRegex(AssertionError, "Network forbidden"):
                            sock.connect_ex(address)
                with self.assertRaisesRegex(AssertionError, "Network forbidden"):
                    socket.getaddrinfo("example.invalid", 443)

            async def test_valid_paper_permit_is_single_use(self):
                self.grant()
                self.assertEqual(await self.submit(), ["mock-paper-order"])
                self.assertEqual(await self.submit(), [])
                self.rebalance.assert_awaited_once_with(self.details, None)

            async def test_missing_expired_or_wrong_permit(self):
                self.assertEqual(await self.submit(), [])
                self.grant(expired=True)
                self.assertEqual(await self.submit(), [])
                self.grant()
                self.assertEqual(await self.submit(dict(self.details, _bybe_permit_id=99)), [])
                self.rebalance.assert_not_awaited()

            async def test_live_and_derivatives_blocked(self):
                self.grant()
                self.exchange.is_trader_simulated = False
                self.assertEqual(await self.submit(), [])
                self.exchange.is_trader_simulated = True
                self.exchange.is_future = True
                self.assertEqual(await self.submit(), [])
                self.exchange.is_future = False
                self.exchange.is_option = True
                self.assertEqual(await self.submit(), [])
                self.rebalance.assert_not_awaited()

            async def test_changed_holdings_or_open_orders_blocked(self):
                self.grant()
                self.holdings["USDT"].total = D("99")
                self.assertEqual(await self.submit(), [])
                self.holdings["USDT"].total = D("100")
                self.grant()
                with patch.object(mode.trading_api, "get_open_orders", return_value=[object()]):
                    self.assertEqual(await self.submit(), [])
                self.rebalance.assert_not_awaited()

            async def test_tampered_details_or_targets_blocked(self):
                self.grant()
                self.assertEqual(await self.submit({"buy_more": {"BTC": D("1")}, "_bybe_permit_id": 7}), [])
                self.grant()
                self.trading_mode.ratio_per_asset = {"BTC": {"value": D("100")}}
                self.assertEqual(await self.submit(), [])
                self.rebalance.assert_not_awaited()

            async def test_concurrent_replay_only_one_passes(self):
                self.grant()
                results = await asyncio.gather(self.submit(), self.submit())
                self.assertEqual(sum(bool(r) for r in results), 1)
                self.rebalance.assert_awaited_once()

            async def test_coindesk_401_then_no_network_retry(self):
                f = feed.CoindeskServiceFeed.__new__(feed.CoindeskServiceFeed)
                f.data_cache = {"news": ["old"]}
                f._bybe_auth_blocked_until = {}
                f.logger = logging.getLogger("BYBE-test")
                topic = feed.services_constants.COINDESK_TOPIC_NEWS
                f.data_cache[topic] = ["old"]
                f.coindesk_language = "en"
                response = NS(status=401)
                ctx = AsyncMock()
                ctx.__aenter__.return_value = response
                session = NS(get=Mock(return_value=ctx))
                with patch.dict(os.environ, {"BYBE_DISABLE_COINDESK": ""}):
                    self.assertFalse(await f._get_news_data(session))
                    self.assertNotIn(topic, f.data_cache)
                    self.assertFalse(await f._get_news_data(session))
                    self.assertIsNone(f.get_data_cache(time.time(), topic))
                session.get.assert_called_once()

            async def test_missing_ai_service_and_manual_rebalance_blocked(self):
                producer = mode.AIIndexTradingModeProducer.__new__(mode.AIIndexTradingModeProducer)
                producer.exchange_manager = self.exchange
                producer.trading_mode = NS(_bybe_permit=None, is_processing_rebalance=False, reference_market_ratio=D(1))
                producer.logger = logging.getLogger("BYBE-test")
                producer._get_ai_service = AsyncMock(return_value=None)
                producer._build_agent_state = Mock(side_effect=AssertionError("Must not analyze"))
                await producer._run_agents()
                producer._build_agent_state.assert_not_called()
                with patch.object(mode.index_trading.IndexTradingModeProducer, "ensure_index", new_callable=AsyncMock) as parent:
                    await producer.ensure_index()
                    parent.assert_not_awaited()

            async def test_new_or_missing_strategy_revokes_pending_permit(self):
                producer = mode.AIIndexTradingModeProducer.__new__(mode.AIIndexTradingModeProducer)
                producer.trading_mode = self.trading_mode
                producer._bybe_strategy_revision = 0
                producer._global_strategy_data = {"old": [1]}
                producer._crypto_strategy_data = {"BTC": {"old": [1]}}
                producer._collect_global_strategy_data = Mock(return_value={"old": [1]})
                producer._collect_crypto_strategy_data = Mock(return_value={"BTC": {"old": [1]}})
                producer._trigger_crypto_analysis = AsyncMock()
                self.grant()
                await producer.set_final_eval("matrix", None, None, None, "test")
                self.assertIsNotNone(self.trading_mode._bybe_permit)
                self.assertEqual(producer._bybe_strategy_revision, 0)
                producer._collect_crypto_strategy_data.return_value = {"BTC": {"new": [2]}}
                await producer.set_final_eval("matrix", None, None, None, "test")
                self.assertIsNone(self.trading_mode._bybe_permit)
                self.assertEqual(producer._bybe_strategy_revision, 1)
                self.assertEqual(await self.submit(), [])
                self.grant()
                producer._collect_global_strategy_data.return_value = {}
                await producer.set_final_eval("matrix", None, None, None, "test")
                self.assertIsNone(self.trading_mode._bybe_permit)
                self.rebalance.assert_not_awaited()

            async def test_strategy_collection_error_revokes_pending_permit(self):
                producer = mode.AIIndexTradingModeProducer.__new__(mode.AIIndexTradingModeProducer)
                producer.trading_mode = self.trading_mode
                producer._bybe_strategy_revision = 0
                producer._global_strategy_data = {"old": [1]}
                producer._crypto_strategy_data = {"BTC": {"old": [1]}}
                producer._collect_global_strategy_data = Mock(side_effect=RuntimeError("source unavailable"))
                self.grant()
                with self.assertRaises(RuntimeError):
                    await producer.set_final_eval("matrix", None, None, None, "test")
                self.assertIsNone(self.trading_mode._bybe_permit)
                self.assertEqual(producer._global_strategy_data, {})
                self.assertEqual(producer._crypto_strategy_data, {})
                self.assertEqual(await self.submit(), [])
                self.rebalance.assert_not_awaited()

            async def test_cash_target_not_registered_as_trading_pair(self):
                producer = mode.AIIndexTradingModeProducer.__new__(mode.AIIndexTradingModeProducer)
                producer.exchange_manager = self.exchange
                producer.trading_mode = self.trading_mode
                self.trading_mode.rebalance_actions_planner = object()
                producer._holdings_snapshot = Mock(return_value={"USDT": D("100")})
                producer.ensure_index = AsyncMock()
                with patch.object(mode.trading_api, "get_portfolio_reference_market", return_value="USDT"):
                    await producer._submit_validated_targets({"BTC": D(20), "ETH": D(20), "USDT": D(60)},
                                                            {"USDT": D("100")}, 10)
                self.assertEqual(self.trading_mode.indexed_coins, ["BTC", "ETH"])
                self.assertEqual(self.trading_mode.ratio_per_asset["USDT"]["value"], D(60))
                self.assertEqual(self.trading_mode.total_ratio_per_asset, D(100))
                self.assertIsNotNone(self.trading_mode._bybe_permit)
                producer.ensure_index.assert_awaited_once()

            async def test_required_web_and_ai_imports(self):
                import importlib
                for name in ("flask", "flask_login", "flask_wtf", "flask_cors",
                             "uvicorn", "starlette", "asgiref.wsgi", "websockets",
                             "openai", "httpx", "ccxt", "sortedcontainers",
                             "tentacles.Services.Interfaces.web_interface.web",
                             "tentacles.Services.Interfaces.web_interface.websockets.server.asgi_composite",
                             "tentacles.Services.Services_bases.gpt_service.gpt"):
                    self.assertIsNotNone(importlib.import_module(name), name)

            async def test_actual_portfolio_valuation(self):
                producer = mode.AIIndexTradingModeProducer.__new__(mode.AIIndexTradingModeProducer)
                producer.exchange_manager = self.exchange
                converter = NS(evaluate_value=Mock(side_effect=lambda asset, qty, **kw: qty * (D(50) if asset == "BTC" else D(1))))
                manager = NS(reference_market="USDT", portfolio_value_holder=NS(value_converter=converter),
                             portfolio=NS(get_currency_portfolio=lambda a: self.holdings[a]))
                self.exchange.exchange_personal_data = NS(portfolio_manager=manager)
                self.holdings["BTC"] = NS(total=D(1), available=D(1))
                result = producer._build_portfolio_state()
                self.assertEqual(result["holdings_value"], {"USDT": 100.0, "BTC": 50.0})
                self.assertEqual(result["total_value"], 150.0)
                self.assertEqual(result["available_balance"], 100.0)

        suite = unittest.defaultTestLoader.loadTestsFromTestCase(RuntimeTests)
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        if not result.wasSuccessful():
            raise SystemExit(1)
        print("BYBE_RUNTIME_INTEGRATION_PASS", flush=True)

if __name__ == "__main__":
    run()
