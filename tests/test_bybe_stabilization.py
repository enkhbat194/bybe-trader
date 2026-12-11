# SPDX-License-Identifier: GPL-3.0-or-later
"""Offline regression checks for BYBE safety and analysis caching."""
import asyncio
import importlib.util
from pathlib import Path
from decimal import Decimal
from types import SimpleNamespace as NS
import unittest

ROOT = Path(__file__).resolve().parents[1]

def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

policy = load("policy", "packages/tentacles/Trading/Mode/ai_trading_mode/bybe_safety.py")
cache = load("cache", "packages/agents/octobot_agents/agent/channels/bybe_read_only_cache.py")

def row(asset, percentage, action="maintain"):
    return NS(asset=asset, percentage=percentage, action=action)

class SafetyTests(unittest.TestCase):
    def test_cash_only_is_actual_not_configured_target(self):
        self.assertEqual(policy.actual_weights({"BTC": 0, "ETH": 0, "USDT": 100}),
                         {"BTC": 0, "ETH": 0, "USDT": 100})

    def test_absolute_distribution_regression(self):
        expected = {"BTC": Decimal(20), "ETH": Decimal(20), "USDT": Decimal(60)}
        self.assertEqual(policy.validate_targets([row("BTC", 20, "decrease"),
                         row("ETH", 20, "decrease"), row("USDT", 60, "increase")],
                         expected, "USDT"), expected)

    def test_invalid_allocations_rejected(self):
        for rows in ([row("BTC", 25), row("ETH", 25), row("USDT", 40)],
                     [row("BTC", 20), row("BTC", 20), row("USDT", 60)],
                     [row("DOGE", 20), row("ETH", 20), row("USDT", 60)],
                     [row("BTC", 50), row("ETH", 50)],
                     [row("BTC", "NaN"), row("ETH", 20), row("USDT", 80)],
                     [row("BTC", 20, "remove"), row("ETH", 20), row("USDT", 60)]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                policy.validate_targets(rows, {"BTC", "ETH", "USDT"}, "USDT")

    def test_stale_or_failed_evaluation_not_accepted(self):
        for args in ((0, "Error: 429", 100, 101, 30),
                     (0, "ok", 100, 200, 30),
                     (0, "ok", 0, 1, 30),
                     ("pending", "ok", 100, 101, 30),
                     (0, "ok", 102, 101, 30),
                     (float("nan"), "ok", 100, 101, 30)):
            self.assertFalse(policy.valid_evaluation(*args))
        self.assertTrue(policy.valid_evaluation(0.2, "valid", 100, 101, 30))

    def test_strategy_freshness_budget(self):
        now = 200000
        def entry(age):
            return {"eval_note": .2, "description": "valid", "source_time": now - age}
        global_data = {"strategies": [entry(100)]}
        crypto_data = {"BTC": {"strategies": [entry(7195)]}}
        self.assertEqual(policy.strategy_freshness_budget(global_data, crypto_data, now), 5)
        for bad in ({}, {"BTC": {}}, {"BTC": {"strategies": []}},
                    {"BTC": {"strategies": [entry(7200)]}},
                    {"BTC": {"strategies": [entry(-1)]}},
                    {"BTC": {"strategies": [{"eval_note": 0, "description": "valid"}]}}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                policy.strategy_freshness_budget(global_data, bad, now)

    def test_holdings_revalidation(self):
        self.assertFalse(policy.same_holdings({"USDT": Decimal("100")},
                                              {"USDT": Decimal("99.99")}))
        self.assertTrue(policy.same_holdings({"USDT": Decimal("100")},
                                             {"USDT": Decimal("100.00")}))

    def test_missing_price_no_weight(self):
        with self.assertRaises(ValueError):
            policy.actual_weights({"BTC": 0})

    def test_risk_limits(self):
        targets = {"BTC": Decimal(20), "ETH": Decimal(20), "USDT": Decimal(60)}
        risk = NS(metrics=NS(overall_risk_level="medium"), min_cash_reserve=.5,
                  max_allocation_per_asset={"BTC": 25, "ETH": 25})
        policy.enforce_risk(targets, risk, "USDT")
        risk.min_cash_reserve = .7
        with self.assertRaises(ValueError):
            policy.enforce_risk(targets, risk, "USDT")
        risk.min_cash_reserve = .5
        risk.max_allocation_per_asset = {"BTC": 10, "ETH": 25}
        with self.assertRaises(ValueError):
            policy.enforce_risk(targets, risk, "USDT")
        risk.max_allocation_per_asset = {}
        with self.assertRaises(ValueError):
            policy.enforce_risk(targets, risk, "USDT")
        risk.metrics.overall_risk_level = "critical"
        with self.assertRaises(ValueError):
            policy.enforce_risk(targets, risk, "USDT")


class PipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_pipeline_requires_all_stages(self):
        calls = []
        class Agent:
            def __init__(self, name, output): self.name, self.output = name, output
            async def execute(self, state, service):
                calls.append((self.name, state.copy()))
                return self.output
        s = Agent("signal", {"signal_synthesis": "valid"})
        r = Agent("risk", {"risk_output": "valid"})
        a = Agent("allocation", {"distribution_output": "valid"})
        self.assertEqual(await policy.run_validated_pipeline({}, s, r, a, None), ("valid", "valid"))
        self.assertEqual([x[0] for x in calls], ["signal", "risk", "allocation"])
        self.assertEqual(calls[2][1]["risk_output"], "valid")
        for broken, expected in ((0, ["signal"]), (1, ["signal", "risk"]),
                                 (2, ["signal", "risk", "allocation"])):
            calls.clear()
            agents = [s, r, a]
            agents[broken] = Agent(agents[broken].name, {})
            with self.assertRaises(ValueError):
                await policy.run_validated_pipeline({}, *agents, None)
            self.assertEqual([x[0] for x in calls], expected)


class CacheTests(unittest.IsolatedAsyncioTestCase):
    async def test_same_input_coalesced_and_copy_isolated(self):
        c = cache.ReadOnlyCache()
        count = 0
        async def request():
            nonlocal count
            count += 1
            await asyncio.sleep(0)
            return {"ok": [1]}
        k = c.key({"model": "nemotron", "input": "a", "timestamp": 100})
        a, b = await asyncio.gather(c.get_or_run(k, request, bool), c.get_or_run(k, request, bool))
        a["ok"].append(2)
        self.assertEqual(b, {"ok": [1]})
        self.assertEqual(await c.get_or_run(k, request, bool), {"ok": [1]})
        self.assertEqual(count, 1)

    async def test_expiry_and_changed_input(self):
        clock = [0]
        c = cache.ReadOnlyCache(ttl=30, clock=lambda: clock[0])
        count = 0
        async def request():
            nonlocal count
            count += 1
            return {"number": count}
        a, b = c.key({"timestamp": 100}), c.key({"timestamp": 101})
        self.assertEqual(await c.get_or_run(a, request, bool), {"number": 1})
        self.assertEqual(await c.get_or_run(b, request, bool), {"number": 2})
        clock[0] = 30
        self.assertEqual(await c.get_or_run(a, request, bool), {"number": 3})

    async def test_failures_not_cached(self):
        c = cache.ReadOnlyCache()
        calls = 0
        async def bad():
            nonlocal calls
            calls += 1
            raise RuntimeError("429")
        for _ in range(2):
            with self.assertRaises(RuntimeError):
                await c.get_or_run("x", bad, bool)
        self.assertEqual(calls, 2)
        self.assertEqual(c.pending, {})
        self.assertEqual(c.values, {})

    async def test_queued_response_not_retained(self):
        clock = [0]
        c = cache.ReadOnlyCache(ttl=30, clock=lambda: clock[0])
        async def slow():
            clock[0] += 31
            return {"ok": True}
        await c.get_or_run("x", slow, bool)
        self.assertEqual(c.values, {})

    async def test_no_cross_service_cache(self):
        class Service: pass
        a, b = Service(), Service()
        self.assertIs(cache.service_cache(a), cache.service_cache(a))
        self.assertIsNot(cache.service_cache(a), cache.service_cache(b))

if __name__ == "__main__":
    unittest.main()
