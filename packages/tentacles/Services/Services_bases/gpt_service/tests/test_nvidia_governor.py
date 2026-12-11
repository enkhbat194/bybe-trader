# SPDX-License-Identifier: LGPL-3.0-or-later
"""Isolated offline tests, runnable without OctoBot or real credentials."""
import asyncio
import importlib.util
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import httpx

spec = importlib.util.spec_from_file_location(
    "bybe_nvidia_governor", Path(__file__).resolve().parents[1] / "nvidia_governor.py"
)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class FakeClock:
    def __init__(self):
        self.now = 0

    def clock(self):
        return self.now

    async def sleep(self, seconds):
        self.now += seconds


class GovernorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.gate = mod.RequestGovernor(clock=self.clock.clock, sleep=self.clock.sleep)

    async def test_spacing_and_single_inflight(self):
        starts = []
        active = 0
        peak = 0

        async def operation():
            nonlocal active, peak
            starts.append(self.clock.now)
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0)
            active -= 1
            return httpx.Response(200)

        await asyncio.gather(*(self.gate.send(operation) for _ in range(4)))
        self.assertEqual(starts, [0, 30, 60, 90])
        self.assertEqual(peak, 1)

    async def test_429_respects_retry_after_and_no_automatic_retry(self):
        starts = []

        async def limited():
            starts.append(self.clock.now)
            return httpx.Response(429, headers={"Retry-After": "90"})

        async def success():
            starts.append(self.clock.now)
            return httpx.Response(200)

        self.assertEqual((await self.gate.send(limited)).status_code, 429)
        self.assertEqual(starts, [0])
        await self.gate.send(success)
        self.assertEqual(starts, [0, 90])

    async def test_expired_queue_never_sends(self):
        self.gate.next_start = 300

        async def never():
            self.fail("expired request was sent")

        with self.assertRaises(TimeoutError):
            await self.gate.send(never)
        self.assertFalse(self.gate.lock.locked())

    async def test_failure_releases_lock(self):
        async def broken():
            raise RuntimeError("network failure")

        with self.assertRaises(RuntimeError):
            await self.gate.send(broken)
        self.assertFalse(self.gate.lock.locked())

    async def test_cancelled_wait_releases_lock(self):
        async def blocked_sleep(seconds):
            await asyncio.Event().wait()

        self.gate.sleep = blocked_sleep
        self.gate.next_start = 30
        task = asyncio.create_task(self.gate.send(lambda: self.fail("sent")))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.gate.lock.locked())

    async def test_shared_loop_budget(self):
        self.assertIs(mod.shared_governor(), mod.shared_governor())

    async def test_transport_all_endpoints_and_host_rejection(self):
        starts = []

        async def handler(request):
            starts.append((request.url.path, self.clock.now))
            return httpx.Response(200, json={"ok": True})

        transport = mod.NvidiaTransport(httpx.MockTransport(handler), self.gate)
        async with httpx.AsyncClient(transport=transport) as client:
            url = "https://integrate.api.nvidia.com/v1"
            self.assertEqual((await client.get(url + "/models")).json(), {"ok": True})
            await client.post(url + "/chat/completions", json={})
            await client.post(url + "/responses", json={})
            with self.assertRaises(httpx.UnsupportedProtocol):
                await client.get("https://example.org/v1/models")
        self.assertEqual(starts, [("/v1/models", 0), ("/v1/chat/completions", 30),
                                  ("/v1/responses", 60)])

    async def test_stream_rejected(self):
        transport = mod.NvidiaTransport(httpx.MockTransport(
            lambda request: httpx.Response(200, headers={"Content-Type": "text/event-stream"},
                                           content=b"data: test")), self.gate)
        async with httpx.AsyncClient(transport=transport) as client:
            with self.assertRaises(httpx.UnsupportedProtocol):
                await client.get("https://integrate.api.nvidia.com/v1/models")
        self.assertFalse(self.gate.lock.locked())


class SettingsTests(unittest.TestCase):
    def test_exact_host_only(self):
        self.assertTrue(mod.is_nvidia_url("https://integrate.api.nvidia.com/v1"))
        for url in (None, "http://integrate.api.nvidia.com/v1",
                    "https://integrate.api.nvidia.com.example.com/v1",
                    "https://integrate.api.nvidia.com:444/v1"):
            self.assertFalse(mod.is_nvidia_url(url))

    def test_safe_rpm_defaults_and_cap(self):
        for raw, expected in (("bad", 2), ("100", 2), ("0", 1), ("1", 1), ("2", 2)):
            with patch.dict(os.environ, {"NVIDIA_NIM_RPM_LIMIT": raw}):
                self.assertEqual(mod.configured_rpm(), expected)

    def test_retry_after_defaults(self):
        for raw in ("bad", "nan", "-5", "0"):
            self.assertEqual(mod.retry_delay({"retry-after": raw}), 60)
        self.assertEqual(mod.retry_delay({}), 60)
        self.assertEqual(mod.retry_delay({"retry-after": "95"}), 95)


if __name__ == "__main__":
    unittest.main()
