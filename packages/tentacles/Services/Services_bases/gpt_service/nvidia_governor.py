# SPDX-License-Identifier: LGPL-3.0-or-later
"""Conservative, process-local NVIDIA HTTP admission control for BYBE."""
import asyncio
import datetime
import email.utils
import math
import os
import time
import urllib.parse
import weakref

import httpx

NVIDIA_HOST = "integrate.api.nvidia.com"
DEFAULT_RPM = 2
MAX_QUEUE_SECONDS = 120


def is_nvidia_url(url):
    try:
        parsed = urllib.parse.urlsplit(str(url))
        return (parsed.scheme == "https" and parsed.hostname == NVIDIA_HOST
                and parsed.port in (None, 443) and not parsed.username
                and not parsed.password)
    except (TypeError, ValueError):
        return False


def configured_rpm():
    # First stabilization phase intentionally permits only one or two starts/min.
    try:
        return max(1, min(DEFAULT_RPM, int(os.getenv("NVIDIA_NIM_RPM_LIMIT", "2"))))
    except ValueError:
        return DEFAULT_RPM


def retry_delay(headers):
    raw = headers.get("retry-after")
    if raw:
        try:
            seconds = float(raw)
        except ValueError:
            try:
                target = email.utils.parsedate_to_datetime(raw)
                if target.tzinfo is None:
                    target = target.replace(tzinfo=datetime.timezone.utc)
                seconds = (target - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
            except (TypeError, ValueError, OverflowError):
                seconds = 60
        if math.isfinite(seconds):
            return max(60, seconds)
    return 60


class RequestGovernor:
    def __init__(self, rpm=DEFAULT_RPM, clock=time.monotonic, sleep=asyncio.sleep,
                 queue_timeout=MAX_QUEUE_SECONDS):
        self.interval = 60 / rpm
        self.clock = clock
        self.sleep = sleep
        self.queue_timeout = queue_timeout
        self.lock = asyncio.Lock()
        self.next_start = 0.0

    async def send(self, operation):
        # The deadline covers admission, not the network operation.
        deadline = self.clock() + self.queue_timeout
        acquired = False
        try:
            async with asyncio.timeout(self.queue_timeout):
                await self.lock.acquire()
                acquired = True
                delay = max(0.0, self.next_start - self.clock())
                if delay >= deadline - self.clock():
                    raise TimeoutError("NVIDIA request expired before admission")
                if delay:
                    await self.sleep(delay)
            self.next_start = self.clock() + self.interval
            response = await operation()
            if response.status_code == 429:
                self.next_start = max(self.next_start,
                                      self.clock() + retry_delay(response.headers))
            return response
        finally:
            if acquired:
                self.lock.release()


_GOVERNORS = weakref.WeakKeyDictionary()


def shared_governor():
    # One budget for every NVIDIA service instance in the same event loop.
    loop = asyncio.get_running_loop()
    if loop not in _GOVERNORS:
        _GOVERNORS[loop] = RequestGovernor(configured_rpm())
    return _GOVERNORS[loop]


class NvidiaTransport(httpx.AsyncBaseTransport):
    """Gate actual HTTP attempts, including SDK model listing and tool completions.

    Only buffered responses are supported in this initial trading test mode.
    Streaming is explicitly rejected rather than silently defeating concurrency.
    """
    def __init__(self, inner=None, governor=None):
        self.inner = inner if inner is not None else httpx.AsyncHTTPTransport()
        self.governor = governor

    async def handle_async_request(self, request):
        if not is_nvidia_url(request.url):
            raise httpx.UnsupportedProtocol("NVIDIA transport rejects other hosts", request=request)

        async def operation():
            response = await self.inner.handle_async_request(request)
            try:
                if "text/event-stream" in response.headers.get("content-type", "").lower():
                    raise httpx.UnsupportedProtocol("NVIDIA streaming is disabled in test mode", request=request)
                await response.aread()
                return response
            except BaseException:
                await response.aclose()
                raise

        governor = self.governor if self.governor is not None else shared_governor()
        try:
            return await governor.send(operation)
        except TimeoutError as exc:
            raise httpx.PoolTimeout("NVIDIA admission expired; request not sent",
                                    request=request) from exc

    async def aclose(self):
        await self.inner.aclose()
