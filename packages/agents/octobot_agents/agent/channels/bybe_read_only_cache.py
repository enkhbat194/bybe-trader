# SPDX-License-Identifier: LGPL-3.0-or-later
"""Short-lived cache restricted to explicitly tool-free analysis."""
import asyncio
import collections
import copy
import hashlib
import json
import time
import weakref

class ReadOnlyCache:
    def __init__(self, ttl=30, capacity=64, clock=time.monotonic):
        self.ttl = ttl
        self.capacity = capacity
        self.clock = clock
        self.values = collections.OrderedDict()
        self.pending = {}

    @staticmethod
    def key(payload):
        try:
            return hashlib.sha256(json.dumps(payload, sort_keys=True,
                    allow_nan=False, separators=(",", ":")).encode()).hexdigest()
        except (TypeError, ValueError):
            return None

    async def get_or_run(self, key, operation, validate):
        if key is None:
            return await operation()
        now = self.clock()
        for expired in list(self.values):
            if self.values[expired][0] <= now:
                del self.values[expired]
        if key in self.values:
            self.values.move_to_end(key)
            return copy.deepcopy(self.values[key][1])
        if key in self.pending:
            return copy.deepcopy(await asyncio.shield(self.pending[key]))

        async def run():
            started = self.clock()
            result = await operation()
            # TTL begins at submission, not completion; do not retain old queued responses.
            if validate(result) and self.clock() - started < self.ttl:
                self.values[key] = (started + self.ttl, copy.deepcopy(result))
                self.values.move_to_end(key)
                while len(self.values) > self.capacity:
                    self.values.popitem(last=False)
            return result

        # Owner awaits the task without shield so cancellation stops work; joiners
        # cannot cancel an unrelated owner's request.
        task = asyncio.create_task(run())
        self.pending[key] = task
        try:
            return copy.deepcopy(await task)
        finally:
            self.pending.pop(key, None)


_CACHES = weakref.WeakKeyDictionary()

def service_cache(service):
    loop = asyncio.get_running_loop()
    try:
        scopes = _CACHES.setdefault(service, weakref.WeakKeyDictionary())
        return scopes.setdefault(loop, ReadOnlyCache())
    except TypeError:
        return ReadOnlyCache()
