"""Distributed lock on Redis: SET NX PX + unique token, compare-and-delete release.

The token guarantees a worker whose lock already expired cannot delete a lock that now
belongs to someone else. (Single-Redis-node lock; see README for fencing caveats.)
"""
from __future__ import annotations

import asyncio
import time
import uuid
from contextlib import asynccontextmanager
from typing import AsyncIterator

from redis.asyncio import Redis

from app.errors import LockBusy

_RELEASE_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""


class Lock:
    def __init__(self, manager: "LockManager", name: str, token: str):
        self._manager, self.name, self.token = manager, name, token

    async def release(self) -> bool:
        return bool(await self._manager._release(keys=[f"lock:{self.name}"], args=[self.token]))


class LockManager:
    def __init__(self, redis: Redis):
        self.redis = redis
        self._release = redis.register_script(_RELEASE_LUA)

    async def acquire(self, name: str, ttl_s: float, wait_s: float = 0.0,
                      retry_interval_s: float = 0.05) -> Lock | None:
        token = uuid.uuid4().hex
        deadline = time.monotonic() + wait_s
        while True:
            if await self.redis.set(f"lock:{name}", token, nx=True, px=int(ttl_s * 1000)):
                return Lock(self, name, token)
            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(retry_interval_s)

    @asynccontextmanager
    async def hold(self, name: str, ttl_s: float, wait_s: float = 0.0) -> AsyncIterator[Lock]:
        lock = await self.acquire(name, ttl_s, wait_s)
        if lock is None:
            raise LockBusy(f"lock busy: {name}")
        try:
            yield lock
        finally:
            await lock.release()
