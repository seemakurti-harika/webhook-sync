"""Client-side throttling of vendor API quotas.

* Token bucket in Redis (atomic Lua) so ALL workers/processes share one budget per
  (tenant, upstream). It returns the seconds to wait instead of consuming when empty.
* If the vendor still answers 429, `block()` records Retry-After in Redis so every worker
  backs off, not just the one that saw the 429.
* If the required wait exceeds `max_wait_s` we raise RateLimited instead of holding a
  worker slot; the job is rescheduled with delay = retry_after.
"""
from __future__ import annotations

import asyncio
import time
from typing import Callable

from redis.asyncio import Redis

from app.errors import RateLimited

_BUCKET_LUA = """
local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local now      = tonumber(ARGV[3])
local want     = tonumber(ARGV[4])
local d = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil then tokens = capacity; ts = now end
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
local wait = 0
if tokens >= want then
  tokens = tokens - want
else
  wait = (want - tokens) / rate
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate * 1000) + 1000)
return tostring(wait)
"""


def parse_retry_after(value: str | None) -> float | None:
    """Seconds form only (HTTP-date form is ignored -> caller falls back to backoff)."""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        return None


class RateLimiter:
    def __init__(self, redis: Redis, clock: Callable[[], float] = time.time):
        self.redis, self.clock = redis, clock
        self._bucket = redis.register_script(_BUCKET_LUA)

    async def acquire(self, scope: str, capacity: float, rate: float, max_wait_s: float = 5.0) -> None:
        deadline = self.clock() + max_wait_s
        while True:
            blocked_ms = await self.redis.pttl(f"ratelimit:block:{scope}")
            if blocked_ms and blocked_ms > 0:
                wait = blocked_ms / 1000
            else:
                wait = float(await self._bucket(keys=[f"ratelimit:bucket:{scope}"],
                                                args=[capacity, rate, self.clock(), 1]))
                if wait <= 0:
                    return
            if self.clock() + wait > deadline:
                raise RateLimited(f"rate limit budget exhausted for {scope}", retry_after=wait)
            await asyncio.sleep(wait)

    async def block(self, scope: str, seconds: float) -> None:
        await self.redis.set(f"ratelimit:block:{scope}", "1", px=max(1, int(seconds * 1000)))
