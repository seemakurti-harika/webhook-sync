"""Event-level deduplication.

Key  idem:<tenant>:<vendor>:<event_id>  with states received -> done | dead.
Claiming uses SET NX, so of N concurrent deliveries of the same event exactly one wins.
"""
from __future__ import annotations

from redis.asyncio import Redis


class IdempotencyStore:
    def __init__(self, redis: Redis, ttl_s: int):
        self.redis, self.ttl_s = redis, ttl_s

    @staticmethod
    def key(tenant: str, vendor: str, event_id: str) -> str:
        return f"idem:{tenant}:{vendor}:{event_id}"

    async def claim(self, tenant: str, vendor: str, event_id: str) -> bool:
        return bool(await self.redis.set(self.key(tenant, vendor, event_id), "received",
                                         nx=True, ex=self.ttl_s))

    async def mark(self, tenant: str, vendor: str, event_id: str, state: str) -> None:
        await self.redis.set(self.key(tenant, vendor, event_id), state, ex=self.ttl_s)

    async def state(self, tenant: str, vendor: str, event_id: str) -> str | None:
        return await self.redis.get(self.key(tenant, vendor, event_id))

    async def release(self, tenant: str, vendor: str, event_id: str) -> None:
        await self.redis.delete(self.key(tenant, vendor, event_id))
