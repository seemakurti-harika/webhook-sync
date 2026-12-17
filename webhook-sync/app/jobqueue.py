"""Reliable Redis job queue: ready list, processing list, delayed zset, DLQ hash.

ready --BLMOVE--> processing --ack--> (removed)
                      |-- retry --> delayed (score = due time) --promote--> ready
                      '-- give up -> DLQ hash (job_id -> record)

A job is only removed from `processing` in the same MULTI/EXEC that records its next
state, so a crashed worker never loses a job (at-least-once delivery). Duplicates this
could create are neutralised by the idempotency + lock layers.
"""
from __future__ import annotations

import json
import random
import time
import uuid
from typing import Any, Callable

from redis.asyncio import Redis

from app.config import Settings

READY, PROCESSING, DELAYED, DLQ = "queue:ready", "queue:processing", "queue:delayed", "queue:dlq"

_PROMOTE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 100)
for _, v in ipairs(due) do
  redis.call('ZREM', KEYS[1], v)
  redis.call('LPUSH', KEYS[2], v)
end
return #due
"""


def make_job(tenant: str, vendor: str, event: dict[str, Any], now: float) -> dict[str, Any]:
    return {"job_id": uuid.uuid4().hex, "tenant": tenant, "vendor": vendor,
            "event": event, "attempt": 0, "enqueued_at": now}


class JobQueue:
    def __init__(self, redis: Redis, settings: Settings,
                 clock: Callable[[], float] = time.time,
                 rng: Callable[[], float] = random.random):
        self.redis, self.settings, self.clock, self.rng = redis, settings, clock, rng
        self._promote = redis.register_script(_PROMOTE_LUA)

    # -- producing -------------------------------------------------------------------
    async def enqueue(self, job: dict[str, Any]) -> None:
        await self.redis.lpush(READY, json.dumps(job))

    # -- consuming -------------------------------------------------------------------
    async def reserve(self, timeout: float = 0) -> tuple[str, dict[str, Any]] | None:
        if timeout and timeout > 0:
            raw = await self.redis.blmove(READY, PROCESSING, timeout, src="RIGHT", dest="LEFT")
        else:
            raw = await self.redis.lmove(READY, PROCESSING, src="RIGHT", dest="LEFT")
        if raw is None:
            return None
        try:
            job = json.loads(raw)
            if not isinstance(job, dict) or "job_id" not in job:
                raise ValueError("not a job")
        except ValueError:
            await self._dead_letter_raw(raw)
            return await self.reserve(0)
        return raw, job

    async def ack(self, raw: str) -> None:
        await self.redis.lrem(PROCESSING, 1, raw)

    async def promote_due(self) -> int:
        return int(await self._promote(keys=[DELAYED, READY], args=[self.clock()]))

    async def recover_processing(self) -> int:
        """Re-queue jobs a crashed worker left in `processing` (call once at startup)."""
        n = 0
        while await self.redis.lmove(PROCESSING, READY, src="LEFT", dest="RIGHT"):
            n += 1
        return n

    # -- retry / DLQ -----------------------------------------------------------------
    def backoff_delay(self, attempt: int) -> float:
        """Exponential backoff with jitter: base * 2^attempt, capped, scaled into [0.5, 1.0]."""
        raw = min(self.settings.backoff_cap_s, self.settings.backoff_base_s * (2 ** attempt))
        return raw * (0.5 + self.rng() / 2)

    async def reschedule(self, raw: str, job: dict[str, Any], delay_s: float) -> None:
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.zadd(DELAYED, {json.dumps(job): self.clock() + delay_s})
            pipe.lrem(PROCESSING, 1, raw)
            await pipe.execute()

    async def dead_letter(self, raw: str, job: dict[str, Any], exc: BaseException) -> None:
        record = {"job": job, "error": str(exc), "error_type": type(exc).__name__,
                  "failed_at": self.clock()}
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(DLQ, job["job_id"], json.dumps(record))
            pipe.lrem(PROCESSING, 1, raw)
            await pipe.execute()

    async def _dead_letter_raw(self, raw: str) -> None:
        record = {"job": None, "raw": raw, "error": "unparseable job", "failed_at": self.clock()}
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hset(DLQ, f"corrupt-{uuid.uuid4().hex}", json.dumps(record))
            pipe.lrem(PROCESSING, 1, raw)
            await pipe.execute()

    async def dlq_list(self) -> list[dict[str, Any]]:
        items = await self.redis.hgetall(DLQ)
        return [{"job_id": k, **json.loads(v)} for k, v in items.items()]

    async def dlq_replay(self, job_id: str) -> dict[str, Any] | None:
        raw = await self.redis.hget(DLQ, job_id)
        if raw is None:
            return None
        record = json.loads(raw)
        job = record.get("job")
        if not job:
            return None
        job["attempt"] = 0
        async with self.redis.pipeline(transaction=True) as pipe:
            pipe.hdel(DLQ, job_id)
            pipe.lpush(READY, json.dumps(job))
            await pipe.execute()
        return job

    async def depths(self) -> dict[str, int]:
        return {"ready": await self.redis.llen(READY), "processing": await self.redis.llen(PROCESSING),
                "delayed": await self.redis.zcard(DELAYED), "dlq": await self.redis.hlen(DLQ)}
