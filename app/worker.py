"""Queue consumer. Run standalone with `python -m app.worker`, or embedded in the API."""
from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from typing import Any

import httpx
from redis.asyncio import Redis

from app.config import Settings
from app.errors import LockBusy, PermanentError, RetryableError
from app.parsing.events import WebhookEvent
from app.services import Services, build_services

log = logging.getLogger("worker")


class Worker:
    def __init__(self, services: Services):
        self.s = services

    async def run_once(self, timeout: float = 0) -> bool:
        """Process at most one job. Returns False when the queue was empty."""
        reserved = await self.s.queue.reserve(timeout)
        if reserved is None:
            return False
        raw, job = reserved
        try:
            await self._handle(job)
        except asyncio.CancelledError:
            raise                                   # stays in `processing`; recovered on restart
        except Exception as exc:                    # noqa: BLE001 - classify everything
            await self._on_failure(raw, job, exc)
        else:
            await self.s.queue.ack(raw)
        return True

    async def _handle(self, job: dict[str, Any]) -> None:
        s = self.s
        tenant = s.settings.tenants.get(job["tenant"])
        if tenant is None:
            raise PermanentError(f"unknown tenant {job['tenant']!r}")
        event = WebhookEvent.from_dict(job["event"])
        idem = (tenant.tenant_id, job["vendor"], event.event_id)

        # One order is processed by one worker at a time (distributed lock)...
        async with s.locks.hold(f"order:{tenant.tenant_id}:{event.order_id}", ttl_s=s.settings.lock_ttl_s):
            # ...and an event is applied once, even if the job was delivered twice.
            if await s.idempotency.state(*idem) == "done":
                log.info("skip already-processed event %s", event.event_id)
                return
            enrichment = await s.enricher.enrich(tenant, event)
            await s.redis.hset(f"order:{tenant.tenant_id}:{event.order_id}", mapping={
                "last_event_id": event.event_id,
                "last_event_type": event.event_type,
                "carrier": event.carrier or "",
                "tracking": json.dumps(enrichment.get("tracking")),
                "inventory": json.dumps(enrichment.get("inventory")),
                "updated_at": str(time.time()),
            })
            await s.idempotency.mark(*idem, "done")
            log.info("processed event %s (order %s)", event.event_id, event.order_id)

    async def _on_failure(self, raw: str, job: dict[str, Any], exc: Exception) -> None:
        q, cfg = self.s.queue, self.s.settings
        if isinstance(exc, LockBusy):               # contention, not a failure: no attempt burned
            await q.reschedule(raw, job, 0.1 + q.rng() * 0.4)
            return
        if isinstance(exc, PermanentError):
            await self._dead_letter(raw, job, exc)
            return
        if not isinstance(exc, RetryableError):
            log.exception("unexpected error in job %s", job.get("job_id"), exc_info=exc)
        job["attempt"] += 1
        if job["attempt"] >= cfg.max_attempts:
            await self._dead_letter(raw, job, exc)
            return
        delay = max(q.backoff_delay(job["attempt"] - 1), getattr(exc, "retry_after", None) or 0)
        log.warning("retry job %s attempt %d in %.2fs: %s", job["job_id"], job["attempt"], delay, exc)
        await q.reschedule(raw, job, delay)

    async def _dead_letter(self, raw: str, job: dict[str, Any], exc: Exception) -> None:
        log.error("DLQ job %s: %s", job["job_id"], exc)
        await self.s.queue.dead_letter(raw, job, exc)
        ev = job["event"]
        await self.s.idempotency.mark(job["tenant"], job["vendor"], ev["event_id"], "dead")


async def run_worker_loop(services: Services, stop: asyncio.Event, poll_timeout: float = 1.0) -> None:
    worker = Worker(services)
    while not stop.is_set():
        try:
            await services.queue.promote_due()
            await worker.run_once(timeout=poll_timeout)
        except asyncio.CancelledError:
            raise
        except Exception:                           # noqa: BLE001 - keep the loop alive (e.g. Redis blip)
            log.exception("worker loop error")
            await asyncio.sleep(1)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings.from_env()
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    async with httpx.AsyncClient(timeout=settings.http_timeout_s) as http:
        services = build_services(settings, redis, http)
        recovered = await services.queue.recover_processing()
        if recovered:
            log.info("recovered %d in-flight jobs", recovered)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        log.info("worker started with concurrency=%d", settings.worker_concurrency)
        tasks = [asyncio.create_task(run_worker_loop(services, stop))
                 for _ in range(settings.worker_concurrency)]
        await stop.wait()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(main())
