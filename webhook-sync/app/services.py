"""Composition root: wires every component once; shared by the API, worker and tests."""
from __future__ import annotations

from dataclasses import dataclass

import httpx
from redis.asyncio import Redis

from app.config import Settings
from app.enrichment import Enricher
from app.idempotency import IdempotencyStore
from app.jobqueue import JobQueue
from app.locks import LockManager
from app.vendors.client import VendorClient
from app.vendors.ratelimit import RateLimiter
from app.vendors.tokens import TokenManager


@dataclass
class Services:
    settings: Settings
    redis: Redis
    http: httpx.AsyncClient
    queue: JobQueue
    idempotency: IdempotencyStore
    locks: LockManager
    tokens: TokenManager
    limiter: RateLimiter
    vendor: VendorClient
    enricher: Enricher


def build_services(settings: Settings, redis: Redis, http: httpx.AsyncClient) -> Services:
    locks = LockManager(redis)
    tokens = TokenManager(redis, http, settings, locks)
    limiter = RateLimiter(redis)
    vendor = VendorClient(http, tokens, limiter, settings.max_rate_wait_s)
    return Services(
        settings=settings, redis=redis, http=http,
        queue=JobQueue(redis, settings),
        idempotency=IdempotencyStore(redis, settings.idempotency_ttl_s),
        locks=locks, tokens=tokens, limiter=limiter, vendor=vendor,
        enricher=Enricher(vendor),
    )
