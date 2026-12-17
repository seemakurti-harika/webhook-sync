"""OAuth2 client-credentials token lifecycle.

* Tokens are cached in Redis (shared by all workers) with TTL = expires_in.
* Proactive refresh: a token within `token_skew_s` of expiry counts as expired.
* Reactive refresh: on a 401 the caller passes the rejected token; if another worker has
  already replaced it we reuse theirs instead of refreshing again.
* Single-flight: an in-process asyncio.Lock + a Redis lock ensure N concurrent callers
  trigger ONE token request (no thundering herd against the vendor's token endpoint).
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Callable

import httpx
from redis.asyncio import Redis

from app.config import Settings, UpstreamConfig
from app.errors import PermanentError, RateLimited, UpstreamError
from app.locks import LockManager
from app.vendors.ratelimit import parse_retry_after


class TokenManager:
    def __init__(self, redis: Redis, http: httpx.AsyncClient, settings: Settings,
                 locks: LockManager, clock: Callable[[], float] = time.time):
        self.redis, self.http, self.settings, self.locks, self.clock = redis, http, settings, locks, clock
        self._local: dict[str, asyncio.Lock] = {}

    async def get_token(self, tenant_id: str, upstream: str, cfg: UpstreamConfig,
                        rejected: str | None = None) -> str:
        key = f"token:{tenant_id}:{upstream}"
        token = await self._fresh(key, rejected)
        if token:
            return token
        async with self._local.setdefault(key, asyncio.Lock()):
            token = await self._fresh(key, rejected)
            if token:
                return token
            lock = await self.locks.acquire(f"tokenrefresh:{key}", ttl_s=15, wait_s=15)
            if lock is None:
                raise UpstreamError("timed out waiting for token refresh lock")
            try:
                token = await self._fresh(key, rejected)
                if token:
                    return token
                return await self._fetch_and_store(key, cfg)
            finally:
                await lock.release()

    async def _fresh(self, key: str, rejected: str | None) -> str | None:
        raw = await self.redis.get(key)
        if raw is None:
            return None
        cached = json.loads(raw)
        if cached["access_token"] == rejected:
            return None
        if cached["expires_at"] - self.settings.token_skew_s <= self.clock():
            return None
        return cached["access_token"]

    async def _fetch_and_store(self, key: str, cfg: UpstreamConfig) -> str:
        try:
            resp = await self.http.post(cfg.token_url, data={"grant_type": "client_credentials"},
                                        auth=(cfg.client_id, cfg.client_secret))
        except httpx.HTTPError as exc:
            raise UpstreamError(f"token endpoint unreachable: {exc!r}") from exc
        if resp.status_code == 429:
            raise RateLimited("token endpoint rate limited",
                              retry_after=parse_retry_after(resp.headers.get("retry-after")))
        if resp.status_code >= 500:
            raise UpstreamError(f"token endpoint returned {resp.status_code}")
        if resp.status_code != 200:
            raise PermanentError(f"token endpoint rejected credentials ({resp.status_code})")
        try:
            body = resp.json()
            access_token = body["access_token"]
            expires_in = float(body.get("expires_in", 3600))
        except (ValueError, KeyError, TypeError) as exc:
            raise UpstreamError("malformed token response") from exc
        record = {"access_token": access_token, "expires_at": self.clock() + expires_in}
        await self.redis.set(key, json.dumps(record), px=max(1000, int(expires_in * 1000)))
        return access_token
