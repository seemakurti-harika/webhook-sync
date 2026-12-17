"""Authenticated, rate-limited GET client for vendor APIs.

Pipeline per call: token-bucket -> bearer token -> request -> (401: refresh once & retry)
-> map status to the retryable / permanent exception types the worker understands.
"""
from __future__ import annotations

from typing import Any

import httpx

from app.config import TenantConfig
from app.errors import NotFoundError, PermanentError, RateLimited, UpstreamError
from app.vendors.ratelimit import RateLimiter, parse_retry_after
from app.vendors.tokens import TokenManager


class VendorClient:
    def __init__(self, http: httpx.AsyncClient, tokens: TokenManager, limiter: RateLimiter,
                 max_rate_wait_s: float = 5.0):
        self.http, self.tokens, self.limiter, self.max_rate_wait_s = http, tokens, limiter, max_rate_wait_s

    async def get_json(self, tenant: TenantConfig, upstream: str, path: str,
                       params: dict[str, str] | None = None) -> dict[str, Any]:
        cfg = tenant.upstreams.get(upstream)
        if cfg is None:
            raise PermanentError(f"tenant {tenant.tenant_id} has no upstream '{upstream}'")
        scope = f"{tenant.tenant_id}:{upstream}"
        url = cfg.base_url.rstrip("/") + path

        async def attempt(rejected: str | None) -> tuple[httpx.Response, str]:
            await self.limiter.acquire(scope, cfg.rate_capacity, cfg.rate_per_sec, self.max_rate_wait_s)
            token = await self.tokens.get_token(tenant.tenant_id, upstream, cfg, rejected=rejected)
            try:
                resp = await self.http.get(url, params=params,
                                           headers={"Authorization": f"Bearer {token}"})
            except httpx.HTTPError as exc:
                raise UpstreamError(f"{upstream} unreachable: {exc!r}") from exc
            return resp, token

        resp, token = await attempt(None)
        if resp.status_code == 401:                      # expired/revoked early: refresh once
            resp, token = await attempt(token)

        status = resp.status_code
        if status == 200:
            try:
                return resp.json()
            except ValueError as exc:
                raise UpstreamError(f"{upstream} returned invalid JSON") from exc
        if status == 429:
            retry_after = parse_retry_after(resp.headers.get("retry-after"))
            await self.limiter.block(scope, retry_after if retry_after is not None else 1.0)
            raise RateLimited(f"{upstream} returned 429", retry_after=retry_after)
        if status == 404:
            raise NotFoundError(f"{upstream}: {path} not found")
        if status >= 500 or status == 401:
            raise UpstreamError(f"{upstream} returned {status}")
        raise PermanentError(f"{upstream} returned {status}")
