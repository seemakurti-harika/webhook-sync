"""Inventory & shipping enrichment: fetch tracking + stock in parallel."""
from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import quote

from app.config import TenantConfig
from app.errors import NotFoundError, PermanentError, RetryableError
from app.parsing.events import WebhookEvent
from app.vendors.client import VendorClient


class Enricher:
    def __init__(self, vendor: VendorClient):
        self.vendor = vendor

    async def enrich(self, tenant: TenantConfig, event: WebhookEvent) -> dict[str, Any]:
        calls: dict[str, Any] = {}
        if event.shipment_id:
            params = {"carrier": event.carrier} if event.carrier else None
            calls["tracking"] = self.vendor.get_json(
                tenant, "logistics", f"/tracking/{quote(event.shipment_id, safe='')}", params)
        if event.sku:
            calls["inventory"] = self.vendor.get_json(
                tenant, "erp", f"/inventory/{quote(event.sku, safe='')}")

        results = await asyncio.gather(*calls.values(), return_exceptions=True)
        out: dict[str, Any] = {}
        retryable: list[RetryableError] = []
        fatal: list[BaseException] = []
        for name, res in zip(calls, results):
            if isinstance(res, NotFoundError):
                out[name] = {"found": False}
            elif isinstance(res, RetryableError):
                retryable.append(res)
            elif isinstance(res, BaseException):
                fatal.append(res)
            else:
                out[name] = {"found": True, **res}
        if fatal:                       # permanent errors win: retrying will not fix them
            raise fatal[0]
        if retryable:                   # honour the longest Retry-After among failures
            raise max(retryable, key=lambda e: e.retry_after or 0)
        return out
