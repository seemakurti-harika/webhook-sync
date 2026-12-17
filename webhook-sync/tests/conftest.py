import asyncio
import json
import time
from dataclasses import replace

import httpx
import pytest
import pytest_asyncio
from fakeredis import FakeAsyncRedis

from app.config import Settings, TenantConfig, UpstreamConfig
from app.main import create_app
from app.security.signature import compute_signature
from app.services import build_services
from app.worker import Worker
from mock_vendor.app import create_mock_app

SECRET = "whsec_acme_fedex"


def make_tenant(tid: str, secret: str, rate: float = 100) -> TenantConfig:
    up = UpstreamConfig(base_url="http://mock", token_url="http://mock/oauth/token",
                        client_id="demo-client", client_secret="demo-secret",
                        rate_capacity=rate, rate_per_sec=rate)
    return TenantConfig(tid, {"fedex": secret}, {"logistics": up, "erp": up})


@pytest.fixture
def settings() -> Settings:
    return Settings(
        tenants={"acme": make_tenant("acme", SECRET), "globex": make_tenant("globex", "whsec_globex_fedex")},
        admin_api_key="admin-key", max_attempts=3, backoff_base_s=0.01, backoff_cap_s=0.05,
        max_rate_wait_s=2.0,
    )


@pytest_asyncio.fixture
async def redis():
    r = FakeAsyncRedis(decode_responses=True)
    yield r
    await r.aclose()


@pytest.fixture
def mock_app():
    return create_mock_app()


@pytest.fixture
def mock(mock_app):
    return mock_app.state.mock


@pytest_asyncio.fixture
async def services(settings, redis, mock_app):
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=mock_app), timeout=5)
    yield build_services(settings, redis, http)
    await http.aclose()


@pytest_asyncio.fixture
async def api(services):
    app = create_app(services=services)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api") as client:
        yield client


@pytest.fixture
def worker(services) -> Worker:
    return Worker(services)


def signed(body: dict | str | bytes, secret: str = SECRET, ts: int | None = None,
           ctype: str = "application/json") -> dict:
    raw = body if isinstance(body, bytes) else body.encode() if isinstance(body, str) else json.dumps(body).encode()
    stamp = str(int(time.time()) if ts is None else ts)
    return {"content": raw, "headers": {"content-type": ctype, "x-webhook-timestamp": stamp,
                                        "x-webhook-signature": compute_signature(secret, stamp, raw)}}


def event(event_id="evt_1", order_id="ord_1", sku="SKU-1", shipment_id="SHIP-1") -> dict:
    return {"id": event_id, "type": "shipment.updated",
            "data": {"order_id": order_id, "sku": sku, "shipment_id": shipment_id, "carrier": "fedex"}}


async def drain(worker: Worker, limit: int = 100) -> int:
    """Run the worker until ready+delayed queues are empty. Returns jobs handled."""
    handled = 0
    for _ in range(limit):
        await worker.s.queue.promote_due()
        if await worker.run_once(0):
            handled += 1
            continue
        if await worker.s.redis.zcard("queue:delayed") == 0:
            return handled
        await asyncio.sleep(0.02)
    raise AssertionError("queue did not drain")
