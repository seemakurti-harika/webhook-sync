import asyncio
import json
import time

import pytest

from app.errors import PermanentError, RateLimited


@pytest.fixture
def tenant(settings):
    return settings.tenants["acme"]


async def test_token_is_cached_across_calls(services, mock, tenant):
    for _ in range(3):
        await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    assert mock.token_requests == 1


async def test_concurrent_callers_share_one_token_request(services, mock, tenant):
    await asyncio.gather(*[services.vendor.get_json(tenant, "erp", f"/inventory/S{i}") for i in range(15)])
    assert mock.token_requests == 1


async def test_proactive_refresh_before_expiry(services, mock, tenant, redis):
    await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    key = "token:acme:erp"
    rec = json.loads(await redis.get(key))
    rec["expires_at"] = time.time() + 5          # inside the 30s skew -> must refresh
    await redis.set(key, json.dumps(rec))
    await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    assert mock.token_requests == 2


async def test_401_triggers_single_refresh_and_retry(services, mock, tenant):
    await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    mock.tokens.clear()                           # vendor revokes the token behind our back
    data = await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    assert data["sku"] == "SKU-1"
    assert mock.token_requests == 2


async def test_concurrent_401s_refresh_once(services, mock, tenant):
    await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    mock.tokens.clear()
    await asyncio.gather(*[services.vendor.get_json(tenant, "erp", f"/inventory/S{i}") for i in range(10)])
    assert mock.token_requests == 2               # 1 initial + exactly 1 refresh


async def test_bad_credentials_are_permanent(services, settings):
    from dataclasses import replace
    t = settings.tenants["acme"]
    bad = replace(t, upstreams={**t.upstreams, "erp": replace(t.upstreams["erp"], client_secret="wrong")})
    with pytest.raises(PermanentError):
        await services.vendor.get_json(bad, "erp", "/inventory/SKU-1")


async def test_token_bucket_throttles_burst(services, settings):
    from dataclasses import replace
    t = settings.tenants["acme"]
    slow = replace(t.upstreams["erp"], rate_capacity=2, rate_per_sec=10)
    tenant = replace(t, upstreams={**t.upstreams, "erp": slow})
    start = time.monotonic()
    await asyncio.gather(*[services.vendor.get_json(tenant, "erp", f"/inventory/S{i}") for i in range(6)])
    # 2 burst tokens free, 4 more at 10/s => >= ~0.4s
    assert time.monotonic() - start >= 0.3


async def test_429_blocks_all_callers_and_surfaces_retry_after(services, mock, tenant):
    mock.rate_limit_next, mock.retry_after = 1, 30
    with pytest.raises(RateLimited) as exc:
        await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    assert exc.value.retry_after == 30
    # the shared block means the next caller fails fast instead of hammering the vendor
    api_calls = mock.api_requests
    with pytest.raises(RateLimited):
        await services.vendor.get_json(tenant, "erp", "/inventory/SKU-2")
    assert mock.api_requests == api_calls


async def test_5xx_is_retryable_and_404_is_not_found(services, mock, tenant):
    from app.errors import NotFoundError, UpstreamError
    mock.fail_next = 1
    with pytest.raises(UpstreamError):
        await services.vendor.get_json(tenant, "erp", "/inventory/SKU-1")
    with pytest.raises(NotFoundError):
        await services.vendor.get_json(tenant, "erp", "/inventory/missing-1")
