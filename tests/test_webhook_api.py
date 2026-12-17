import time

from tests.conftest import SECRET, event, signed


async def test_valid_webhook_accepted_and_enqueued(api, services):
    r = await api.post("/webhooks/acme/fedex", **signed(event()))
    assert r.status_code == 202
    assert (await services.queue.depths())["ready"] == 1


async def test_xml_webhook_accepted(api, services):
    xml = '<event id="x1" type="t"><order_id>o</order_id><sku>S</sku></event>'
    r = await api.post("/webhooks/acme/fedex", **signed(xml, ctype="application/xml"))
    assert r.status_code == 202


async def test_bad_signature_rejected(api, services):
    r = await api.post("/webhooks/acme/fedex", **signed(event(), secret="nope"))
    assert r.status_code == 401
    assert (await services.queue.depths())["ready"] == 0


async def test_stale_timestamp_rejected(api):
    r = await api.post("/webhooks/acme/fedex", **signed(event(), ts=int(time.time()) - 3600))
    assert r.status_code == 401


async def test_unknown_tenant_and_vendor_look_like_bad_signature(api):
    assert (await api.post("/webhooks/nobody/fedex", **signed(event()))).status_code == 401
    assert (await api.post("/webhooks/acme/unknown", **signed(event()))).status_code == 401


async def test_tenant_secrets_are_isolated(api):
    # acme's secret must not authenticate a webhook addressed to globex
    assert (await api.post("/webhooks/globex/fedex", **signed(event(), secret=SECRET))).status_code == 401
    assert (await api.post("/webhooks/globex/fedex", **signed(event(), secret="whsec_globex_fedex"))).status_code == 202


async def test_invalid_payload_rejected_with_400(api):
    r = await api.post("/webhooks/acme/fedex", **signed({"id": "e"}))
    assert r.status_code == 400


async def test_oversized_payload_rejected(api, settings):
    big = {"id": "e", "type": "t", "data": {"order_id": "o", "sku": "S", "pad": "x" * settings.max_body_bytes}}
    assert (await api.post("/webhooks/acme/fedex", **signed(big))).status_code == 413


async def test_replayed_webhook_is_acknowledged_but_not_requeued(api, services):
    first = await api.post("/webhooks/acme/fedex", **signed(event("dup")))
    second = await api.post("/webhooks/acme/fedex", **signed(event("dup")))
    assert first.status_code == 202
    assert second.status_code == 200 and second.json()["status"] == "duplicate"
    assert (await services.queue.depths())["ready"] == 1


async def test_same_event_id_different_tenants_are_independent(api, services):
    await api.post("/webhooks/acme/fedex", **signed(event("same")))
    r = await api.post("/webhooks/globex/fedex", **signed(event("same"), secret="whsec_globex_fedex"))
    assert r.status_code == 202


async def test_concurrent_duplicate_deliveries_enqueue_once(api, services):
    import asyncio
    rs = await asyncio.gather(*[api.post("/webhooks/acme/fedex", **signed(event("race"))) for _ in range(10)])
    assert sorted(r.status_code for r in rs).count(202) == 1
    assert (await services.queue.depths())["ready"] == 1


async def test_admin_requires_key(api):
    assert (await api.get("/admin/dlq")).status_code == 401
    assert (await api.get("/admin/dlq", headers={"x-admin-key": "wrong"})).status_code == 401
    assert (await api.get("/admin/dlq", headers={"x-admin-key": "admin-key"})).status_code == 200


async def test_healthz(api):
    assert (await api.get("/healthz")).json() == {"status": "ok"}
