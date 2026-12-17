import asyncio
import json

from tests.conftest import drain, event, signed

ADMIN = {"x-admin-key": "admin-key"}


async def send(api, ev, **kw):
    return await api.post("/webhooks/acme/fedex", **signed(ev, **kw))


async def test_end_to_end_enrichment_is_stored(api, worker):
    assert (await send(api, event("e1", "ord_9", "SKU-9", "SHIP-9"))).status_code == 202
    assert await drain(worker) == 1
    order = (await api.get("/admin/orders/acme/ord_9", headers=ADMIN)).json()
    assert order["tracking"]["status"] == "IN_TRANSIT" and order["tracking"]["found"] is True
    assert order["inventory"]["sku"] == "SKU-9"
    assert order["last_event_id"] == "e1"


async def test_xml_pipeline(api, worker):
    xml = ('<event id="x1" type="shipment.updated"><order_id>ord_x</order_id>'
           '<sku>SKU-X</sku><shipment_id>SHIP-X</shipment_id></event>')
    await api.post("/webhooks/acme/fedex", **signed(xml, ctype="application/xml"))
    await drain(worker)
    assert (await api.get("/admin/orders/acme/ord_x", headers=ADMIN)).json()["inventory"]["sku"] == "SKU-X"


async def test_enrichment_runs_tracking_and_inventory_in_parallel(api, worker, services, monkeypatch):
    active, peak = 0, 0
    original = services.vendor.get_json

    async def slow(*a, **kw):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.05)
        try:
            return await original(*a, **kw)
        finally:
            active -= 1

    monkeypatch.setattr(services.vendor, "get_json", slow)
    await send(api, event("par"))
    await drain(worker)
    assert peak == 2


async def test_unknown_shipment_is_recorded_not_failed(api, worker, services):
    await send(api, event("nf", shipment_id="missing-1"))
    await drain(worker)
    order = (await api.get("/admin/orders/acme/ord_1", headers=ADMIN)).json()
    assert order["tracking"] == {"found": False}
    assert (await services.queue.depths())["dlq"] == 0


async def test_transient_5xx_is_retried_then_succeeds(api, worker, services, mock):
    mock.fail_next = 2                                   # < max_attempts(3)
    await send(api, event("flaky"))
    await drain(worker)
    assert (await services.queue.depths())["dlq"] == 0
    assert (await api.get("/admin/orders/acme/ord_1", headers=ADMIN)).status_code == 200


async def test_exhausted_retries_go_to_dlq_then_replay_succeeds(api, worker, services, mock):
    mock.fail_next, mock.fail_status = 1000, 503
    await send(api, event("doomed"))
    await drain(worker)
    dlq = (await api.get("/admin/dlq", headers=ADMIN)).json()
    assert len(dlq) == 1 and dlq[0]["job"]["attempt"] == 3 and dlq[0]["error_type"] == "UpstreamError"
    assert await services.idempotency.state("acme", "fedex", "doomed") == "dead"

    mock.fail_next = 0                                   # vendor recovers
    r = await api.post(f"/admin/dlq/{dlq[0]['job_id']}/replay", headers=ADMIN)
    assert r.status_code == 200
    await drain(worker)
    assert (await services.queue.depths())["dlq"] == 0
    assert (await api.get("/admin/orders/acme/ord_1", headers=ADMIN)).status_code == 200
    assert await services.idempotency.state("acme", "fedex", "doomed") == "done"


async def test_permanent_error_skips_retries(api, worker, services, mock):
    mock.fail_next, mock.fail_status = 1, 400
    await send(api, event("bad"))
    await drain(worker)
    (entry,) = (await api.get("/admin/dlq", headers=ADMIN)).json()
    assert entry["error_type"] == "PermanentError" and entry["job"]["attempt"] == 0


async def test_429_retry_after_is_honoured_then_succeeds(api, worker, services, mock):
    mock.rate_limit_next, mock.retry_after = 1, 0.2
    await send(api, event("limited"))
    await drain(worker)
    assert (await services.queue.depths())["dlq"] == 0
    assert (await api.get("/admin/orders/acme/ord_1", headers=ADMIN)).status_code == 200


async def test_replayed_webhook_processed_exactly_once(api, worker, mock):
    for _ in range(5):
        await send(api, event("once"))
    await drain(worker)
    assert mock.api_requests == 2                        # one tracking + one inventory call, total


async def test_duplicate_job_delivery_is_still_applied_once(api, worker, services, mock):
    """Simulates a crash-recovery double delivery: same job twice in the queue."""
    await send(api, event("twice"))
    raw = await services.redis.lindex("queue:ready", 0)
    await services.redis.lpush("queue:ready", raw)
    await drain(worker)
    assert mock.api_requests == 2


async def test_same_order_is_never_processed_concurrently(api, services, mock, monkeypatch):
    from app.worker import Worker
    active, peak = 0, 0
    original = services.enricher.enrich

    async def tracked(*a, **kw):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.1)
        try:
            return await original(*a, **kw)
        finally:
            active -= 1

    monkeypatch.setattr(services.enricher, "enrich", tracked)
    for i in range(3):
        await send(api, event(f"c{i}", order_id="same-order"))
    workers = [Worker(services) for _ in range(3)]

    async def loop(w):
        for _ in range(200):
            await services.queue.promote_due()
            if not await w.run_once(0):
                if await services.redis.zcard("queue:delayed") == 0 and await services.redis.llen("queue:processing") == 0:
                    return
                await asyncio.sleep(0.02)

    await asyncio.gather(*[loop(w) for w in workers])
    assert peak == 1
    for i in range(3):
        assert await services.idempotency.state("acme", "fedex", f"c{i}") == "done"


async def test_crashed_worker_jobs_are_recovered(api, worker, services):
    await send(api, event("crash"))
    await services.queue.reserve(0)                      # worker takes the job then "dies"
    assert (await services.queue.depths()) == {"ready": 0, "processing": 1, "delayed": 0, "dlq": 0}
    assert await services.queue.recover_processing() == 1
    await drain(worker)
    assert await services.idempotency.state("acme", "fedex", "crash") == "done"


async def test_corrupt_job_goes_to_dlq_without_crashing(worker, services):
    await services.redis.lpush("queue:ready", "{{{not json")
    await drain(worker)
    assert (await services.queue.depths())["dlq"] == 1


async def test_tenants_use_their_own_upstream_config(api, worker, services):
    await api.post("/webhooks/globex/fedex", **signed(event("g1", "ord_g"), secret="whsec_globex_fedex"))
    await drain(worker)
    assert (await api.get("/admin/orders/globex/ord_g", headers=ADMIN)).status_code == 200
    assert (await api.get("/admin/orders/acme/ord_g", headers=ADMIN)).status_code == 404
    assert await services.redis.exists("token:globex:erp") == 1
    assert await services.redis.exists("token:acme:erp") == 0
