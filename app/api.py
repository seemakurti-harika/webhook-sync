"""HTTP endpoints: webhook ingestion + a small admin surface."""
from __future__ import annotations

import hmac
import json
import time

from fastapi import APIRouter, Depends, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from app.errors import PayloadError, SignatureError
from app.jobqueue import make_job
from app.parsing.events import parse_event
from app.security.signature import verify_signature
from app.services import Services

router = APIRouter()


def svc(request: Request) -> Services:
    return request.app.state.services


async def require_admin(request: Request, x_admin_key: str | None = Header(default=None)) -> None:
    expected = svc(request).settings.admin_api_key
    if not expected or not x_admin_key or not hmac.compare_digest(expected.encode(), x_admin_key.encode()):
        raise HTTPException(status_code=401, detail="admin key required")


@router.get("/healthz")
async def healthz(request: Request):
    try:
        await svc(request).redis.ping()
    except Exception:                                # noqa: BLE001
        raise HTTPException(status_code=503, detail="redis unavailable")
    return {"status": "ok"}


@router.post("/webhooks/{tenant_id}/{vendor}")
async def receive_webhook(tenant_id: str, vendor: str, request: Request):
    """verify signature -> parse -> dedupe -> enqueue -> ack fast (vendors retry on slow/5xx)."""
    s = svc(request)
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > s.settings.max_body_bytes:
        raise HTTPException(status_code=413, detail="payload too large")
    body = await request.body()
    if len(body) > s.settings.max_body_bytes:
        raise HTTPException(status_code=413, detail="payload too large")

    tenant = s.settings.tenants.get(tenant_id)
    secret = tenant.webhook_secrets.get(vendor) if tenant else None
    if secret is None:                               # same 401 as a bad signature: no tenant enumeration
        raise HTTPException(status_code=401, detail="invalid signature")
    try:
        verify_signature(secret=secret,
                         timestamp=request.headers.get("x-webhook-timestamp"),
                         signature=request.headers.get("x-webhook-signature"),
                         body=body, tolerance_s=s.settings.signature_tolerance_s)
    except SignatureError:
        raise HTTPException(status_code=401, detail="invalid signature")

    try:
        event = parse_event(request.headers.get("content-type"), body)
    except PayloadError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if not await s.idempotency.claim(tenant_id, vendor, event.event_id):
        return JSONResponse({"status": "duplicate", "event_id": event.event_id}, status_code=200)

    job = make_job(tenant_id, vendor, event.to_dict(), time.time())
    try:
        await s.queue.enqueue(job)
    except Exception:                                # noqa: BLE001
        await s.idempotency.release(tenant_id, vendor, event.event_id)   # let the vendor retry
        raise HTTPException(status_code=503, detail="queue unavailable")
    return JSONResponse({"status": "accepted", "job_id": job["job_id"]}, status_code=202)


@router.get("/admin/stats", dependencies=[Depends(require_admin)])
async def stats(request: Request):
    return await svc(request).queue.depths()


@router.get("/admin/dlq", dependencies=[Depends(require_admin)])
async def dlq(request: Request):
    return await svc(request).queue.dlq_list()


@router.post("/admin/dlq/{job_id}/replay", dependencies=[Depends(require_admin)])
async def dlq_replay(job_id: str, request: Request):
    s = svc(request)
    job = await s.queue.dlq_replay(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="no such DLQ job")
    await s.idempotency.mark(job["tenant"], job["vendor"], job["event"]["event_id"], "received")
    return {"status": "requeued", "job_id": job_id}


@router.get("/admin/orders/{tenant_id}/{order_id}", dependencies=[Depends(require_admin)])
async def get_order(tenant_id: str, order_id: str, request: Request):
    data = await svc(request).redis.hgetall(f"order:{tenant_id}:{order_id}")
    if not data:
        raise HTTPException(status_code=404, detail="order not found")
    for field in ("tracking", "inventory"):
        data[field] = json.loads(data[field])
    return data
