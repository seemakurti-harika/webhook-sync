# Multi-Tenant Supplier & Logistics Webhook Sync Service

Ingests signed webhooks from 3PL / payment / supplier vendors, acknowledges them fast, and
processes them asynchronously: **dedupe → lock → enrich (tracking + stock, in parallel) → store**,
with OAuth2 token management, shared rate limiting, exponential-backoff retries and a dead-letter queue.

Python 3.12 · FastAPI · Redis · httpx · pytest (61 tests; no Docker or network needed to run them).

## Architecture

```
 vendor ──POST /webhooks/{tenant}/{vendor}──▶ API (FastAPI)
                                               │ 1 body size limit
                                               │ 2 HMAC-SHA256 verify (timestamp + body, constant-time, 5 min window)
                                               │ 3 parse JSON | XML (strict IDs, XXE-safe)
                                               │ 4 idempotency claim  SET NX  (duplicate → 200 "duplicate")
                                               │ 5 enqueue, return 202
                                               ▼
                                  Redis ── queue:ready ──BLMOVE──▶ queue:processing
                                                                        │
                                   Worker(s) ◀──────────────────────────┘
                                     │ lock order:{tenant}:{order}   (SET NX PX + token)
                                     │ asyncio.gather(
                                     │    logistics /tracking/{id},  erp /inventory/{sku} )
                                     │      each call: token bucket → OAuth token → GET
                                     │                 401 → refresh once · 429 → shared block + Retry-After
                                     │ store order:{tenant}:{order} · mark idem=done
                                     ▼
                  success: ack │ retryable: queue:delayed (backoff + jitter) │ permanent / exhausted: DLQ hash
```

| Module | Responsibility |
|---|---|
| `app/security/signature.py` | HMAC-SHA256 over `"<timestamp>.<raw body>"`, replay window, `compare_digest` |
| `app/parsing/events.py` | JSON/XML → `WebhookEvent`; allow-list IDs; `defusedxml` (no DTD/entities) |
| `app/idempotency.py` | `idem:{tenant}:{vendor}:{event}` states `received → done / dead` |
| `app/locks.py` | Distributed lock, unique token, Lua compare-and-delete release |
| `app/jobqueue.py` | Reliable queue (ready / processing / delayed / DLQ), atomic state moves |
| `app/vendors/tokens.py` | OAuth2 client-credentials cache, proactive + reactive refresh, single-flight |
| `app/vendors/ratelimit.py` | Redis token bucket (Lua), 429 `Retry-After` shared block |
| `app/vendors/client.py` | Authenticated GET, maps HTTP status → retryable / permanent errors |
| `app/enrichment.py` | Parallel tracking + inventory fetch, partial-failure policy |
| `app/worker.py` | Consumer, retry/DLQ policy, crash recovery |
| `mock_vendor/` | Fake vendor with OAuth + failure injection (used by tests and demos) |

### Key design decisions
- **Ack fast, work later.** The API only verifies, parses, dedupes and enqueues; vendors never wait on upstream calls.
- **Two idempotency layers.** Ingest-time `SET NX` stops replays and concurrent duplicate deliveries (tested: 10 parallel posts → 1 job). A worker-time `done` check under the order lock makes even a *double-delivered job* (e.g. crash recovery) apply once.
- **Per-order mutual exclusion.** Events for one order are serialized by a distributed lock; a busy lock re-schedules the job *without* consuming a retry attempt.
- **At-least-once queue.** A job leaves `processing` in the same `MULTI/EXEC` that records its next state, so a crash can't lose it; `recover_processing()` re-queues leftovers on startup.
- **Retry policy.** `delay = min(cap, base·2^attempt) · jitter[0.5, 1]`, never shorter than a vendor's `Retry-After`; default 5 attempts, then DLQ. Permanent errors (bad credentials, other 4xx, unknown tenant) skip retries. Unexpected exceptions are retried then DLQ'd (poison-pill safe). A vendor 404 is *data* (`found: false`), not a failure.
- **Shared quota enforcement.** The token bucket lives in Redis, so N workers share one budget per `(tenant, upstream)`. A 429 sets a Redis block so *all* workers pause. If the needed wait exceeds `max_rate_wait_s`, the job is rescheduled instead of occupying a worker.
- **Token lifecycle.** Proactive refresh 30 s before expiry; on a 401 the rejected token is passed back so concurrent callers refresh **once**; an in-process lock plus a Redis lock give single-flight across processes.
- **Multi-tenancy.** Per-tenant webhook secrets, OAuth credentials and rate caps (`config/tenants.json`); every Redis key is tenant-namespaced; unknown tenant/vendor returns the same 401 as a bad signature (no enumeration).

## Quick start (Docker)

```bash
docker compose up --build
# API http://localhost:8000 (docs at /docs)   mock vendor http://localhost:9000
pip install httpx
python scripts/send_webhook.py --event-id evt_1                  # 202 accepted
python scripts/send_webhook.py --event-id evt_1                  # 200 duplicate
python scripts/send_webhook.py --event-id evt_2 --xml            # XML payload
python scripts/send_webhook.py --event-id evt_3 --bad-signature  # 401
curl -H 'x-admin-key: change-me' localhost:8000/admin/orders/acme/ord_1001
```
Default demo secrets are in `config/tenants.json` (`whsec_<tenant>_<vendor>`).

### Failure demos
```bash
# vendor outage -> retries -> DLQ -> replay
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"fail_next": 100, "fail_status": 503}'
python scripts/send_webhook.py --event-id evt_dlq
curl -H 'x-admin-key: change-me' localhost:8000/admin/dlq                 # after the retries
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"fail_next": 0}'
curl -XPOST -H 'x-admin-key: change-me' localhost:8000/admin/dlq/<job_id>/replay

# vendor 429s with Retry-After, and early token revocation (401 -> refresh)
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"rate_limit_next": 2, "retry_after": 3}'
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"revoke_tokens": true}'
```

## Run locally without Docker
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
redis-server &                                   # or: docker run -p 6379:6379 redis:7
export MOCK_VENDOR_URL=http://localhost:9000 ADMIN_API_KEY=admin-key
uvicorn mock_vendor.app:app --port 9000 &
uvicorn app.main:create_app --factory --port 8000 &
python -m app.worker
```

## Tests
```bash
pip install -r requirements-dev.txt
pytest -v        # fakeredis + in-process ASGI mock vendor: no Redis, Docker or network needed
```
61 tests cover: valid / tampered / wrong-secret / stale / malformed signatures; JSON + XML parsing, XXE and path-injection rejection; tenant isolation; replay and 10-way concurrent-duplicate dedupe; lock exclusivity, expiry and stale-release safety; token caching, proactive refresh, 401 refresh, single-flight under concurrency; token-bucket throttling; 429 `Retry-After` handling; 5xx retry → success; retries exhausted → DLQ → replay → success; permanent error → immediate DLQ; exactly-once processing; same-order serialization across 3 workers; crash recovery; corrupt-job handling. The service was also smoke-tested end to end against a real Redis 7.

## Deploying a public URL (single service)
The API can run the worker loops and serve the mock vendor itself, so one web service + one Redis is enough (Render, Fly.io, Railway; Upstash or Render Key-Value for Redis).

| Env var | Value |
|---|---|
| `REDIS_URL` | your Redis URL (`rediss://...` for TLS) |
| `EMBEDDED_WORKER` | `1` |
| `MOUNT_MOCK_VENDOR` | `1` (demo vendor served at `/mock`) |
| `MOCK_VENDOR_URL` | `https://<your-app-host>/mock` |
| `ADMIN_API_KEY` | long random string |

Start command: `uvicorn app.main:create_app --factory --host 0.0.0.0 --port $PORT` (the `Dockerfile` already does this). Then:
`python scripts/send_webhook.py --url https://<host> --event-id live_1`.
Replace the demo secrets in `config/tenants.json` before exposing anything real.

## Configuration
`REDIS_URL`, `TENANTS_FILE`, `ADMIN_API_KEY`, `SIGNATURE_TOLERANCE_S` (300), `MAX_ATTEMPTS` (5), `BACKOFF_BASE_S` (1), `BACKOFF_CAP_S` (60), `WORKER_CONCURRENCY` (4), `EMBEDDED_WORKER`, `MOUNT_MOCK_VENDOR`, `MOCK_VENDOR_URL`.

## Known limitations / production hardening
- **Lock safety:** single-node Redis lock with a 30 s TTL. A worker stalled past the TTL could overlap with another; the worker-level `done` check and idempotent writes bound the damage, but strict guarantees need fencing tokens (or Redlock / Postgres advisory locks).
- **Storage:** results live in Redis hashes for simplicity; production would write to Postgres. Enable Redis AOF (as in the compose file) for durability.
- **Secrets:** webhook secrets and OAuth credentials sit in a JSON file and cached tokens are plaintext in Redis; use a secrets manager and encryption at rest in production. Secret rotation (accepting two secrets at once) is not implemented.
- **Ordering:** events for an order are serialized but not ordered by vendor timestamp, so a late-arriving older event can overwrite newer state.
- **Retry-After** supports the seconds form only (HTTP-date falls back to backoff).
- Admin endpoints use a static API key; add real authn/z and metrics (Prometheus) for production.
