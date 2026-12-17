# Multi-Tenant Supplier & Logistics Webhook Sync Service

Ingests signed webhooks from 3PL / payment / supplier vendors, acknowledges them fast, and processes them asynchronously: **dedupe → lock → enrich (tracking + stock, in parallel) → store**, with OAuth2 token management, shared rate limiting, exponential-backoff retries and a dead-letter queue.

Python 3.12 · FastAPI · Redis · httpx · pytest (61 tests; no Docker or network needed to run them).

## Architecture

```text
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
- **Per-order mutual exclusion.** Events for one order are serialized by a distributed lock; a busy lock re-schedules the job without consuming a retry attempt.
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
python scripts/send_webhook.py --event-id evt_2 --xml             # XML payload
python scripts/send_webhook.py --event-id evt_3 --bad-signature   # 401

curl -H 'x-admin-key: change-me' localhost:8000/admin/orders/acme/ord_1001
```

Default demo secrets are in `config/tenants.json` (`whsec_<tenant>_<vendor>`).

### Failure demos

```bash
# vendor outage -> retries -> DLQ -> replay
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"fail_next": 100, "fail_status": 503}'
python scripts/send_webhook.py --event-id evt_dlq
curl -H 'x-admin-key: change-me' localhost:8000/admin/dlq
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"fail_next": 0}'
curl -XPOST -H 'x-admin-key: change-me' localhost:8000/admin/dlq/<job_id>/replay

# vendor 429s with Retry-After, and early token revocation (401 -> refresh)
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"rate_limit_next": 2, "retry_after": 3}'
curl -XPOST localhost:9000/_control -H 'content-type: application/json' -d '{"revoke_tokens": true}'
```

## Run locally without Docker

```bash
python -m venv .venv
source .venv/bin/activate

pip install -r requirements-dev.txt

redis-server &
# Or: docker run -p 6379:6379 redis:7

export MOCK_VENDOR_URL=http://localhost:9000
export ADMIN_API_KEY=admin-key

uvicorn mock_vendor.app:app --port 9000 &
uvicorn app.main:create_app --factory --port 8000 &

python -m app.worker
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest -v
```

Tests use `fakeredis` and an in-process ASGI mock vendor; no Redis, Docker or network is needed.

61 tests cover: valid / tampered / wrong-secret / stale / malformed signatures; JSON + XML parsing, XXE and path-injection rejection; tenant isolation; replay and 10-way concurrent-duplicate dedupe; lock exclusivity, expiry and stale-release safety; token caching, proactive refresh, 401 refresh, single-flight under concurrency; token-bucket throttling; 429 `Retry-After` handling; 5xx retry → success; retries exhausted → DLQ → replay → success; permanent error → immediate DLQ; exactly-once processing; same-order serialization across 3 workers; crash recovery; corrupt-job handling.

The service was also smoke-tested end to end against a real Redis 7.

## Deploying a public URL (Render)

The application is deployed on Render using one Docker web service and a Render Key Value Redis instance. The API, embedded worker and mock vendor run within the same web service.

### Live deployment

| Resource | URL |
|---|---|
| Live API | https://webhook-sync.onrender.com |
| Swagger API documentation | https://webhook-sync.onrender.com/docs |
| Health check | https://webhook-sync.onrender.com/healthz |
| Mock vendor base path | https://webhook-sync.onrender.com/mock |

### Render service configuration

| Setting | Value |
|---|---|
| GitHub repository | `seemakurti-harika/webhook-sync` |
| Branch | `main` |
| Runtime | Docker |
| Region | Oregon |
| Root Directory | Blank (repository root) |
| Dockerfile Path | `./Dockerfile` |
| Docker Build Context Directory | `.` |

### Environment variables

Configure these under the Render web service's Environment settings.

| Variable | Value |
|---|---|
| `REDIS_URL` | Internal Redis URL from the Render Key Value instance |
| `EMBEDDED_WORKER` | `1` |
| `MOUNT_MOCK_VENDOR` | `1` |
| `MOCK_VENDOR_URL` | `http://127.0.0.1:10000/mock` |
| `ADMIN_API_KEY` | Long, randomly generated secret |

Keep `ADMIN_API_KEY` private. Never commit it to GitHub or share it in screenshots.

The mock vendor is mounted in the same application process, so the worker uses the local application address to reach it.

### Start command

The Dockerfile starts the application using:

```bash
uvicorn app.main:create_app --factory --host 0.0.0.0 --port $PORT
```

### Deployment verification

The deployed application was smoke-tested end to end:

- Health check returned HTTP 200.
- Webhook submission returned HTTP 202 (accepted).
- OAuth2 mock token authentication succeeded.
- Background worker processed the webhook.
- Tracking and inventory information were retrieved.
- Order information was successfully stored and retrieved.
- Dead-letter queue was empty after successful processing.

Example order lookup:

```http
GET /admin/orders/acme/ord_1001
```

Admin endpoints require the `x-admin-key` header containing the configured `ADMIN_API_KEY`.

### Submit a test webhook

```bash
python scripts/send_webhook.py --url https://webhook-sync.onrender.com --tenant acme --vendor fedex --event-id live_test_1
```

Expected response:

```json
{
  "status": "accepted",
  "job_id": "<generated-job-id>"
}
```

The free Render service may take some time to wake up after inactivity.

Replace demo secrets in `config/tenants.json` before exposing the service to real vendor traffic.

## Configuration

The application supports the following environment variables:

- `REDIS_URL`
- `TENANTS_FILE`
- `ADMIN_API_KEY`
- `SIGNATURE_TOLERANCE_S` (300)
- `MAX_ATTEMPTS` (5)
- `BACKOFF_BASE_S` (1)
- `BACKOFF_CAP_S` (60)
- `WORKER_CONCURRENCY` (4)
- `EMBEDDED_WORKER`
- `MOUNT_MOCK_VENDOR`
- `MOCK_VENDOR_URL`

## Known limitations / production hardening

- **Lock safety:** Single-node Redis lock with a 30 s TTL. A worker stalled past the TTL could overlap with another; the worker-level `done` check and idempotent writes bound the damage, but strict guarantees need fencing tokens (or Redlock / Postgres advisory locks).
- **Storage:** Results live in Redis hashes for simplicity; production would write to Postgres. Enable Redis AOF (as in the compose file) for durability.
- **Secrets:** Webhook secrets and OAuth credentials sit in a JSON file and cached tokens are plaintext in Redis; use a secrets manager and encryption at rest in production. Secret rotation (accepting two secrets at once) is not implemented.
- **Ordering:** Events for an order are serialized but not ordered by vendor timestamp, so a late-arriving older event can overwrite newer state.
- **Retry-After:** Supports the seconds form only (HTTP-date falls back to backoff).
- **Admin authentication:** Admin endpoints use a static API key; add real authentication/authorization and metrics (Prometheus) for production.
