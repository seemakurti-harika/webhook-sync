"""Configuration: env vars for runtime knobs, a JSON file for tenants."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class UpstreamConfig:
    base_url: str
    token_url: str
    client_id: str
    client_secret: str
    rate_capacity: float = 10  # token-bucket burst size
    rate_per_sec: float = 10   # sustained refill rate (vendor's documented cap)


@dataclass(frozen=True)
class TenantConfig:
    tenant_id: str
    webhook_secrets: dict[str, str]          # vendor name -> HMAC secret
    upstreams: dict[str, UpstreamConfig]     # "logistics" / "erp" -> OAuth + rate cap


@dataclass(frozen=True)
class Settings:
    tenants: dict[str, TenantConfig] = field(default_factory=dict)
    redis_url: str = "redis://localhost:6379/0"
    admin_api_key: str = ""
    signature_tolerance_s: int = 300
    max_body_bytes: int = 1_000_000
    idempotency_ttl_s: int = 7 * 24 * 3600
    lock_ttl_s: float = 30.0
    max_attempts: int = 5
    backoff_base_s: float = 1.0
    backoff_cap_s: float = 60.0
    token_skew_s: float = 30.0
    max_rate_wait_s: float = 5.0
    http_timeout_s: float = 10.0
    worker_concurrency: int = 4
    embedded_worker: bool = False      # run worker loops inside the API process (single-service deploys)
    mount_mock_vendor: bool = False    # serve the mock vendor under /mock (demo deploys)

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        tenants = load_tenants(
            Path(env("TENANTS_FILE", "config/tenants.json")),
            mock_url=env("MOCK_VENDOR_URL", "http://localhost:9000"),
        )
        return cls(
            tenants=tenants,
            redis_url=env("REDIS_URL", "redis://localhost:6379/0"),
            admin_api_key=env("ADMIN_API_KEY", ""),
            signature_tolerance_s=int(env("SIGNATURE_TOLERANCE_S", "300")),
            max_attempts=int(env("MAX_ATTEMPTS", "5")),
            backoff_base_s=float(env("BACKOFF_BASE_S", "1.0")),
            backoff_cap_s=float(env("BACKOFF_CAP_S", "60.0")),
            worker_concurrency=int(env("WORKER_CONCURRENCY", "4")),
            embedded_worker=env("EMBEDDED_WORKER", "0") == "1",
            mount_mock_vendor=env("MOUNT_MOCK_VENDOR", "0") == "1",
        )


def load_tenants(path: Path, mock_url: str = "") -> dict[str, TenantConfig]:
    raw = path.read_text().replace("{MOCK_URL}", mock_url.rstrip("/"))
    data = json.loads(raw)["tenants"]
    out: dict[str, TenantConfig] = {}
    for tenant_id, t in data.items():
        out[tenant_id] = TenantConfig(
            tenant_id=tenant_id,
            webhook_secrets=dict(t["webhook_secrets"]),
            upstreams={name: UpstreamConfig(**u) for name, u in t["upstreams"].items()},
        )
    return out
