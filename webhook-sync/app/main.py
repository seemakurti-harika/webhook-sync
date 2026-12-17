"""FastAPI application factory.  Run: uvicorn app.main:create_app --factory"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from redis.asyncio import Redis

from app.api import router
from app.config import Settings
from app.services import Services, build_services
from app.worker import run_worker_loop


def create_app(services: Services | None = None, settings: Settings | None = None) -> FastAPI:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = settings or (services.settings if services else Settings.from_env())

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned = services is None
        if owned:
            redis = Redis.from_url(cfg.redis_url, decode_responses=True)
            http = httpx.AsyncClient(timeout=cfg.http_timeout_s)
            app.state.services = build_services(cfg, redis, http)
        svc: Services = app.state.services
        stop, tasks = asyncio.Event(), []
        if cfg.embedded_worker:                      # single-service deployments (Render/Fly free tier)
            await svc.queue.recover_processing()
            tasks = [asyncio.create_task(run_worker_loop(svc, stop)) for _ in range(cfg.worker_concurrency)]
        yield
        stop.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if owned:
            await svc.http.aclose()
            await svc.redis.aclose()

    app = FastAPI(title="Multi-tenant Supplier & Logistics Webhook Sync", version="1.0.0", lifespan=lifespan)
    if services is not None:
        app.state.services = services
    app.include_router(router)
    if cfg.mount_mock_vendor:
        from mock_vendor.app import create_mock_app
        app.mount("/mock", create_mock_app())
    return app
