"""Fake 3PL / ERP vendor with OAuth2 and controllable failure modes (for tests and demos).

POST /_control {"fail_next": 3, "fail_status": 500}   next N API calls fail with that status
POST /_control {"rate_limit_next": 1, "retry_after": 0.2}   next N API calls get 429
POST /_control {"revoke_tokens": true}                invalidate every issued token (-> 401)
POST /_control {"token_ttl": 2}                       lifetime of newly issued tokens (s)
GET  /_stats                                          counters (token_requests, api_requests)
"""
from __future__ import annotations

import base64
import os
import secrets
import time

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from urllib.parse import parse_qs


class MockState:
    def __init__(self) -> None:
        self.client_id = os.getenv("MOCK_CLIENT_ID", "demo-client")
        self.client_secret = os.getenv("MOCK_CLIENT_SECRET", "demo-secret")
        self.reset()

    def reset(self) -> None:
        self.token_ttl = 3600.0
        self.tokens: dict[str, float] = {}
        self.fail_next, self.fail_status = 0, 500
        self.rate_limit_next, self.retry_after = 0, 1.0
        self.token_requests = 0
        self.api_requests = 0


def create_mock_app() -> FastAPI:
    app = FastAPI(title="Mock vendor")
    st = MockState()
    app.state.mock = st

    @app.post("/oauth/token")
    async def token(request: Request):
        st.token_requests += 1
        header = request.headers.get("authorization", "")
        cid = sec = ""
        if header.startswith("Basic "):
            cid, _, sec = base64.b64decode(header[6:]).decode().partition(":")
        form = parse_qs((await request.body()).decode())
        if form.get("grant_type") != ["client_credentials"] or (cid, sec) != (st.client_id, st.client_secret):
            return JSONResponse({"error": "invalid_client"}, status_code=401)
        tok = secrets.token_urlsafe(24)
        st.tokens[tok] = time.time() + st.token_ttl
        return {"access_token": tok, "token_type": "Bearer", "expires_in": st.token_ttl}

    def guard(request: Request) -> JSONResponse | None:
        st.api_requests += 1
        bearer = request.headers.get("authorization", "").removeprefix("Bearer ")
        if st.tokens.get(bearer, 0) <= time.time():
            return JSONResponse({"error": "invalid_token"}, status_code=401)
        if st.rate_limit_next > 0:
            st.rate_limit_next -= 1
            return JSONResponse({"error": "rate_limited"}, status_code=429,
                                headers={"Retry-After": str(st.retry_after)})
        if st.fail_next > 0:
            st.fail_next -= 1
            return JSONResponse({"error": "simulated failure"}, status_code=st.fail_status)
        return None

    @app.get("/tracking/{shipment_id}")
    async def tracking(shipment_id: str, request: Request, carrier: str = "fedex"):
        if (resp := guard(request)) is not None:
            return resp
        if shipment_id.startswith("missing"):
            raise HTTPException(status_code=404, detail="unknown shipment")
        return {"shipment_id": shipment_id, "carrier": carrier, "status": "IN_TRANSIT",
                "last_location": "MEMPHIS, TN", "eta": "2026-12-24"}

    @app.get("/inventory/{sku}")
    async def inventory(sku: str, request: Request):
        if (resp := guard(request)) is not None:
            return resp
        if sku.startswith("missing"):
            raise HTTPException(status_code=404, detail="unknown sku")
        return {"sku": sku, "warehouse": "WH-1", "available": sum(map(ord, sku)) % 500}

    @app.post("/_control")
    async def control(request: Request):
        body = await request.json()
        if body.pop("revoke_tokens", False):
            st.tokens.clear()
        for key, value in body.items():
            if key in {"fail_next", "fail_status", "rate_limit_next", "retry_after", "token_ttl"}:
                setattr(st, key, value)
        return {"ok": True}

    @app.post("/_reset")
    async def reset():
        st.reset()
        return {"ok": True}

    @app.get("/_stats")
    async def stats():
        return {"token_requests": st.token_requests, "api_requests": st.api_requests}

    return app


app = create_mock_app()
