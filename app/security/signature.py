"""HMAC-SHA256 webhook signatures (Stripe-style: signs "<timestamp>.<raw body>").

Binding the timestamp into the MAC plus a tolerance window stops an attacker from
replaying a captured (body, signature) pair later. Comparison is constant-time.
"""
from __future__ import annotations

import hashlib
import hmac
import time

from app.errors import SignatureError

PREFIX = "sha256="


def compute_signature(secret: str, timestamp: str, body: bytes) -> str:
    mac = hmac.new(secret.encode("utf-8"), timestamp.encode("ascii") + b"." + body, hashlib.sha256)
    return PREFIX + mac.hexdigest()


def verify_signature(*, secret: str, timestamp: str | None, signature: str | None,
                     body: bytes, tolerance_s: float, now: float | None = None) -> None:
    if not timestamp or not signature:
        raise SignatureError("missing signature headers")
    if not (timestamp.isascii() and timestamp.isdigit()):
        raise SignatureError("malformed timestamp")
    current = time.time() if now is None else now
    if abs(current - int(timestamp)) > tolerance_s:
        raise SignatureError("timestamp outside tolerance window")
    expected = compute_signature(secret, timestamp, body)
    if not hmac.compare_digest(expected.encode(), signature.encode()):
        raise SignatureError("signature mismatch")
