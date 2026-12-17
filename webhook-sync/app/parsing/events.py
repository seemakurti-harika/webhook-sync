"""Parse JSON or XML webhook bodies into one normalized WebhookEvent.

Identifiers end up in upstream URL paths and Redis keys, so they are validated against a
strict allow-list pattern (prevents path/key injection). XML is parsed with defusedxml
with DTDs/entities forbidden (prevents XXE and billion-laughs).
"""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from typing import Any

from defusedxml import ElementTree as SafeET
from defusedxml.common import DefusedXmlException
from xml.etree.ElementTree import ParseError

from app.errors import PayloadError

_ID_RE = re.compile(r"^[A-Za-z0-9._:\-]{1,128}$")


@dataclass(frozen=True)
class WebhookEvent:
    event_id: str
    event_type: str
    order_id: str
    sku: str | None = None
    shipment_id: str | None = None
    carrier: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "WebhookEvent":
        return cls(**d)


def _ident(value: Any, name: str, required: bool = False) -> str | None:
    if value is None or value == "":
        if required:
            raise PayloadError(f"missing required field: {name}")
        return None
    if not isinstance(value, str) or not _ID_RE.match(value):
        raise PayloadError(f"invalid value for {name}")
    return value


def _build(event_id: Any, event_type: Any, data: dict[str, Any]) -> WebhookEvent:
    event = WebhookEvent(
        event_id=_ident(event_id, "id", required=True),          # type: ignore[arg-type]
        event_type=_ident(event_type, "type", required=True),    # type: ignore[arg-type]
        order_id=_ident(data.get("order_id"), "order_id", required=True),  # type: ignore[arg-type]
        sku=_ident(data.get("sku"), "sku"),
        shipment_id=_ident(data.get("shipment_id"), "shipment_id"),
        carrier=_ident(data.get("carrier"), "carrier"),
    )
    if not event.sku and not event.shipment_id:
        raise PayloadError("event needs at least one of sku / shipment_id")
    return event


def parse_json(body: bytes) -> WebhookEvent:
    try:
        raw = json.loads(body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise PayloadError("invalid JSON") from exc
    if not isinstance(raw, dict) or not isinstance(raw.get("data"), dict):
        raise PayloadError("JSON payload must be an object with a 'data' object")
    return _build(raw.get("id"), raw.get("type"), raw["data"])


def parse_xml(body: bytes) -> WebhookEvent:
    try:
        root = SafeET.fromstring(body, forbid_dtd=True)
    except (ParseError, DefusedXmlException, ValueError) as exc:
        raise PayloadError("invalid or unsafe XML") from exc
    if root.tag != "event":
        raise PayloadError("XML root element must be <event>")
    data = {child.tag: (child.text or "").strip() for child in root}
    return _build(root.get("id"), root.get("type"), data)


def parse_event(content_type: str | None, body: bytes) -> WebhookEvent:
    ct = (content_type or "").lower()
    if "xml" in ct:
        return parse_xml(body)
    if "json" in ct:
        return parse_json(body)
    stripped = body.lstrip()[:1]
    if stripped == b"<":
        return parse_xml(body)
    if stripped in (b"{",):
        return parse_json(body)
    raise PayloadError("unsupported content type")
