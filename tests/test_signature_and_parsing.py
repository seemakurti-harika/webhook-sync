import time

import pytest

from app.errors import PayloadError, SignatureError
from app.parsing.events import parse_event
from app.security.signature import compute_signature, verify_signature

BODY = b'{"a":1}'


def check(**kw):
    args = dict(secret="s", timestamp=str(int(time.time())), body=BODY, tolerance_s=300)
    args.update(kw)
    if "signature" not in args:
        args["signature"] = compute_signature(args["secret"], args["timestamp"], args["body"])
    verify_signature(**args)


def test_valid_signature_passes():
    check()


def test_wrong_secret_rejected():
    ts = str(int(time.time()))
    with pytest.raises(SignatureError):
        check(timestamp=ts, signature=compute_signature("other", ts, BODY))


def test_tampered_body_rejected():
    ts = str(int(time.time()))
    sig = compute_signature("s", ts, BODY)
    with pytest.raises(SignatureError):
        check(timestamp=ts, signature=sig, body=b'{"a":2}')


def test_stale_timestamp_rejected():
    ts = str(int(time.time()) - 1000)
    with pytest.raises(SignatureError, match="tolerance"):
        check(timestamp=ts)


@pytest.mark.parametrize("ts,sig", [(None, "x"), ("123", None), ("abc", "x"), ("١٢٣", "x")])
def test_missing_or_malformed_headers_rejected(ts, sig):
    with pytest.raises(SignatureError):
        verify_signature(secret="s", timestamp=ts, signature=sig, body=BODY, tolerance_s=10**9)


def test_non_ascii_signature_does_not_crash():
    ts = str(int(time.time()))
    with pytest.raises(SignatureError):
        check(timestamp=ts, signature="sha256=é")


def test_json_event():
    e = parse_event("application/json", b'{"id":"e1","type":"order.created","data":{"order_id":"o1","sku":"S1"}}')
    assert (e.event_id, e.order_id, e.sku, e.shipment_id) == ("e1", "o1", "S1", None)


def test_xml_event():
    xml = b'<event id="e2" type="shipment.updated"><order_id>o2</order_id><shipment_id>SH-9</shipment_id><carrier>fedex</carrier></event>'
    e = parse_event("application/xml", xml)
    assert (e.event_id, e.shipment_id, e.carrier) == ("e2", "SH-9", "fedex")


def test_content_type_sniffing():
    assert parse_event(None, b'<event id="e" type="t"><order_id>o</order_id><sku>s</sku></event>').order_id == "o"


@pytest.mark.parametrize("body", [
    b"not json", b"[]", b'{"id":"e","type":"t","data":{}}',
    b'{"id":"e","type":"t","data":{"order_id":"o"}}',                      # no sku/shipment
    b'{"id":"e","type":"t","data":{"order_id":"o","sku":"../../etc/passwd"}}',  # path injection
    b'{"id":"e","type":"t","data":{"order_id":"o","sku":["x"]}}',
])
def test_invalid_json_rejected(body):
    with pytest.raises(PayloadError):
        parse_event("application/json", body)


def test_xxe_and_dtd_rejected():
    evil = (b'<?xml version="1.0"?><!DOCTYPE e [<!ENTITY x SYSTEM "file:///etc/passwd">]>'
            b'<event id="e" type="t"><order_id>&x;</order_id><sku>s</sku></event>')
    with pytest.raises(PayloadError):
        parse_event("application/xml", evil)


def test_malformed_xml_rejected():
    with pytest.raises(PayloadError):
        parse_event("application/xml", b"<event")
