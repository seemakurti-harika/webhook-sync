#!/usr/bin/env python3
"""Send a correctly signed demo webhook.

  python scripts/send_webhook.py --tenant acme --vendor fedex --event-id evt_1
  python scripts/send_webhook.py --xml --event-id evt_2 --url https://your-app.onrender.com
  python scripts/send_webhook.py --event-id evt_3 --bad-signature      # expect 401
"""
import argparse
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app.security.signature import compute_signature  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8000")
p.add_argument("--tenant", default="acme")
p.add_argument("--vendor", default="fedex")
p.add_argument("--secret", default=None, help="defaults to whsec_<tenant>_<vendor>")
p.add_argument("--event-id", required=True)
p.add_argument("--order-id", default="ord_1001")
p.add_argument("--sku", default="SKU-RED-42")
p.add_argument("--shipment-id", default="1Z999AA10123456784")
p.add_argument("--xml", action="store_true")
p.add_argument("--bad-signature", action="store_true")
a = p.parse_args()

secret = a.secret or f"whsec_{a.tenant}_{a.vendor}"
if a.xml:
    body = (f'<event id="{a.event_id}" type="shipment.updated"><order_id>{a.order_id}</order_id>'
            f"<sku>{a.sku}</sku><shipment_id>{a.shipment_id}</shipment_id><carrier>fedex</carrier></event>").encode()
    ctype = "application/xml"
else:
    import json
    body = json.dumps({"id": a.event_id, "type": "shipment.updated",
                       "data": {"order_id": a.order_id, "sku": a.sku,
                                "shipment_id": a.shipment_id, "carrier": "fedex"}}).encode()
    ctype = "application/json"

ts = str(int(time.time()))
sig = compute_signature("wrong-secret" if a.bad_signature else secret, ts, body)
r = httpx.post(f"{a.url}/webhooks/{a.tenant}/{a.vendor}", content=body,
               headers={"content-type": ctype, "x-webhook-timestamp": ts, "x-webhook-signature": sig})
print(r.status_code, r.text)
