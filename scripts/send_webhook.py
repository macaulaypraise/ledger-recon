"""Send one correctly signed webhook to a running server (manual poking / demo video).

    python -m scripts.send_webhook paystack-charge  REF 150000
    python -m scripts.send_webhook paystack-refund  REF 50000
    python -m scripts.send_webhook paystack-transfer transfer.failed PO_REF 100000
    python -m scripts.send_webhook flutterwave-charge REF 150000
    python -m scripts.send_webhook paystack-charge REF 150000 --times 3   # duplicate deliveries

Secrets come from the same env vars the server uses (PAYSTACK_WEBHOOK_SECRETS, FLUTTERWAVE_SECRET_HASH).
Amounts are in kobo.
"""

from __future__ import annotations

import argparse
import random

import httpx

from app.config import get_settings
from app.simulator import Simulator


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["paystack-charge", "paystack-refund", "paystack-transfer", "flutterwave-charge"])
    p.add_argument("args", nargs="+")
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--times", type=int, default=1)
    a = p.parse_args()

    s = get_settings()
    secret = (s.paystack_secrets or ["whsec_missing"])[0]
    sim = Simulator(paystack_secret=secret, flutterwave_hash=s.flutterwave_secret_hash or "missing",
                    seed=random.randint(0, 10**9))
    if a.kind == "paystack-charge":
        d = sim.paystack_charge(a.args[0], int(a.args[1]))
    elif a.kind == "paystack-refund":
        d = sim.paystack_refund(a.args[0], int(a.args[1]))
    elif a.kind == "paystack-transfer":
        d = sim.paystack_transfer(a.args[0], a.args[1], int(a.args[2]), random.randint(1, 10**9))
    else:
        d = sim.flutterwave_charge(a.args[0], int(a.args[1]))

    for _ in range(a.times):
        r = httpx.post(a.url + d.path, content=d.body, headers=d.headers, timeout=30)
        print(r.status_code, r.text)


if __name__ == "__main__":
    main()
