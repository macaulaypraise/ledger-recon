import json
import time

import pytest

from app.providers import EventKind, PayloadError, SignatureError, flutterwave, paystack

BODY = json.dumps({"event": "charge.success", "data": {"id": 1, "reference": "r1", "amount": 150000,
                                                       "currency": "NGN", "fees": 2250}}).encode()
SECRET = "whsec_abc"


def test_paystack_v1_signature_accepts_valid_and_rotated_secret():
    now = int(time.time())
    header = paystack.sign(BODY, SECRET, timestamp=now, kid="whk_1")
    assert paystack.verify(BODY, {"Paystack-Signature": header}, secrets=[SECRET], now=now) == "v1:whk_1"
    # rotation: old + new secret configured, two v1 values in the header
    other = paystack.sign(BODY, "whsec_new", timestamp=now, kid="whk_2").split(",")[1]
    assert paystack.verify(BODY, {"paystack-signature": f"{header},{other}"},
                           secrets=["whsec_new"], now=now) == "v1:whk_2"


@pytest.mark.parametrize("mutate", ["body", "stale", "secret", "garbage"])
def test_paystack_v1_signature_rejects(mutate):
    now = int(time.time())
    body, secrets, ts = BODY, [SECRET], now
    if mutate == "stale":
        ts = now - 301
    header = paystack.sign(body, SECRET, timestamp=ts)
    if mutate == "body":
        body = BODY.replace(b"150000", b"990000")
    if mutate == "secret":
        secrets = ["whsec_wrong"]
    if mutate == "garbage":
        header = "t=abc,v1=x"
    with pytest.raises(SignatureError):
        paystack.verify(body, {"paystack-signature": header}, secrets=secrets, now=now)


def test_paystack_legacy_signature_and_no_header():
    legacy = paystack.sign_legacy(BODY, "sk_test_x")
    assert paystack.verify(BODY, {"X-Paystack-Signature": legacy}, secrets=[], legacy_secret_key="sk_test_x") == "legacy"
    # With a whsec_ secret configured, the timestamp-less legacy header is a downgrade: refuse it...
    with pytest.raises(SignatureError):
        paystack.verify(BODY, {"X-Paystack-Signature": legacy}, secrets=[SECRET], legacy_secret_key="sk_test_x")
    # ...unless explicitly allowed for the switch-over window.
    assert paystack.verify(BODY, {"X-Paystack-Signature": legacy}, secrets=[SECRET], legacy_secret_key="sk_test_x",
                           accept_legacy=True) == "legacy"
    with pytest.raises(SignatureError):
        paystack.verify(BODY, {}, secrets=[SECRET], legacy_secret_key="sk_test_x")


def test_paystack_new_header_present_but_wrong_does_not_fall_back_to_legacy():
    legacy = paystack.sign_legacy(BODY, "sk_test_x")
    bad = paystack.sign(BODY, "whsec_wrong")
    with pytest.raises(SignatureError):
        paystack.verify(BODY, {"paystack-signature": bad, "x-paystack-signature": legacy},
                        secrets=[SECRET], legacy_secret_key="sk_test_x")


def test_paystack_normalize_charge_and_unknown():
    ev = paystack.normalize(json.loads(BODY), BODY)
    assert ev.kind is EventKind.CHARGE_SUCCEEDED and ev.amount_minor == 150000 and ev.fee_minor == 2250
    assert ev.dedupe_key == "charge.success:1"
    other = paystack.normalize({"event": "subscription.create", "data": {"id": 9}}, b"{}")
    assert other.kind is None
    with pytest.raises(PayloadError):
        paystack.normalize({"event": "charge.success", "data": {"id": 2, "amount": "1.5", "reference": "x"}}, b"{}")


def test_flutterwave_signature_and_normalize_major_units():
    body = b'{"id":"wbk_1","type":"charge.completed","data":{"id":"chg_1","amount":1234.56,' \
           b'"currency":"NGN","reference":"fw1","status":"succeeded","fees":[{"type":"app","amount":17.28}]}}'
    sig = flutterwave.sign(body, "hash")
    assert flutterwave.verify(body, {"flutterwave-signature": sig}, secret_hash="hash") == "hmac-sha256"
    with pytest.raises(SignatureError):
        flutterwave.verify(body, {"verif-hash": "hash"}, secret_hash="hash")  # v3 header not accepted
    from app.providers import parse_json

    ev = flutterwave.normalize(parse_json(body), body)
    assert ev.amount_minor == 123456 and ev.fee_minor == 1728 and ev.dedupe_key == "wh:wbk_1"
    with pytest.raises(PayloadError):  # sub-kobo precision is rejected, never rounded
        flutterwave.normalize(parse_json(body.replace(b"1234.56", b"1234.567")), body)


async def test_paystack_requery_maps_statuses_and_fails_safe():
    import httpx

    from app.requery import PaystackRequery, TransferStatus

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer sk_test_x"
        ref = request.url.path.rsplit("/", 1)[-1]
        if ref == "boom":
            return httpx.Response(500)
        return httpx.Response(200, json={"status": True, "data": {"status": ref}})

    client = PaystackRequery("sk_test_x", transport=httpx.MockTransport(handler))
    assert await client.transfer_status("paystack", "failed") is TransferStatus.FAILED
    assert await client.transfer_status("paystack", "reversed") is TransferStatus.REVERSED
    assert await client.transfer_status("paystack", "success") is TransferStatus.SUCCEEDED
    assert await client.transfer_status("paystack", "otp") is TransferStatus.PENDING
    assert await client.transfer_status("paystack", "boom") is TransferStatus.UNKNOWN  # never guess on errors
    assert await client.transfer_status("flutterwave", "failed") is TransferStatus.UNKNOWN
    await client.aclose()
