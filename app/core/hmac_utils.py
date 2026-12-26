import hashlib
import hmac
import time


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def build_signature_header(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else int(timestamp)
    sig = compute_webhook_signature(secret, ts, raw_body)
    return f"t={ts},v1={sig}"


def parse_signature_header(header: str) -> tuple[int, str] | None:
    if not header:
        return None
    parts: dict[str, str] = {}
    for segment in header.split(","):
        if "=" not in segment:
            continue
        k, v = segment.split("=", 1)
        parts[k.strip()] = v.strip()
    t_str = parts.get("t")
    v1 = parts.get("v1")
    if not t_str or not v1:
        return None
    try:
        ts = int(t_str)
    except ValueError:
        return None
    return ts, v1


def verify_webhook_signature(
    secret: str,
    header: str | None,
    raw_body: bytes,
    max_skew_seconds: int = 300,
    now_ts: int | None = None,
) -> tuple[bool, str]:
    """Return (is_valid, reason_code).

    reason_code is 'OK', 'MISSING_SIGNATURE', 'MALFORMED_SIGNATURE',
    'WEBHOOK_TIMESTAMP_EXPIRED', or 'INVALID_WEBHOOK_SIGNATURE'.
    """
    if not header:
        return False, "MISSING_SIGNATURE"
    parsed = parse_signature_header(header)
    if parsed is None:
        return False, "MALFORMED_SIGNATURE"
    ts, provided_sig = parsed
    current = int(time.time()) if now_ts is None else int(now_ts)
    if abs(current - ts) > max_skew_seconds:
        return False, "WEBHOOK_TIMESTAMP_EXPIRED"
    expected_sig = compute_webhook_signature(secret, ts, raw_body)
    if not hmac.compare_digest(provided_sig.lower(), expected_sig.lower()):
        return False, "INVALID_WEBHOOK_SIGNATURE"
    return True, "OK"
