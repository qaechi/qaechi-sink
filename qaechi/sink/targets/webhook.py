"""HTTPS webhook target: POST one JSON body per finished job.

    QAECHI_SINK_TARGET=https://api.example.com/hooks/qaechi
    QAECHI_SINK_WEBHOOK_SECRET=...                       (strongly recommended)

Headers:
  X-Qaechi-Signature: sha256=<hex HMAC-SHA256 of the raw body with the secret>
  Idempotency-Key:    <jobId>   the same job may be delivered more than once; dedupe on it
  traceparent:        W3C trace context, when available

2xx = done. 408, 429 and 5xx are retried; other 4xx go to the sink DLQ.
"""

from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import asdict
from typing import Any

from .. import config
from ..record import SinkRecord

RETRYABLE = {408, 425, 429}


class PermanentError(RuntimeError):
    """The receiver rejected the record; retrying will not help."""


def sign(body: bytes, secret: str) -> str:
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def body_for(r: SinkRecord) -> bytes:
    return json.dumps({**r.summary(), "extraction": r.extraction,
                       "values": [asdict(v) for v in r.values]},
                      ensure_ascii=False, separators=(",", ":")).encode()


class WebhookTarget:
    name = "webhook"

    def __init__(self, url: str, *, secret: str | None = None, client: Any = None) -> None:
        import httpx

        if url.startswith("http://") and not url.startswith(("http://localhost", "http://127.0.0.1")):
            raise ValueError("webhook targets must use https:// (http:// only for localhost)")
        self.url = url
        self.secret = secret if secret is not None else config.webhook_secret()
        self._client = client or httpx.Client(timeout=30.0)
        self.traceparent: str | None = None

    def prepare(self) -> None:
        return None

    def write(self, r: SinkRecord) -> None:
        body = body_for(r)
        headers = {"Content-Type": "application/json", "Idempotency-Key": r.job_id,
                   "User-Agent": "qaechi-sink"}
        if self.secret:
            headers["X-Qaechi-Signature"] = sign(body, self.secret)
        if self.traceparent:
            headers["traceparent"] = self.traceparent
        resp = self._client.post(self.url, content=body, headers=headers)
        if resp.status_code < 300:
            return
        if resp.status_code in RETRYABLE or resp.status_code >= 500:
            raise RuntimeError(f"webhook answered {resp.status_code}, will retry")
        raise PermanentError(f"webhook rejected the record: {resp.status_code}")

    def close(self) -> None:
        self._client.close()
