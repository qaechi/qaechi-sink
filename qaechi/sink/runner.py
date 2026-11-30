"""The consume loop: result event in, record written, offset committed.

Per event:
  1. Unreadable event                        -> sink DLQ with the reason, commit.
  2. Failed job and QAECHI_SINK_INCLUDE_FAILED -> write status only.
  3. Succeeded job                           -> fetch values from the parser API, write.
  4. Write fails                             -> retry with backoff up to QAECHI_SINK_MAX_RETRIES,
                                                then sink DLQ. A rejected webhook goes to the DLQ
                                                at once.
The offset is committed only after the write (or the DLQ copy) succeeded. Writes are upserts, so
a redelivered event changes nothing.
"""

from __future__ import annotations

import logging
import signal
import time
from collections.abc import Callable
from typing import Any

from pydantic import ValidationError
from qaechi.contracts import Extraction, ResultEvent

from . import config
from .record import build
from .targets import Target, open_target
from .targets.webhook import PermanentError

log = logging.getLogger(__name__)

Fetch = Callable[[str], Extraction]
Publish = Callable[[str, bytes, list[tuple[str, bytes]]], None]


class ResultFetcher:
    """GET {parser}/results/{id} with the internal token."""

    def __init__(self, base_url: str, token: str | None, client: Any = None) -> None:
        import httpx

        self.base_url = base_url
        self.headers = {"X-Internal-Token": token} if token else {}
        self._client = client or httpx.Client(timeout=30.0)

    def __call__(self, result_id: str) -> Extraction:
        resp = self._client.get(f"{self.base_url}/results/{result_id}", headers=self.headers)
        resp.raise_for_status()
        return Extraction.model_validate_json(resp.content)


def handle(value: bytes | None, headers: list[tuple[str, bytes]] | None, *, target: Target,
           fetch: Fetch | None, dlq: Publish, sleep: Callable[[float], None] = time.sleep,
           max_retries: int | None = None, include_failed: bool | None = None) -> str:
    """Process one result event. Returns the outcome; raises only if the DLQ is unreachable."""
    retries = config.max_retries() if max_retries is None else max_retries
    failed_too = config.include_failed() if include_failed is None else include_failed
    try:
        event = ResultEvent.model_validate_json(value or b"")
    except ValidationError as exc:
        dlq(value or b"", [*(headers or []), ("qaechi-error",
                                              f"unreadable result event: {exc.error_count()} error(s)".encode())])
        return "dlq"

    if event.status == "failed" and not failed_too:
        return "skipped"

    attempt = 0
    while True:
        try:
            extraction = None
            if event.status == "succeeded" and event.result_id and fetch is not None:
                extraction = fetch(event.result_id)
            target.write(build(event, extraction))
            return "written"
        except PermanentError as exc:
            reason = str(exc)
        except Exception as exc:  # noqa: BLE001 - database, network: retry, then DLQ
            attempt += 1
            reason = f"{type(exc).__name__}: {exc}"
            if attempt <= retries:
                delay = min(30.0, 0.5 * 2 ** (attempt - 1))
                log.warning("job %s: write failed (%s), retry %d in %.1fs", event.job_id,
                            reason, attempt, delay)
                sleep(delay)
                continue
        log.error("job %s sent to the sink DLQ: %s", event.job_id, reason)
        dlq(value or b"", [*(headers or []), ("qaechi-error", reason[:500].encode())])
        return "dlq"


def run(target: Target | None = None, stop: Callable[[], bool] | None = None) -> None:
    from confluent_kafka import Consumer, KafkaError, Producer

    target = target or open_target(config.target_url(), prefix=config.table_prefix())
    target.prepare()
    parser = config.parser_url()
    fetch = ResultFetcher(parser, config.internal_token()) if parser else None
    if fetch is None:
        log.warning("QAECHI_PARSER_URL is not set: writing job status without values")

    base = {"bootstrap.servers": config.kafka_bootstrap_servers(), **config.kafka_conf()}
    producer = Producer({**base, "acks": "all", "enable.idempotence": True})
    consumer = Consumer({**base, "group.id": config.group_id(), "enable.auto.commit": False,
                         "auto.offset.reset": "earliest",
                         "partition.assignment.strategy": "cooperative-sticky"})
    dlq_topic = config.topic_dlq()

    def dlq(value: bytes, headers: list[tuple[str, bytes]]) -> None:
        producer.produce(dlq_topic, value=value, headers=headers)
        if producer.flush(10) > 0:
            raise RuntimeError("sink DLQ unreachable")

    stopping = {"now": False}
    if stop is None:
        def on_signal(*_: Any) -> None:
            stopping["now"] = True

        signal.signal(signal.SIGTERM, on_signal)
        signal.signal(signal.SIGINT, on_signal)
        stop = lambda: stopping["now"]  # noqa: E731

    consumer.subscribe([config.topic_results()])
    log.info("sink: %s -> %s", config.topic_results(), target.name)
    try:
        while not stop():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                if msg.error().fatal():
                    raise RuntimeError(f"fatal Kafka error: {msg.error()}")
                log.warning("Kafka: %s", msg.error())
                continue
            outcome = handle(msg.value(), msg.headers(), target=target, fetch=fetch, dlq=dlq)
            log.info("%s offset %d: %s", msg.topic(), msg.offset(), outcome)
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()
        target.close()
