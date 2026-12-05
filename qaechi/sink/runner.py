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

A batched target (targets.is_batched) only collects records in write(). Offsets are then held
back per partition and committed after the target's flush(): every QAECHI_SINK_BATCH_SIZE
events, when the oldest held event is QAECHI_SINK_BATCH_SECONDS old, when partitions are taken
away in a rebalance, and on shutdown. A flush that keeps failing stops the sink without committing,
so the events are read again on restart.

Log lines of an event carry job.id, run.id, document.id, target and outcome (logs.py).
QAECHI_HEALTH_PORT starts a health endpoint (health.py): 200 once the sink has subscribed, 503
before that and while it stops.
"""

from __future__ import annotations

import logging
import signal
import time
from collections.abc import Callable
from typing import Any

from pydantic import ValidationError
from qaechi.contracts import Extraction, ResultEvent

from . import config, health, logs, telemetry
from .record import build
from .targets import Target, is_batched, open_target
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
    try:
        event = ResultEvent.model_validate_json(value or b"")
    except ValidationError as exc:
        reason = f"unreadable result event: {exc.error_count()} error(s)"
        log.warning("%s, sent to the sink DLQ", reason, extra=logs.fields(outcome="dlq"))
        dlq(value or b"", [*(headers or []), ("qaechi-error", reason.encode())])
        return "dlq"

    with logs.context(job_id=event.job_id, run_id=event.run_id, document_id=event.document_id):
        outcome = _deliver(event, value, headers, target=target, fetch=fetch, dlq=dlq, sleep=sleep,
                           max_retries=max_retries, include_failed=include_failed)
        log.info("job %s: %s", event.job_id, outcome, extra=logs.fields(outcome=outcome))
        return outcome


def _deliver(event: ResultEvent, value: bytes | None, headers: list[tuple[str, bytes]] | None, *,
             target: Target, fetch: Fetch | None, dlq: Publish, sleep: Callable[[float], None],
             max_retries: int | None, include_failed: bool | None) -> str:
    retries = config.max_retries() if max_retries is None else max_retries
    failed_too = config.include_failed() if include_failed is None else include_failed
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
                telemetry.retry(target.name, "write")
                log.warning("job %s: write failed (%s), retry %d in %.1fs", event.job_id,
                            reason, attempt, delay)
                sleep(delay)
                continue
        log.error("job %s sent to the sink DLQ: %s", event.job_id, reason)
        dlq(value or b"", [*(headers or []), ("qaechi-error", reason[:500].encode())])
        return "dlq"


class Committer:
    """When offsets are committed: at once for plain targets, after flush() for batched ones."""

    def __init__(self, consumer: Any, target: Target, *, batch_size: int | None = None,
                 batch_seconds: float | None = None, max_retries: int | None = None,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.consumer, self.target = consumer, target
        self.batched = is_batched(target)
        self.batch_size = config.batch_size() if batch_size is None else batch_size
        self.batch_seconds = config.batch_seconds() if batch_seconds is None else batch_seconds
        self.max_retries = config.max_retries() if max_retries is None else max_retries
        self.clock, self.sleep = clock, sleep
        self.pending: dict[tuple[str, int], int] = {}  # (topic, partition) -> next offset to read
        self.count = 0
        self.oldest: float | None = None

    def done(self, msg: Any) -> None:
        """The event is handled (written, collected, skipped or sent to the DLQ)."""
        if not self.batched:
            self.consumer.commit(message=msg, asynchronous=False)
            return
        self.pending[(msg.topic(), msg.partition())] = msg.offset() + 1
        self.count += 1
        if self.oldest is None:
            self.oldest = self.clock()
        if self.count >= self.batch_size:
            self.flush("size")

    def tick(self) -> None:
        """Called on every poll, also when nothing arrived, so a quiet topic still flushes."""
        if self.oldest is not None and self.clock() - self.oldest >= self.batch_seconds:
            self.flush("time")

    def _flush_target(self) -> None:
        attempt = 0
        while True:
            try:
                self.target.flush()  # type: ignore[attr-defined]
                return
            except Exception as exc:  # noqa: BLE001 - storage, network: retry, then stop
                attempt += 1
                if attempt > self.max_retries:
                    raise RuntimeError(f"{self.target.name}: flush failed {attempt} times, offsets "
                                       f"not committed ({type(exc).__name__}: {exc})") from exc
                delay = min(30.0, 0.5 * 2 ** (attempt - 1))
                telemetry.retry(self.target.name, "flush")
                log.warning("%s: flush failed (%s), retry %d in %.1fs", self.target.name, exc,
                            attempt, delay)
                self.sleep(delay)

    def flush(self, why: str = "shutdown") -> None:
        if not self.batched or self.oldest is None:
            return
        started = self.clock()
        self._flush_target()
        telemetry.flushed(self.target.name, why, self.clock() - started, self.count)
        if self.pending:
            from confluent_kafka import TopicPartition

            offsets = [TopicPartition(t, p, o) for (t, p), o in sorted(self.pending.items())]
            self.consumer.commit(offsets=offsets, asynchronous=False)
        log.info("%s: flushed %d event(s) (%s), committed %d partition(s)", self.target.name,
                 self.count, why, len(self.pending))
        self.pending.clear()
        self.count, self.oldest = 0, None

    def revoked(self, partitions: list[Any]) -> None:
        """Partitions are about to move to another sink: write and commit what we hold."""
        if any((p.topic, p.partition) in self.pending for p in partitions):
            self.flush("rebalance")

    def lost(self, partitions: list[Any]) -> None:
        """Partitions were taken without a clean handover, so their offsets can no longer be
        committed. Their records are still written; the new owner reads them again (upserts)."""
        for p in partitions:
            self.pending.pop((p.topic, p.partition), None)
        self.flush("rebalance")


def run(target: Target | None = None, stop: Callable[[], bool] | None = None) -> None:
    from confluent_kafka import Consumer, KafkaError, Producer

    telemetry.setup()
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

    ready = {"subscribed": False}
    port = config.health_port()
    server = None
    if port is not None:
        server = health.serve(port, lambda: (ready["subscribed"] and not stop(), {"target": target.name}),
                              host=config.health_host())

    committer = Committer(consumer, target)
    # Batched targets that name files after Kafka offsets (parquet) get each event's position.
    position = getattr(target, "position", None) if committer.batched else None
    consumer.subscribe([config.topic_results()],
                       on_revoke=lambda _c, parts: committer.revoked(parts),
                       on_lost=lambda _c, parts: committer.lost(parts))
    log.info("sink: %s -> %s%s", config.topic_results(), target.name,
             f" (batches of {committer.batch_size} events or {committer.batch_seconds}s)"
             if committer.batched else "")
    ready["subscribed"] = True
    try:
        while not stop():
            msg = consumer.poll(1.0)
            committer.tick()
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                if msg.error().fatal():
                    raise RuntimeError(f"fatal Kafka error: {msg.error()}")
                log.warning("Kafka: %s", msg.error())
                continue
            if position is not None:
                position(msg.topic(), msg.partition(), msg.offset())
            with logs.context(target=target.name, kafka_partition=msg.partition(), kafka_offset=msg.offset()):
                outcome = handle(msg.value(), msg.headers(), target=target, fetch=fetch, dlq=dlq)
            telemetry.record(target.name, outcome)
            committer.done(msg)
        committer.flush()
    finally:
        ready["subscribed"] = False
        if server is not None:
            server.shutdown()
        consumer.close()
        target.close()
        telemetry.shutdown()
