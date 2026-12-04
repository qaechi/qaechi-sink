"""OpenTelemetry metrics for `qaechi-sink run`.

Off unless both are true, as in qaechi-parser and qaechi-batch:
  - the `otel` extra is installed: pip install "qaechi-sink[kafka,postgres,otel]"
  - an OTLP endpoint is configured: OTEL_EXPORTER_OTLP_ENDPOINT (or
    OTEL_EXPORTER_OTLP_METRICS_ENDPOINT), or QAECHI_OTEL=on to use the SDK defaults.
QAECHI_OTEL=off turns it off whatever else is set. Every function here does nothing when off.

Metrics (Prometheus names after OTLP ingestion). Labels are the target name and a fixed set of
outcomes, never a job or run ID, so the number of series stays small.
  qaechi_sink_records_total{target,outcome}         written | skipped | dlq. For a batched target
                                                    (Parquet) "written" means collected; the
                                                    flush metrics below say when it reached storage.
  qaechi_sink_retries_total{target,stage}           write | flush: a failed attempt that is retried
  qaechi_sink_flush_duration_seconds{target,reason} histogram: size | time | rebalance | shutdown
  qaechi_sink_flush_events_total{target}            events written by those flushes
  qaechi_sink_vectors_total{target}                 evidence vectors embedded (QAECHI_SINK_VECTORS)
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any

log = logging.getLogger(__name__)

_lock = threading.Lock()
_ready = False
_m: dict[str, Any] = {}


def _wanted() -> bool:
    flag = (os.getenv("QAECHI_OTEL") or "").strip().lower()
    if flag in ("0", "off", "false", "no"):
        return False
    if flag in ("1", "on", "true", "yes"):
        return True
    return any(os.getenv(k) for k in ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"))


def setup() -> bool:
    """Configure the SDK once. Returns True when telemetry is on."""
    global _ready
    if _ready:
        return bool(_m)
    with _lock:
        if _ready:
            return bool(_m)
        _ready = True
        if not _wanted():
            return False
        try:
            from opentelemetry import metrics
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
            from opentelemetry.sdk.metrics import MeterProvider
            from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
            from opentelemetry.sdk.resources import Resource
        except ImportError:
            log.warning("telemetry requested but the otel extra is missing: pip install 'qaechi-sink[otel]'")
            return False

        from . import __version__

        resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", "qaechi-sink"),
                                    "service.version": __version__})
        provider = MeterProvider(resource=resource,
                                 metric_readers=[PeriodicExportingMetricReader(OTLPMetricExporter())])
        metrics.set_meter_provider(provider)
        install(metrics.get_meter("qaechi.sink", __version__))
        log.info("telemetry on: OTLP export for metrics")
        return True


def install(meter: Any) -> None:
    """Create the instruments. Separate from setup() so tests can pass an in-memory meter."""
    _m.update({
        "records": meter.create_counter("qaechi.sink.records", unit="{event}",
                                        description="Result events handled, by outcome"),
        "retries": meter.create_counter("qaechi.sink.retries", unit="{attempt}",
                                        description="Failed writes or flushes that are retried"),
        "flush": meter.create_histogram("qaechi.sink.flush.duration", unit="s",
                                        description="Time to flush a batched target"),
        "flushed": meter.create_counter("qaechi.sink.flush.events", unit="{event}",
                                        description="Events written to storage by flushes"),
        "vectors": meter.create_counter("qaechi.sink.vectors", unit="{vector}",
                                        description="Evidence vectors embedded and written"),
    })


def reset_for_tests() -> None:
    global _ready
    with _lock:
        _ready = True  # never configure the global SDK during tests
        _m.clear()


def shutdown() -> None:
    """Export what is left before the process ends. Safe when off."""
    if not _m:
        return
    try:
        from opentelemetry import metrics

        provider = metrics.get_meter_provider()
        if hasattr(provider, "shutdown"):
            provider.shutdown()
    except Exception:  # noqa: BLE001 - the collector is away: nothing more to do
        pass


# -- recording: no-ops when off --------------------------------------------------------------------

def record(target: str, outcome: str) -> None:
    if _m:
        _m["records"].add(1, {"target": target, "outcome": outcome})


def retry(target: str, stage: str) -> None:
    if _m:
        _m["retries"].add(1, {"target": target, "stage": stage})


def flushed(target: str, reason: str, seconds: float, events: int) -> None:
    if _m:
        _m["flush"].record(seconds, {"target": target, "reason": reason})
        if events:
            _m["flushed"].add(events, {"target": target})


def vectors(target: str, n: int) -> None:
    if _m and n:
        _m["vectors"].add(n, {"target": target})
