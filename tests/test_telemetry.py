"""Sink metrics: recorded through an in-memory reader, never through the global SDK."""

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from test_batching import BatchedTarget, FakeConsumer, Msg

from qaechi.sink import runner, telemetry


@pytest.fixture
def reader():
    telemetry.reset_for_tests()
    r = InMemoryMetricReader()
    telemetry.install(MeterProvider(metric_readers=[r]).get_meter("test"))
    yield r
    telemetry.reset_for_tests()


def points(reader, name):
    data = reader.get_metrics_data()
    out = {}
    for rm in data.resource_metrics if data else []:
        for sm in rm.scope_metrics:
            for m in sm.metrics:
                if m.name == name:
                    for p in m.data.data_points:
                        key = tuple(sorted(p.attributes.items()))
                        out[key] = getattr(p, "value", None) if hasattr(p, "value") else p.count
    return out


def test_outcomes_and_retries_are_counted(reader, event, extraction, fake_target):
    target = fake_target(fail_times=2)
    outcome = runner.handle(event.model_dump_json(by_alias=True).encode(), [], target=target,
                            fetch=lambda _id: extraction, dlq=lambda *_: None, sleep=lambda _s: None,
                            max_retries=5)
    telemetry.record(target.name, outcome)
    telemetry.record(target.name, "dlq")
    assert points(reader, "qaechi.sink.records") == {
        (("outcome", "written"), ("target", "fake")): 1, (("outcome", "dlq"), ("target", "fake")): 1}
    assert points(reader, "qaechi.sink.retries") == {(("stage", "write"), ("target", "fake")): 2}


def test_flush_is_timed_and_counted(reader):
    log = []
    target = BatchedTarget(log, fail_times=1)
    c = runner.Committer(FakeConsumer(log), target, batch_size=3, batch_seconds=60, max_retries=3,
                         sleep=lambda _s: None)
    for offset in range(3):
        target.write(object())
        c.done(Msg(0, offset))
    assert points(reader, "qaechi.sink.flush.duration") == {(("reason", "size"), ("target", "batched")): 1}
    assert points(reader, "qaechi.sink.flush.events") == {(("target", "batched"),): 3}
    assert points(reader, "qaechi.sink.retries") == {(("stage", "flush"), ("target", "batched")): 1}


def test_off_by_default(monkeypatch):
    telemetry.reset_for_tests()
    telemetry.record("fake", "written")  # no instruments: nothing happens, nothing raises
    telemetry.vectors("postgres", 3)
    telemetry.shutdown()
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_ENDPOINT", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", raising=False)
    monkeypatch.delenv("QAECHI_OTEL", raising=False)
    assert telemetry._wanted() is False
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318")
    assert telemetry._wanted() is True
    monkeypatch.setenv("QAECHI_OTEL", "off")
    assert telemetry._wanted() is False
