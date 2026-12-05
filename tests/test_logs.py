"""JSON logs, the health port, and no extracted values in logs."""

import io
import json
import logging
import socket
import urllib.error
import urllib.request

import pytest

from qaechi.sink import __version__, config, logs, runner


@pytest.fixture
def json_lines(monkeypatch):
    """Everything logged at DEBUG and above, formatted as JSON. Yields lines() -> parsed lines."""
    monkeypatch.setenv("QAECHI_LOG_FORMAT", "json")
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(logs.JsonFormatter())
    root = logging.getLogger()
    old_level = root.level
    root.addHandler(handler)
    root.setLevel(logging.DEBUG)
    yield lambda: [json.loads(line) for line in buf.getvalue().splitlines()]
    root.removeHandler(handler)
    root.setLevel(old_level)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_written_event_logs_ids_and_outcome_but_no_values(event, extraction, fake_target, json_lines):
    event = event.model_copy(update={"run_id": "nightly"})
    with logs.context(target="fake"):
        out = runner.handle(event.to_json(), [], target=fake_target(), fetch=lambda rid: extraction,
                            dlq=None)
    assert out == "written"
    [line] = json_lines()
    assert line["message"] == "job j-1: written"
    assert line["outcome"] == "written" and line["target"] == "fake"
    assert line["job.id"] == "j-1" and line["run.id"] == "nightly" and line["document.id"] == "inv-42"
    assert line["service.name"] == "qaechi-sink" and line["service.version"] == __version__
    text = json.dumps(line)
    for value in ("ACME", "PO-7", "PO 7", "Design", "1,200"):
        assert value not in text


def test_retries_and_dlq_carry_the_job_id(event, extraction, fake_target, json_lines):
    out = runner.handle(event.to_json(), [], target=fake_target(fail_times=9),
                        fetch=lambda rid: extraction, dlq=lambda v, h: None,
                        sleep=lambda s: None, max_retries=1)
    assert out == "dlq"
    lines = json_lines()
    assert [line["log.level"] for line in lines] == ["warning", "error", "info"]
    assert all(line["job.id"] == "j-1" for line in lines)
    assert lines[-1]["outcome"] == "dlq"


def test_unreadable_event_is_logged_without_its_body(json_lines):
    out = runner.handle(b'{"secret": "ACME"}', [], target=None, fetch=None, dlq=lambda v, h: None)
    assert out == "dlq"
    [line] = json_lines()
    assert line["outcome"] == "dlq" and "ACME" not in json.dumps(line)


@pytest.mark.parametrize("value, expected", [(None, logging.INFO), ("debug", logging.DEBUG),
                                             ("warn", logging.WARNING), ("nope", logging.INFO)])
def test_log_level_from_the_environment(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("QAECHI_LOG_LEVEL", raising=False)
    else:
        monkeypatch.setenv("QAECHI_LOG_LEVEL", value)
    assert logs.log_level(logging.INFO) == expected


@pytest.mark.parametrize("value, expected", [(None, None), ("8081", 8081), ("0", None), ("x", None)])
def test_health_port_setting(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("QAECHI_HEALTH_PORT", raising=False)
    else:
        monkeypatch.setenv("QAECHI_HEALTH_PORT", value)
    assert config.health_port() == expected


class FakeConsumer:
    def __init__(self, conf):
        pass

    def subscribe(self, topics, **callbacks):
        pass

    def poll(self, timeout):
        return None

    def close(self):
        pass


class FakeProducer:
    def __init__(self, conf):
        pass


def test_run_serves_health_once_subscribed(monkeypatch, fake_target):
    kafka = pytest.importorskip("confluent_kafka")
    monkeypatch.setattr(kafka, "Consumer", FakeConsumer)
    monkeypatch.setattr(kafka, "Producer", FakeProducer)
    port = free_port()
    monkeypatch.setenv("QAECHI_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setenv("QAECHI_HEALTH_PORT", str(port))
    monkeypatch.setenv("QAECHI_HEALTH_HOST", "127.0.0.1")
    monkeypatch.delenv("QAECHI_PARSER_URL", raising=False)
    seen = []

    def stop() -> bool:
        # Called by the health check too: answer False there, and stop the loop after one check.
        return bool(seen)

    def probe():
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read())

    class Probing(FakeConsumer):
        def poll(self, timeout):
            seen.append(probe())
            return None

    monkeypatch.setattr(kafka, "Consumer", Probing)
    runner.run(target=fake_target(), stop=stop)
    assert seen == [(200, {"status": "ok", "target": "fake"})]
    with pytest.raises(OSError):
        urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)  # closed on exit
