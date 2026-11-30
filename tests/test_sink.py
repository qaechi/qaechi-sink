import json

import httpx
import pytest

from qaechi.sink import cli, record, runner
from qaechi.sink.targets import open_target
from qaechi.sink.targets.webhook import PermanentError, WebhookTarget, sign


def test_values_are_flattened_with_evidence(event, extraction):
    rec = record.build(event, extraction)
    rows = {v.path: v for v in rec.values}
    assert set(rows) == {"fields.vendor", "fields.due", "fields.po", "lines[0].amount", "total"}
    assert rows["fields.vendor"].verified and rows["fields.vendor"].page == 1
    assert rows["fields.due"].value_text is None and not rows["fields.due"].verified
    assert not rows["fields.po"].verified          # quote was not found in the source
    assert rows["lines[0].amount"].label == "Design" and rows["lines[0].amount"].value_number == 1200
    assert rec.extraction["documentId"] == "inv-42"


def test_succeeded_event_is_fetched_and_written(event, extraction, fake_target):
    target, dlq = fake_target(), []
    out = runner.handle(event.to_json(), [], target=target, fetch=lambda rid: extraction,
                        dlq=lambda v, h: dlq.append((v, h)))
    assert out == "written" and not dlq
    assert target.records[0].result_id == "r-1" and len(target.records[0].values) == 5


def test_failed_job_writes_status_only(fake_target):
    from qaechi.contracts import ResultEvent

    failed = ResultEvent(job_id="j-2", document_id="d", doc_type="t", status="failed", error="timeout")
    target = fake_target()
    assert runner.handle(failed.to_json(), [], target=target, fetch=None, dlq=None,
                         include_failed=True) == "written"
    assert target.records[0].values == [] and target.records[0].error == "timeout"
    assert runner.handle(failed.to_json(), [], target=fake_target(), fetch=None, dlq=None,
                         include_failed=False) == "skipped"


def test_write_is_retried_then_succeeds(event, extraction, fake_target):
    target, waits = fake_target(fail_times=2), []
    out = runner.handle(event.to_json(), [], target=target, fetch=lambda rid: extraction,
                        dlq=None, sleep=waits.append, max_retries=3)
    assert out == "written" and waits == [0.5, 1.0]


def test_write_that_keeps_failing_goes_to_dlq(event, extraction, fake_target):
    dlq = []
    out = runner.handle(event.to_json(), [("traceparent", b"00-x")], target=fake_target(fail_times=9),
                        fetch=lambda rid: extraction, dlq=lambda v, h: dlq.append(dict(h)),
                        sleep=lambda s: None, max_retries=2)
    assert out == "dlq"
    assert dlq[0]["qaechi-error"].startswith(b"ConnectionError") and dlq[0]["traceparent"] == b"00-x"


def test_rejected_webhook_skips_retries(event, extraction, fake_target):
    dlq, waits = [], []
    target = fake_target(fail_times=1, error=PermanentError("webhook rejected the record: 422"))
    out = runner.handle(event.to_json(), [], target=target, fetch=lambda rid: extraction,
                        dlq=lambda v, h: dlq.append(h), sleep=waits.append, max_retries=5)
    assert out == "dlq" and waits == []


def test_unreadable_event_goes_to_dlq(fake_target):
    dlq = []
    assert runner.handle(b'{"specVersion":"9"}', [], target=fake_target(), fetch=None,
                         dlq=lambda v, h: dlq.append(dict(h))) == "dlq"
    assert dlq[0]["qaechi-error"].startswith(b"unreadable result event")


def test_webhook_is_signed_and_idempotent(event, extraction):
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(204)

    target = WebhookTarget("https://hooks.example/qaechi", secret="s3cret",
                           client=httpx.Client(transport=httpx.MockTransport(handler)))
    target.write(record.build(event, extraction))
    req = seen[0]
    assert req.headers["Idempotency-Key"] == "j-1"
    assert req.headers["X-Qaechi-Signature"] == sign(req.content, "s3cret")
    body = json.loads(req.content)
    assert body["jobId"] == "j-1" and len(body["values"]) == 5


@pytest.mark.parametrize("status, kind", [(500, RuntimeError), (429, RuntimeError), (422, PermanentError)])
def test_webhook_errors(event, status, kind):
    target = WebhookTarget("https://hooks.example/q", secret="",
                           client=httpx.Client(transport=httpx.MockTransport(
                               lambda r: httpx.Response(status))))
    with pytest.raises(kind):
        target.write(record.build(event, None))


def test_plain_http_webhook_is_refused_except_localhost():
    with pytest.raises(ValueError, match="https"):
        WebhookTarget("http://hooks.example/q")
    WebhookTarget("http://localhost:8080/q")


def test_fetcher_sends_the_internal_token(extraction):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, content=extraction.to_json())

    fetch = runner.ResultFetcher("http://parser:3100", "tok",
                                 client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert fetch("r-1").id == "r-1"
    assert seen[0].url.path == "/results/r-1" and seen[0].headers["X-Internal-Token"] == "tok"


def test_unknown_target_scheme():
    with pytest.raises(ValueError, match="unsupported scheme redis"):
        open_target("redis://x")


def test_cli_reports_missing_target(monkeypatch, capsys):
    monkeypatch.delenv("QAECHI_SINK_TARGET", raising=False)
    assert cli.main(["check"]) == 2
    assert "QAECHI_SINK_TARGET" in capsys.readouterr().err
