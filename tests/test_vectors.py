"""Evidence vectors: what is indexed, and the embeddings client. The database side runs in
test_targets_integration.py against PostgreSQL with pgvector."""

import json

import httpx
import pytest

from qaechi.sink import config, record
from qaechi.sink.embeddings import Embedder, EmbeddingError


def test_only_verified_values_are_indexed_by_default(event, extraction):
    rec = record.build(event, extraction)
    rows = record.vector_rows(rec)
    # vendor, lines[0].amount, total are verified; po's quote was not found; due has no value.
    assert [v.path for v, _ in rows] == ["fields.vendor", "lines[0].amount", "total"]
    assert rows[0][1] == "invoice fields.vendor: ACME Ltd\nACME Ltd"
    assert rows[1][1] == "invoice lines[0].amount Design: 1200\n1,200"
    wider = record.vector_rows(rec, include_unverified=True)
    assert [v.path for v, _ in wider] == ["fields.vendor", "fields.po", "lines[0].amount", "total"]


def test_failed_jobs_have_no_vectors(event, extraction):
    failed = event.model_copy(update={"status": "failed", "result_id": None})
    assert record.vector_rows(record.build(failed, extraction)) == []


def client(handler):
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_embedder_sends_one_request_and_keeps_order():
    seen = []

    def handler(req):
        seen.append(req)
        body = json.loads(req.content)
        # Answer out of order: the client sorts by index.
        data = [{"index": i, "embedding": [float(i), 0.5]} for i in range(len(body["input"]))]
        return httpx.Response(200, json={"data": list(reversed(data))})

    embed = Embedder("https://llm.internal/v1", "m", 2, api_key="k", client=client(handler))
    assert embed(["a", "b", "c"]) == [[0.0, 0.5], [1.0, 0.5], [2.0, 0.5]]
    assert len(seen) == 1
    assert str(seen[0].url) == "https://llm.internal/v1/embeddings"
    assert seen[0].headers["Authorization"] == "Bearer k"
    assert json.loads(seen[0].content) == {"model": "m", "input": ["a", "b", "c"]}
    assert embed([]) == []


def test_embedder_checks_the_answer():
    wrong_dim = client(lambda _r: httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0]}]}))
    with pytest.raises(EmbeddingError, match="1 dimensions"):
        Embedder("https://x/v1/embeddings", "m", 2, client=wrong_dim)(["a"])
    missing = client(lambda _r: httpx.Response(200, json={"data": []}))
    with pytest.raises(EmbeddingError, match="asked for 1"):
        Embedder("https://x/v1", "m", 2, client=missing)(["a"])
    garbage = client(lambda _r: httpx.Response(200, json={"oops": 1}))
    with pytest.raises(EmbeddingError):
        Embedder("https://x/v1", "m", 2, client=garbage)(["a"])
    down = client(lambda _r: httpx.Response(503))
    with pytest.raises(httpx.HTTPStatusError):  # retried by the runner, then the sink DLQ
        Embedder("https://x/v1", "m", 2, client=down)(["a"])


def test_vector_settings(monkeypatch):
    for name in ("QAECHI_SINK_VECTORS", "QAECHI_SINK_EMBEDDING_DIM"):
        monkeypatch.delenv(name, raising=False)
    assert config.vectors() is False
    monkeypatch.setenv("QAECHI_SINK_VECTORS", "on")
    assert config.vectors() is True
    with pytest.raises(config.MissingConfig):
        config.embedding_dim()
    monkeypatch.setenv("QAECHI_SINK_EMBEDDING_DIM", "abc")
    with pytest.raises(config.MissingConfig):
        config.embedding_dim()
    monkeypatch.setenv("QAECHI_SINK_EMBEDDING_DIM", "1024")
    assert config.embedding_dim() == 1024
