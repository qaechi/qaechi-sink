"""Write to real databases. Each target is skipped unless CI (or you) point at it:

    QAECHI_TEST_POSTGRES_URL=postgresql://postgres:postgres@localhost:5432/postgres
    QAECHI_TEST_MYSQL_URL=mysql://root:mysql@127.0.0.1:3306/qaechi
    QAECHI_TEST_MONGODB_URL=mongodb://localhost:27017/qaechi
    QAECHI_TEST_PGVECTOR_URL=postgresql://postgres:postgres@localhost:5433/postgres   (pgvector)
"""

import os
import uuid

import pytest

from qaechi.sink import record
from qaechi.sink.targets import open_target

TARGETS = {"postgres": "QAECHI_TEST_POSTGRES_URL", "mysql": "QAECHI_TEST_MYSQL_URL",
           "mongodb": "QAECHI_TEST_MONGODB_URL"}


@pytest.fixture(params=sorted(TARGETS))
def target(request):
    url = os.getenv(TARGETS[request.param])
    if not url:
        pytest.skip(f"{TARGETS[request.param]} not set")
    t = open_target(url, prefix="it_")
    t.prepare()
    t.prepare()  # safe to run on every start
    yield t
    t.close()


def count(target, job_id):
    if target.name == "mongodb":
        doc = target._col.find_one({"_id": job_id})
        return (1 if doc else 0), len(doc["values"]) if doc else 0, doc and doc["status"]
    conn = target._conn
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*), max(status) FROM {target.t} WHERE job_id = %s", (job_id,))
        jobs, status = cur.fetchone()
        cur.execute(f"SELECT count(*) FROM {target.v} WHERE job_id = %s", (job_id,))
        values = cur.fetchone()[0]
    if target.name == "mysql":
        conn.commit()
    return jobs, values, status


def test_write_is_idempotent_and_replaces_values(target, event, extraction):
    job_id = f"it-{uuid.uuid4()}"
    ev = event.model_copy(update={"job_id": job_id})
    rec = record.build(ev, extraction)
    target.write(rec)
    target.write(rec)  # a redelivered event
    assert count(target, job_id) == (1, 5, "succeeded")

    # A later write for the same job replaces its values instead of adding to them.
    failed = ev.model_copy(update={"status": "failed", "result_id": None, "error": "re-run failed"})
    target.write(record.build(failed, None))
    assert count(target, job_id) == (1, 0, "failed")


class CountingEmbedder:
    """Stands in for the embeddings API: a vector from the text length, and a log of calls."""

    dim = 3

    def __init__(self):
        self.calls = []

    def __call__(self, texts):
        self.calls.append(list(texts))
        return [[float(len(t)), 1.0, 0.0] for t in texts]


@pytest.fixture
def vector_target():
    # PostgreSQL with the pgvector extension available (CI: the pgvector service).
    url = os.getenv("QAECHI_TEST_PGVECTOR_URL")
    if not url:
        pytest.skip("QAECHI_TEST_PGVECTOR_URL not set")
    from qaechi.sink.targets.postgres import PostgresTarget

    embed = CountingEmbedder()
    t = PostgresTarget(url, prefix="itv_", embed=embed)
    t.prepare()
    t.prepare()  # safe to run on every start
    yield t, embed
    t.close()


def vectors(t, job_id):
    rows = t._conn.execute(f"SELECT path, content, embedding::text FROM {t.vt} WHERE job_id = %s "
                           "ORDER BY path", (job_id,)).fetchall()
    t._conn.commit()
    return rows


def test_evidence_vectors_are_written_and_replays_embed_nothing(vector_target, event, extraction):
    t, embed = vector_target
    job_id = f"it-{uuid.uuid4()}"
    ev = event.model_copy(update={"job_id": job_id, "run_id": "run-1"})
    rec = record.build(ev, extraction)
    t.write(rec)
    rows = vectors(t, job_id)
    assert [r[0] for r in rows] == ["fields.vendor", "lines[0].amount", "total"]  # verified only
    assert rows[0][1] == "invoice fields.vendor: ACME Ltd\nACME Ltd"
    assert rows[0][2] == f"[{len(rows[0][1])},1,0]"
    assert len(embed.calls) == 1 and len(embed.calls[0]) == 3  # one request per job

    t.write(rec)  # a redelivered event: same text, no new embeddings
    assert len(embed.calls) == 1
    assert len(vectors(t, job_id)) == 3

    # The value changed in a re-run: only that one is embedded again.
    changed = extraction.model_copy(deep=True)
    changed.fields["vendor"].value = "ACME Limited"
    changed.fields["vendor"].provenance.quote = "ACME Limited"
    t.write(record.build(ev, changed))
    assert embed.calls[-1] == ["invoice fields.vendor: ACME Limited\nACME Limited"]

    # A failed re-run removes the vectors; nothing is embedded.
    failed = ev.model_copy(update={"status": "failed", "result_id": None, "error": "re-run failed"})
    t.write(record.build(failed, None))
    assert vectors(t, job_id) == []
    assert len(embed.calls) == 2

    # Searching works with the cosine operator the HNSW index is built for.
    t.write(rec)
    hit = t._conn.execute(f"SELECT path FROM {t.vt} WHERE job_id = %s "
                          "ORDER BY embedding <=> %s::vector LIMIT 1", (job_id, "[10,1,0]")).fetchone()
    t._conn.commit()
    assert hit is not None


def test_a_different_dimension_is_refused(vector_target):
    t, _ = vector_target
    from qaechi.sink.targets.postgres import PostgresTarget

    other = CountingEmbedder()
    other.dim = 4
    t2 = PostgresTarget(os.environ["QAECHI_TEST_PGVECTOR_URL"], prefix="itv_", embed=other)
    try:
        with pytest.raises(RuntimeError, match=r"vector\(3\)"):
            t2.prepare()
    finally:
        t2.close()
