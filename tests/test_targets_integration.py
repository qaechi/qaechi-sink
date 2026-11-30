"""Write to real databases. Each target is skipped unless CI (or you) point at it:

    QAECHI_TEST_POSTGRES_URL=postgresql://postgres:postgres@localhost:5432/postgres
    QAECHI_TEST_MYSQL_URL=mysql://root:mysql@127.0.0.1:3306/qaechi
    QAECHI_TEST_MONGODB_URL=mongodb://localhost:27017/qaechi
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
