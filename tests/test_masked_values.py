"""contracts 1.4: provenance.masked per value and the security summary. Every number is made up."""

import os
import uuid

import pytest
from qaechi.contracts import Extraction

from qaechi.sink import record


@pytest.fixture
def masked_extraction(extraction) -> Extraction:
    body = extraction.model_dump(mode="json", by_alias=True)
    body["fields"]["vendor"]["provenance"]["quote"] = "ACME 사업자등록번호: 123-45-*****"
    body["fields"]["vendor"]["provenance"]["masked"] = True
    body["security"] = {"hiddenTextPages": [2], "instructionPages": [],
                        "maskedForModel": {}, "maskedInOutput": {"brn": 1}}
    return Extraction.model_validate(body)


def test_masked_values_are_marked_and_stay_verified(event, masked_extraction):
    rec = record.build(event, masked_extraction)
    by_path = {v.path: v for v in rec.values}
    # The parser checked the full quote before it covered the number.
    assert by_path["fields.vendor"].masked and by_path["fields.vendor"].verified
    assert by_path["fields.vendor"].quote.endswith("123-45-*****")
    assert not by_path["total"].masked
    # The summary travels in the stored extraction body.
    assert rec.extraction["security"]["maskedInOutput"] == {"brn": 1}


def test_results_from_older_parsers_have_no_masked_values(event, extraction):
    rec = record.build(event, extraction)
    assert not any(v.masked for v in rec.values)
    assert rec.extraction["security"] is None


def test_parquet_writes_the_masked_column(tmp_path, event, masked_extraction):
    pq = pytest.importorskip("pyarrow.parquet")
    from qaechi.sink.targets.parquet import ParquetTarget

    t = ParquetTarget(f"file:///{tmp_path.as_posix().lstrip('/')}")
    t.prepare()
    t.write(record.build(event, masked_extraction))
    t.flush()
    [values] = list((tmp_path / "extraction_values").rglob("*.parquet"))
    table = pq.read_table(values)
    flags = dict(zip(table.column("path").to_pylist(), table.column("masked").to_pylist()))
    assert flags["fields.vendor"] is True and flags["total"] is False


def test_mongodb_and_webhook_documents_carry_masked(event, masked_extraction):
    from dataclasses import asdict

    rec = record.build(event, masked_extraction)
    docs = {v.path: asdict(v) for v in rec.values}  # what both targets write
    assert docs["fields.vendor"]["masked"] is True


SQL = {"postgres": "QAECHI_TEST_POSTGRES_URL", "mysql": "QAECHI_TEST_MYSQL_URL"}


@pytest.fixture(params=sorted(SQL))
def tables_without_masked(request):
    """Tables as sink 1.6 created them, without the 1.4 column."""
    url = os.getenv(SQL[request.param])
    if not url:
        pytest.skip(f"{SQL[request.param]} not set")
    from qaechi.sink.targets import open_target

    prefix = f"m{uuid.uuid4().hex[:6]}_"
    t = open_target(url, prefix=prefix)
    t.prepare()
    with t._conn.cursor() as cur:
        cur.execute(f"ALTER TABLE {t.v} DROP COLUMN masked")
    t._conn.commit()
    yield url, prefix, t
    with t._conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {t.v}")
        cur.execute(f"DROP TABLE IF EXISTS {t.t}")
    t._conn.commit()
    t.close()


def _masked_of(t, job_id, path):
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT masked, quote FROM {t.v} WHERE job_id = %s AND path = %s",
                    (job_id, path))
        row = cur.fetchone()
    t._conn.commit()
    return bool(row[0]), row[1]


def test_old_tables_get_the_masked_column_on_start(tables_without_masked, event, masked_extraction):
    from qaechi.sink.targets import open_target

    url, prefix, _ = tables_without_masked
    t = open_target(url, prefix=prefix)
    t.prepare()
    assert t.masked_column and t.ocr_column and t.web_columns
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), masked_extraction))
    assert _masked_of(t, job_id, "fields.vendor") == (True, "ACME 사업자등록번호: 123-45-*****")
    assert _masked_of(t, job_id, "total")[0] is False
    t.close()


def test_without_alter_rights_values_are_written_without_masked(tables_without_masked, event,
                                                                 masked_extraction, monkeypatch):
    from qaechi.sink.targets import open_target

    url, prefix, _ = tables_without_masked
    t = open_target(url, prefix=prefix)
    monkeypatch.setattr(t, "_add_columns",
                        lambda *a: not any(c == "masked" for _, c, _ in a[-1]))
    t.prepare()
    monkeypatch.undo()
    assert not t.masked_column and t.ocr_column
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), masked_extraction))
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT quote FROM {t.v} WHERE job_id = %s AND path = %s",
                    (job_id, "fields.vendor"))
        assert cur.fetchone()[0].endswith("*****")  # the covered quote, as the parser stored it
    t._conn.commit()
    t.close()
