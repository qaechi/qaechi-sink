"""contracts 1.3: provenance.ocr per value. OCR values are stored but never verified."""

import os
import uuid

import pytest
from qaechi.contracts import Extraction

from qaechi.sink import record


@pytest.fixture
def ocr_extraction(extraction) -> Extraction:
    body = extraction.model_dump(mode="json", by_alias=True)
    body["fields"]["vendor"]["provenance"]["ocr"] = True
    body["total"]["provenance"]["ocr"] = True
    return Extraction.model_validate(body)


def test_ocr_values_are_marked_and_never_verified(event, ocr_extraction):
    rec = record.build(event, ocr_extraction)
    by_path = {v.path: v for v in rec.values}
    # The quote was found, but only in the OCR text: not verified.
    assert by_path["fields.vendor"].ocr and not by_path["fields.vendor"].verified
    assert by_path["total"].ocr and not by_path["total"].verified
    assert not by_path["lines[0].amount"].ocr and by_path["lines[0].amount"].verified
    assert not by_path["fields.due"].ocr and not by_path["fields.due"].verified
    assert rec.extraction["fields"]["vendor"]["provenance"]["ocr"] is True


def test_ocr_values_stay_out_of_the_vector_index(event, ocr_extraction):
    rec = record.build(event, ocr_extraction)
    assert [v.path for v, _ in record.vector_rows(rec)] == ["lines[0].amount"]
    every = [v.path for v, _ in record.vector_rows(rec, include_unverified=True)]
    assert "fields.vendor" in every and "total" in every


def test_results_from_older_parsers_have_no_ocr_values(event, extraction):
    rec = record.build(event, extraction)
    assert not any(v.ocr for v in rec.values)
    assert {v.path for v in rec.values if v.verified} == {"fields.vendor", "lines[0].amount",
                                                          "total"}


def test_parquet_writes_the_ocr_column(tmp_path, event, ocr_extraction):
    pq = pytest.importorskip("pyarrow.parquet")
    from qaechi.sink.targets.parquet import ParquetTarget

    t = ParquetTarget(f"file:///{tmp_path.as_posix().lstrip('/')}")
    t.prepare()
    t.write(record.build(event, ocr_extraction))
    t.flush()
    [values] = list((tmp_path / "extraction_values").rglob("*.parquet"))
    table = pq.read_table(values)
    flags = dict(zip(table.column("path").to_pylist(), table.column("ocr").to_pylist()))
    assert flags["fields.vendor"] is True and flags["lines[0].amount"] is False


def test_mongodb_and_webhook_documents_carry_ocr(event, ocr_extraction):
    from dataclasses import asdict

    rec = record.build(event, ocr_extraction)
    docs = {v.path: asdict(v) for v in rec.values}  # what both targets write
    assert docs["fields.vendor"]["ocr"] is True and docs["fields.vendor"]["verified"] is False


SQL = {"postgres": "QAECHI_TEST_POSTGRES_URL", "mysql": "QAECHI_TEST_MYSQL_URL"}


@pytest.fixture(params=sorted(SQL))
def tables_without_ocr(request):
    """Tables as sink 1.5 created them, without the 1.3 column."""
    url = os.getenv(SQL[request.param])
    if not url:
        pytest.skip(f"{SQL[request.param]} not set")
    from qaechi.sink.targets import open_target

    prefix = f"o{uuid.uuid4().hex[:6]}_"
    t = open_target(url, prefix=prefix)
    t.prepare()
    with t._conn.cursor() as cur:
        cur.execute(f"ALTER TABLE {t.v} DROP COLUMN ocr")
    t._conn.commit()
    yield url, prefix, t
    with t._conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {t.v}")
        cur.execute(f"DROP TABLE IF EXISTS {t.t}")
    t._conn.commit()
    t.close()


def _ocr_of(t, job_id, path):
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT ocr, verified FROM {t.v} WHERE job_id = %s AND path = %s",
                    (job_id, path))
        row = cur.fetchone()
    t._conn.commit()
    return bool(row[0]), bool(row[1])


def test_old_tables_get_the_ocr_column_on_start(tables_without_ocr, event, ocr_extraction):
    from qaechi.sink.targets import open_target

    url, prefix, _ = tables_without_ocr
    t = open_target(url, prefix=prefix)
    t.prepare()
    assert t.ocr_column and t.web_columns
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), ocr_extraction))
    assert _ocr_of(t, job_id, "fields.vendor") == (True, False)
    assert _ocr_of(t, job_id, "lines[0].amount") == (False, True)
    t.close()


def test_without_alter_rights_values_are_written_without_ocr(tables_without_ocr, event,
                                                              ocr_extraction, monkeypatch,
                                                              caplog):
    from qaechi.sink.targets import open_target

    url, prefix, _ = tables_without_ocr
    t = open_target(url, prefix=prefix)
    monkeypatch.setattr(t, "_add_columns",
                        lambda *a: not any(c == "ocr" for _, c, _ in a[-1]))
    t.prepare()
    monkeypatch.undo()
    assert not t.ocr_column and t.web_columns
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), ocr_extraction))
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT verified FROM {t.v} WHERE job_id = %s AND path = %s",
                    (job_id, "fields.vendor"))
        assert not cur.fetchone()[0]  # still never verified
    t._conn.commit()
    t.close()
