"""contracts 1.2: provenance.locator per value and sourceUrl per job."""

import os
import uuid

import pytest
from qaechi.contracts import Extraction

from qaechi.sink import record

URL = "https://www.example.org/notice/view?id=7"


@pytest.fixture
def web_extraction(extraction) -> Extraction:
    body = extraction.model_dump(mode="json", by_alias=True)
    body["sourceUrl"] = URL
    body["fields"]["vendor"]["provenance"]["locator"] = "#vendor"
    return Extraction.model_validate(body)


def test_record_carries_locator_and_source_url(event, web_extraction):
    rec = record.build(event, web_extraction)
    assert rec.source_url == URL and rec.summary()["sourceUrl"] == URL
    by_path = {v.path: v for v in rec.values}
    assert by_path["fields.vendor"].locator == "#vendor"
    assert by_path["fields.po"].locator is None
    assert rec.extraction["sourceUrl"] == URL


def test_results_without_the_new_fields_still_build(event, extraction):
    rec = record.build(event, extraction)
    assert rec.source_url is None and all(v.locator is None for v in rec.values)
    assert record.build(event, None).source_url is None


def test_parquet_writes_the_new_columns(tmp_path, event, web_extraction):
    pq = pytest.importorskip("pyarrow.parquet")
    from qaechi.sink.targets.parquet import ParquetTarget

    t = ParquetTarget(f"file:///{tmp_path.as_posix().lstrip('/')}")
    t.prepare()
    t.write(record.build(event, web_extraction))
    t.flush()
    [jobs] = list((tmp_path / "extractions").rglob("*.parquet"))
    [values] = list((tmp_path / "extraction_values").rglob("*.parquet"))
    assert pq.read_table(jobs).column("source_url").to_pylist() == [URL]
    locators = dict(zip(*(pq.read_table(values).column(c).to_pylist() for c in ("path", "locator"))))
    assert locators["fields.vendor"] == "#vendor" and locators["total"] is None


SQL = {"postgres": "QAECHI_TEST_POSTGRES_URL", "mysql": "QAECHI_TEST_MYSQL_URL"}


@pytest.fixture(params=sorted(SQL))
def old_tables(request):
    """Tables as sink 1.4 created them, without the 1.2 columns."""
    url = os.getenv(SQL[request.param])
    if not url:
        pytest.skip(f"{SQL[request.param]} not set")
    from qaechi.sink.targets import open_target

    prefix = f"old{uuid.uuid4().hex[:6]}_"
    t = open_target(url, prefix=prefix)
    t.prepare()
    with t._conn.cursor() as cur:
        cur.execute(f"ALTER TABLE {t.t} DROP COLUMN source_url")
        cur.execute(f"ALTER TABLE {t.v} DROP COLUMN locator")
    t._conn.commit()
    yield url, prefix, t
    with t._conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {t.v}")
        cur.execute(f"DROP TABLE IF EXISTS {t.t}")
    t._conn.commit()
    t.close()


def test_old_tables_get_the_new_columns_on_start(old_tables, event, web_extraction):
    from qaechi.sink.targets import open_target

    url, prefix, _ = old_tables
    t = open_target(url, prefix=prefix)
    t.prepare()
    assert t.web_columns
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), web_extraction))
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT source_url FROM {t.t} WHERE job_id = %s", (job_id,))
        assert cur.fetchone()[0] == URL
        cur.execute(f"SELECT locator FROM {t.v} WHERE job_id = %s AND path = %s",
                    (job_id, "fields.vendor"))
        assert cur.fetchone()[0] == "#vendor"
    t._conn.commit()
    t.close()


def test_without_alter_rights_the_old_columns_are_written(old_tables, event, web_extraction,
                                                          monkeypatch, caplog):
    from qaechi.sink.targets import open_target

    url, prefix, _ = old_tables
    t = open_target(url, prefix=prefix)
    real = t._conn.cursor if t.name == "mysql" else None

    def refuse(sql, *args, **kwargs):
        if "ALTER TABLE" in str(sql):
            raise PermissionError("permission denied to alter table")
        return original(sql, *args, **kwargs)

    if t.name == "postgres":
        original = t._conn.execute
        monkeypatch.setattr(t._conn, "execute", refuse)
    else:
        class Cursor:
            def __init__(self):
                self.c = real()

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self.c.close()

            def execute(self, sql, *args):
                if "ALTER TABLE" in sql:
                    raise PermissionError("ALTER command denied")
                return self.c.execute(sql, *args)

            def __getattr__(self, name):
                return getattr(self.c, name)

        original = None
        monkeypatch.setattr(t._conn, "cursor", Cursor)
    t.prepare()
    monkeypatch.undo()
    assert not t.web_columns and "could not add" in caplog.text
    job_id = f"it-{uuid.uuid4()}"
    t.write(record.build(event.model_copy(update={"job_id": job_id}), web_extraction))
    with t._conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {t.v} WHERE job_id = %s", (job_id,))
        assert cur.fetchone()[0] == 5
    t._conn.commit()
    t.close()
