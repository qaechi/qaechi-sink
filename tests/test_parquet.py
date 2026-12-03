"""Parquet target: Hive-partitioned files named after Kafka offsets, so a replay overwrites."""

from datetime import datetime, timezone

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pads = pytest.importorskip("pyarrow.dataset")

from qaechi.contracts import ResultEvent  # noqa: E402

from qaechi.sink.record import SinkRecord, ValueRow, build  # noqa: E402
from qaechi.sink.targets import is_batched, open_target  # noqa: E402
from qaechi.sink.targets.parquet import ParquetTarget  # noqa: E402

TOPIC = "qaechi.parse.results"
DONE = datetime(2026, 12, 1, 9, 0, tzinfo=timezone.utc)


def record(job="j-1", run="r1", doc_type="invoice", status="succeeded", values=1) -> SinkRecord:
    return SinkRecord(
        job_id=job, document_id=f"doc-{job}", doc_type=doc_type, status=status,
        result_id="res-1" if status == "succeeded" else None, route="text", groundedness="yes",
        error=None if status == "succeeded" else "boom", attempts=1, finished_at=DONE,
        extraction={"fields": {"total": {"value": 120}}} if status == "succeeded" else None,
        values=[ValueRow(path=f"fields.v{i}", label=None, value_text="120", value_number=120.0,
                         page=2, quote="Total 120", confidence=0.9, verified=True)
                for i in range(values)],
        error_code=None if status == "succeeded" else "timeout", run_id=run)


def url(path) -> str:
    return path.as_uri()


def files(root, dataset):
    return sorted(p.relative_to(root / dataset).as_posix() for p in (root / dataset).rglob("*.parquet"))


def read(root, dataset):
    return pads.dataset(str(root / dataset), format="parquet", partitioning="hive").to_table()


def test_file_url_opens_a_batched_parquet_target(tmp_path):
    target = open_target(url(tmp_path / "lake"))
    assert isinstance(target, ParquetTarget) and is_batched(target)
    target.prepare()
    assert (tmp_path / "lake").is_dir()


def test_write_and_flush(tmp_path):
    root = tmp_path / "lake"
    target = ParquetTarget(url(root))
    target.position(TOPIC, 0, 100)
    target.write(record("j-1", values=2))
    target.position(TOPIC, 0, 101)
    target.write(record("j-2", run=None, doc_type="contract", status="failed", values=0))
    assert not root.exists() or not list(root.rglob("*.parquet"))  # nothing before flush
    target.flush()

    day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    assert files(root, "extractions") == [
        f"run_id=_none/date={day}/doc_type=contract/{TOPIC}-0-00000000000000000100.parquet",
        f"run_id=r1/date={day}/doc_type=invoice/{TOPIC}-0-00000000000000000100.parquet",
    ]
    assert files(root, "extraction_values") == [
        f"run_id=r1/date={day}/doc_type=invoice/{TOPIC}-0-00000000000000000100.parquet"]

    jobs = {r["job_id"]: r for r in read(root, "extractions").to_pylist()}
    assert jobs["j-1"]["status"] == "succeeded" and jobs["j-1"]["finished_at"] == DONE
    assert '"total"' in jobs["j-1"]["extraction"] and jobs["j-1"]["written_at"] is not None
    assert jobs["j-2"]["error_code"] == "timeout" and jobs["j-2"]["extraction"] is None
    values = read(root, "extraction_values").to_pylist()
    assert [v["path"] for v in values] == ["fields.v0", "fields.v1"]
    assert values[0]["page"] == 2 and values[0]["verified"] is True


def test_a_replay_overwrites_the_same_file(tmp_path):
    root = tmp_path / "lake"
    for _ in range(2):  # the sink died before committing and read the batch again
        target = ParquetTarget(url(root))
        for offset, job in ((7, "j-1"), (8, "j-2")):
            target.position(TOPIC, 3, offset)
            target.write(record(job))
        target.flush()

    assert len(files(root, "extractions")) == 1
    assert sorted(read(root, "extractions").column("job_id").to_pylist()) == ["j-1", "j-2"]
    assert not list(root.rglob("*.tmp"))


def test_each_batch_and_kafka_partition_gets_its_own_file(tmp_path):
    root = tmp_path / "lake"
    target = ParquetTarget(url(root))
    target.position(TOPIC, 0, 5)
    target.write(record("j-1"))
    target.position(TOPIC, 1, 9)
    target.write(record("j-2"))
    target.flush()
    target.position(TOPIC, 0, 6)
    target.write(record("j-3"))
    target.flush()
    names = sorted(f.rsplit("/", 1)[1] for f in files(root, "extractions"))
    assert names == [f"{TOPIC}-0-{5:020d}.parquet", f"{TOPIC}-0-{6:020d}.parquet",
                     f"{TOPIC}-1-{9:020d}.parquet"]


def test_empty_flush_writes_nothing(tmp_path):
    target = ParquetTarget(url(tmp_path / "lake"))
    target.position(TOPIC, 0, 1)  # an event that was skipped or sent to the DLQ
    target.flush()
    assert not list(tmp_path.rglob("*.parquet"))


def test_partition_values_are_escaped(tmp_path):
    root = tmp_path / "lake"
    target = ParquetTarget(url(root))
    target.position(TOPIC, 0, 0)
    target.write(record(run="run/2026 12", doc_type="세금"))
    target.flush()
    [path] = files(root, "extractions")
    assert path.startswith("run_id=run%2F2026%2012/")
    assert read(root, "extractions").column("run_id").to_pylist() == ["run/2026 12"]


def test_record_carries_run_id_and_error_code():
    event = ResultEvent.model_validate({
        "specVersion": "1", "jobId": "j-1", "documentId": "d", "docType": "invoice",
        "status": "failed", "resultId": None, "route": None, "groundedness": None,
        "error": "x", "errorCode": "source_not_found", "runId": "r1", "attempts": 1,
        "finishedAt": "2026-12-01T09:00:00+00:00"})
    rec = build(event, None)
    assert (rec.error_code, rec.run_id) == ("source_not_found", "r1")
    assert rec.summary()["errorCode"] == "source_not_found" and rec.summary()["runId"] == "r1"


@pytest.mark.parametrize("bad", ["ftp://x/y", "s3://"])
def test_bad_urls(bad):
    with pytest.raises(ValueError):
        open_target(bad) if bad.startswith("ftp") else ParquetTarget(bad)


def test_s3(monkeypatch):
    moto_server = pytest.importorskip("moto.server")
    boto3 = pytest.importorskip("boto3")
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    try:
        host, port = server._server.server_address[:2]
        endpoint = f"http://{host}:{port}"
        for name, value in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
                            "AWS_REGION": "us-east-1", "QAECHI_S3_ENDPOINT_URL": endpoint}.items():
            monkeypatch.setenv(name, value)
        s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1")
        s3.create_bucket(Bucket="lake")

        missing = open_target("s3://no-such-bucket/qaechi")
        with pytest.raises(RuntimeError, match="bucket not found"):
            missing.prepare()

        target = open_target("s3://lake/qaechi")
        target.prepare()
        target.position(TOPIC, 0, 42)
        target.write(record())
        target.flush()

        keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"])
        assert len(keys) == 2 and all(k.endswith(f"{TOPIC}-0-{42:020d}.parquet") for k in keys)
        assert keys[0].startswith("qaechi/extraction_values/run_id=r1/")
        body = s3.get_object(Bucket="lake", Key=keys[1])["Body"].read()
        table = pq.read_table(pa.BufferReader(body))
        assert table.column("job_id").to_pylist() == ["j-1"]
    finally:
        server.stop()
