"""Parquet files in object storage or a folder, for a data lake, DuckDB, Athena or Spark.

    QAECHI_SINK_TARGET=s3://qaechi-lake/extractions      (MinIO, R2: also QAECHI_S3_ENDPOINT_URL)
    QAECHI_SINK_TARGET=file:///data/lake

Two datasets under the root, Hive-style partitions:

    {root}/extractions/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet
    {root}/extraction_values/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet

run_id is the batch run from the result event, or `_none` for jobs outside a run; date is the
day the batch was written (UTC). The partition keys are the same for every file, so readers can
use them as columns.

A batched target: write() collects, flush() writes one file per dataset, partition and Kafka
partition, named {topic}-{partition}-{first offset}.parquet. After a restart the sink reads again
from the last committed offset, so the same first offset names the same file and it is
overwritten, not duplicated. Each file is written whole and appears at once (one S3 upload, or a
rename on disk). A job's result event can still arrive twice at different offsets (a redelivered
job); readers keep the row with the latest written_at per job_id.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote, urlparse

from .. import config
from ..record import SinkRecord

NO_RUN = "_none"


def _key(value: str) -> str:
    # Hive partition values are percent-encoded; keep them readable for the usual ids.
    return quote(value, safe="-_.:") or NO_RUN


class ParquetTarget:
    name = "parquet"
    batched = True

    def __init__(self, url: str) -> None:
        try:
            import pyarrow as pa
            import pyarrow.fs as pafs
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RuntimeError("an s3:// or file:// target needs: pip install 'qaechi-sink[parquet]'") \
                from exc
        self._pa, self._pq = pa, pq
        parsed = urlparse(url)
        if parsed.scheme == "file":
            self.fs: Any = pafs.LocalFileSystem()
            root = parsed.path
            # file:///C:/lake on Windows parses to /C:/lake
            if os.name == "nt" and len(root) > 2 and root[0] == "/" and root[2] == ":":
                root = root[1:]
            self.root = root.rstrip("/")
            self._local = True
        elif parsed.scheme == "s3":
            if not parsed.netloc:
                raise ValueError("QAECHI_SINK_TARGET: s3:// needs a bucket, e.g. s3://lake/qaechi")
            self.fs = pafs.S3FileSystem(**_s3_options(config.s3_endpoint_url()))
            self.root = f"{parsed.netloc}{parsed.path}".rstrip("/")
            self._local = False
        else:
            raise ValueError(f"not a Parquet target: {url}")
        if not self.root:
            raise ValueError("QAECHI_SINK_TARGET: the Parquet root is empty")
        # (dataset, partition dir, topic, Kafka partition) -> rows
        self._rows: dict[tuple[str, str, str, int], list[dict[str, Any]]] = {}
        self._first: dict[tuple[str, int], int] = {}
        self._at: tuple[str, int, int] | None = None

    # -- runner hooks ------------------------------------------------------------------------
    def prepare(self) -> None:
        """Fail early on a wrong bucket or missing credentials, before consuming anything."""
        if self._local:
            os.makedirs(self.root, exist_ok=True)
            return
        info = self.fs.get_file_info(self.root.split("/", 1)[0])
        if info.type == self._pa.fs.FileType.NotFound:
            raise RuntimeError(f"bucket not found: {self.root.split('/', 1)[0]}")

    def position(self, topic: str, partition: int, offset: int) -> None:
        """The Kafka position of the event about to be written (called by the runner)."""
        self._at = (topic, partition, offset)
        self._first.setdefault((topic, partition), offset)

    def write(self, record: SinkRecord) -> None:
        topic, partition, _ = self._at or ("", -1, -1)
        written = datetime.now(timezone.utc)
        run = record.run_id or NO_RUN
        part = f"run_id={_key(run)}/date={written:%Y-%m-%d}/doc_type={_key(record.doc_type)}"
        self._rows.setdefault(("extractions", part, topic, partition), []).append({
            "job_id": record.job_id, "document_id": record.document_id, "doc_type": record.doc_type,
            "run_id": record.run_id, "status": record.status, "result_id": record.result_id,
            "route": record.route, "groundedness": record.groundedness, "error": record.error,
            "error_code": record.error_code, "attempts": record.attempts,
            "finished_at": record.finished_at,
            "extraction": json.dumps(record.extraction, ensure_ascii=False)
            if record.extraction is not None else None,
            "source_url": record.source_url,
        })
        values = self._rows.setdefault(("extraction_values", part, topic, partition), [])
        for v in record.values:
            values.append({
                "job_id": record.job_id, "document_id": record.document_id,
                "doc_type": record.doc_type, "run_id": record.run_id, "path": v.path,
                "label": v.label, "value_text": v.value_text, "value_number": v.value_number,
                "page": v.page, "quote": v.quote, "confidence": v.confidence, "verified": v.verified,
                "locator": v.locator, "ocr": v.ocr, "masked": v.masked,
            })

    def flush(self) -> None:
        if not self._rows:
            self._first.clear()
            return
        written = datetime.now(timezone.utc)
        for (dataset, part, topic, partition), rows in self._rows.items():
            if not rows:
                continue
            first = self._first.get((topic, partition))
            # Without a Kafka position (a target used on its own) the name cannot repeat.
            name = (f"{topic}-{partition}-{first:020d}.parquet" if first is not None
                    else f"manual-{uuid.uuid4().hex}.parquet")
            for row in rows:
                row["written_at"] = written
            schema = EXTRACTIONS if dataset == "extractions" else VALUES
            table = self._pa.Table.from_pylist(rows, schema=schema(self._pa))
            self._put(f"{self.root}/{dataset}/{part}/{name}", table)
        self._rows.clear()
        self._first.clear()
        self._at = None

    def close(self) -> None:
        pass

    # -- files ----------------------------------------------------------------------------
    def _put(self, path: str, table: Any) -> None:
        if self._local:
            # Plain os calls: pyarrow's local filesystem decodes the %XX in partition values.
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = f"{path}.{uuid.uuid4().hex[:8]}.tmp"
            with open(tmp, "wb") as f:
                self._pq.write_table(table, f, compression="zstd")
            os.replace(tmp, path)  # atomic on one filesystem, also over an existing file
            return
        # S3 has no directories; create_dir would only leave empty marker objects.
        buf = self._pa.BufferOutputStream()
        self._pq.write_table(table, buf, compression="zstd")
        with self.fs.open_output_stream(path) as out:  # the object appears when the upload ends
            out.write(buf.getvalue())


def _s3_options(endpoint: str | None) -> dict[str, Any]:
    opts: dict[str, Any] = {}
    region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    if region:
        opts["region"] = region
    if endpoint:
        parsed = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
        opts["endpoint_override"] = parsed.netloc
        opts["scheme"] = parsed.scheme or "https"
        opts.setdefault("region", "us-east-1")
    return opts


def EXTRACTIONS(pa: Any) -> Any:  # noqa: N802 - a schema, read like a constant
    return pa.schema([
        ("job_id", pa.string()), ("document_id", pa.string()), ("doc_type", pa.string()),
        ("run_id", pa.string()), ("status", pa.string()), ("result_id", pa.string()),
        ("route", pa.string()), ("groundedness", pa.string()), ("error", pa.string()),
        ("error_code", pa.string()), ("attempts", pa.int32()),
        ("finished_at", pa.timestamp("us", tz="UTC")), ("extraction", pa.string()),
        ("written_at", pa.timestamp("us", tz="UTC")),
        # contracts 1.2. Files written by sink 1.4 or older lack it: read with union_by_name.
        ("source_url", pa.string()),
    ])


def VALUES(pa: Any) -> Any:  # noqa: N802
    return pa.schema([
        ("job_id", pa.string()), ("document_id", pa.string()), ("doc_type", pa.string()),
        ("run_id", pa.string()), ("path", pa.string()), ("label", pa.string()),
        ("value_text", pa.string()), ("value_number", pa.float64()), ("page", pa.int32()),
        ("quote", pa.string()), ("confidence", pa.float64()), ("verified", pa.bool_()),
        ("written_at", pa.timestamp("us", tz="UTC")),
        ("locator", pa.string()),  # contracts 1.2
        ("ocr", pa.bool_()),  # contracts 1.3. Older files lack it: read with union_by_name.
        ("masked", pa.bool_()),  # contracts 1.4
    ])
