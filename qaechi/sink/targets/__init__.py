"""Where records go. Pick one with the URL scheme of QAECHI_SINK_TARGET.

    postgresql://  PostgreSQL, Supabase, Neon, Amazon RDS and Aurora PostgreSQL   [postgres]
                   + QAECHI_SINK_VECTORS=on: pgvector evidence vectors for RAG      [vectors]
    mysql://       MySQL, MariaDB, Amazon Aurora MySQL                             [mysql]
    mongodb://     MongoDB, MongoDB Atlas (mongodb+srv://), Amazon DocumentDB      [mongodb]
    https://       Any HTTPS endpoint, signed with HMAC-SHA256                     (built in)
    s3://          Parquet files in S3, MinIO, R2 or GCS (S3 API)                  [parquet]
    file://        Parquet files in a local or mounted folder                      [parquet]

Every database target is idempotent: writing the same job twice leaves one row per job and per
value. Parquet files are append-only: readers keep the latest written_at per job (parquet.py).
To add your own, implement `Target` and pass it to `qaechi.sink.runner.run(target=...)`.

A target that cannot write one record at a time (a Parquet file, a bulk load) sets
`batched = True`: `write()` then only collects the record, and `flush()` writes everything
collected so far. The runner calls `flush()` every QAECHI_SINK_BATCH_SIZE events or
QAECHI_SINK_BATCH_SECONDS, on a rebalance and on shutdown, and commits the offsets only after
`flush()` returned. Targets without `batched` are written and committed one event at a time.
A batched target may also have `position(topic, partition, offset)`, called before each event,
to name its output after the Kafka offsets so a replay overwrites instead of duplicating.
"""

from __future__ import annotations

from typing import Protocol

from ..record import SinkRecord


class Target(Protocol):
    name: str

    def prepare(self) -> None:
        """Create tables, collections or indexes if missing. Safe to call every start."""

    def write(self, record: SinkRecord) -> None:
        """Upsert one job and replace its values. Raise to retry.
        A batched target only collects the record here."""

    def close(self) -> None: ...


def is_batched(target: Target) -> bool:
    """`batched` and `flush()` are optional, so targets written for 1.0 keep working."""
    return bool(getattr(target, "batched", False)) and callable(getattr(target, "flush", None))


def open_target(url: str, *, prefix: str = "qaechi_") -> Target:
    scheme = url.split("://", 1)[0].lower()
    if scheme in ("postgres", "postgresql"):
        from .. import config
        from .postgres import PostgresTarget

        if config.vectors():
            from ..embeddings import Embedder

            return PostgresTarget(url, prefix=prefix, embed=Embedder.from_env(),
                                  include_unverified=config.vectors_include_unverified())
        return PostgresTarget(url, prefix=prefix)
    if scheme in ("mysql", "mariadb", "mysql+pymysql"):
        from .mysql import MySQLTarget

        return MySQLTarget(url, prefix=prefix)
    if scheme in ("mongodb", "mongodb+srv"):
        from .mongodb import MongoTarget

        return MongoTarget(url, prefix=prefix)
    if scheme in ("https", "http"):
        from .webhook import WebhookTarget

        return WebhookTarget(url)
    if scheme in ("s3", "file"):
        from .parquet import ParquetTarget

        return ParquetTarget(url)
    raise ValueError(f"QAECHI_SINK_TARGET: unsupported scheme {scheme}:// "
                     "(use postgresql://, mysql://, mongodb://, https://, s3:// or file://)")
