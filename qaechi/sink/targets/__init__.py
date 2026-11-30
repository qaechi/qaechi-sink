"""Where records go. Pick one with the URL scheme of QAECHI_SINK_TARGET.

    postgresql://  PostgreSQL, Supabase, Neon, Amazon RDS and Aurora PostgreSQL   [postgres]
    mysql://       MySQL, MariaDB, Amazon Aurora MySQL                             [mysql]
    mongodb://     MongoDB, MongoDB Atlas (mongodb+srv://), Amazon DocumentDB      [mongodb]
    https://       Any HTTPS endpoint, signed with HMAC-SHA256                     (built in)

Every target is idempotent: writing the same job twice leaves one row per job and per value.
To add your own, implement `Target` and pass it to `qaechi.sink.runner.run(target=...)`.
"""

from __future__ import annotations

from typing import Protocol

from ..record import SinkRecord


class Target(Protocol):
    name: str

    def prepare(self) -> None:
        """Create tables, collections or indexes if missing. Safe to call every start."""

    def write(self, record: SinkRecord) -> None:
        """Upsert one job and replace its values. Raise to retry."""

    def close(self) -> None: ...


def open_target(url: str, *, prefix: str = "qaechi_") -> Target:
    scheme = url.split("://", 1)[0].lower()
    if scheme in ("postgres", "postgresql"):
        from .postgres import PostgresTarget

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
    raise ValueError(f"QAECHI_SINK_TARGET: unsupported scheme {scheme}:// "
                     "(use postgresql://, mysql://, mongodb:// or https://)")
