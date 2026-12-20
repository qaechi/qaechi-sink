"""MySQL target: MySQL 8.4+, MariaDB 11+, Amazon Aurora MySQL.

    QAECHI_SINK_TARGET=mysql://user:pass@host:3306/db        (?ssl=true for managed services)

Columns added after a table was created (contracts 1.2: extractions.source_url,
extraction_values.locator) are added on start; without the ALTER right the sink logs a warning
and writes without them.
"""

from __future__ import annotations

import json
import logging
from datetime import timezone
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ..record import SinkRecord

log = logging.getLogger(__name__)


def connect_args(url: str) -> dict[str, Any]:
    parts = urlsplit(url)
    args: dict[str, Any] = {
        "host": parts.hostname or "localhost", "port": parts.port or 3306,
        "user": unquote(parts.username or ""), "password": unquote(parts.password or ""),
        "database": parts.path.lstrip("/") or None, "charset": "utf8mb4", "autocommit": False,
    }
    query = {k: v[-1] for k, v in parse_qs(parts.query).items()}
    if query.get("ssl", "").lower() in ("1", "true", "required", "require"):
        args.update(ssl={"ca": None}, ssl_verify_cert=True, ssl_verify_identity=True)
    return args


class MySQLTarget:
    name = "mysql"

    def __init__(self, url: str, *, prefix: str = "qaechi_") -> None:
        try:
            import pymysql
        except ImportError as exc:
            raise RuntimeError("a mysql:// target needs: pip install 'qaechi-sink[mysql]'") from exc
        self._conn: Any = pymysql.connect(**connect_args(url))
        self.t = f"{prefix}extractions"
        self.v = f"{prefix}extraction_values"
        # False when the tables lack the contracts 1.2, 1.3 or 1.4 columns and could not be altered.
        self.web_columns = True
        self.ocr_column = True
        self.masked_column = True

    def prepare(self) -> None:
        with self._conn.cursor() as cur:
            cur.execute("SELECT GET_LOCK('qaechi_sink_schema', 30)")
            try:
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {self.t} (
                        job_id       VARCHAR(200) NOT NULL PRIMARY KEY,
                        document_id  VARCHAR(200) NOT NULL,
                        doc_type     VARCHAR(64)  NOT NULL,
                        status       VARCHAR(16)  NOT NULL,
                        result_id    VARCHAR(64),
                        route        VARCHAR(16),
                        groundedness VARCHAR(16),
                        error        TEXT,
                        attempts     INT NOT NULL DEFAULT 0,
                        finished_at  DATETIME(6),
                        extraction   JSON,
                        written_at   DATETIME(6) NOT NULL,
                        source_url   TEXT,
                        KEY {self.t}_document_idx (document_id, finished_at)
                    ) CHARACTER SET utf8mb4""")
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {self.v} (
                        job_id       VARCHAR(200) NOT NULL,
                        path         VARCHAR(255) NOT NULL,
                        label        TEXT,
                        value_text   TEXT,
                        value_number DOUBLE,
                        page         INT,
                        quote        TEXT,
                        confidence   FLOAT NOT NULL,
                        verified     BOOLEAN NOT NULL,
                        locator      TEXT,
                        ocr          BOOLEAN NOT NULL DEFAULT FALSE,
                        masked       BOOLEAN NOT NULL DEFAULT FALSE,
                        PRIMARY KEY (job_id, path),
                        CONSTRAINT {self.v}_job_fk FOREIGN KEY (job_id)
                            REFERENCES {self.t} (job_id) ON DELETE CASCADE
                    ) CHARACTER SET utf8mb4""")
                self.web_columns = self._add_columns(
                    cur, [(self.t, "source_url", "TEXT"), (self.v, "locator", "TEXT")])
                self.ocr_column = self._add_columns(
                    cur, [(self.v, "ocr", "BOOLEAN NOT NULL DEFAULT FALSE")])
                self.masked_column = self._add_columns(
                    cur, [(self.v, "masked", "BOOLEAN NOT NULL DEFAULT FALSE")])
            finally:
                cur.execute("SELECT RELEASE_LOCK('qaechi_sink_schema')")
        self._conn.commit()

    def _add_columns(self, cur: Any, wanted: list[tuple[str, str, str]]) -> bool:
        """Add columns that tables from an older sink lack: (table, column, type). False when
        they are missing and could not be added; the sink then writes without them."""
        missing = []
        for table, column, kind in wanted:
            cur.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() "
                        "AND table_name = %s AND column_name = %s", (table, column))
            if cur.fetchone() is None:
                missing.append((table, column, kind))
        if not missing:
            return True
        try:
            for table, column, kind in missing:
                cur.execute(f"ALTER TABLE {table} ADD COLUMN {column} {kind}")
        except Exception as exc:  # noqa: BLE001 - no ALTER right: keep writing the old columns
            log.warning("could not add %s (%s: %s); writing without them. Ask an admin to run: %s",
                        ", ".join(f"{t}.{c}" for t, c, _ in missing), type(exc).__name__, exc,
                        "; ".join(f"ALTER TABLE {t} ADD COLUMN {c} {k}" for t, c, k in missing))
            return False
        log.info("added %s", ", ".join(f"{t}.{c}" for t, c, _ in missing))
        return True

    def write(self, r: SinkRecord) -> None:
        self._conn.ping(reconnect=True)
        finished = (r.finished_at.astimezone(timezone.utc).replace(tzinfo=None)
                    if r.finished_at else None)
        web, ocr, masked = self.web_columns, self.ocr_column, self.masked_column
        try:
            with self._conn.cursor() as cur:
                cur.execute(f"""
                    INSERT INTO {self.t} (job_id, document_id, doc_type, status, result_id, route,
                        groundedness, error, attempts, finished_at, extraction, written_at
                        {", source_url" if web else ""})
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(6)
                        {", %s" if web else ""})
                    ON DUPLICATE KEY UPDATE status = VALUES(status), result_id = VALUES(result_id),
                        route = VALUES(route), groundedness = VALUES(groundedness),
                        error = VALUES(error), attempts = VALUES(attempts),
                        finished_at = VALUES(finished_at), extraction = VALUES(extraction),
                        {"source_url = VALUES(source_url)," if web else ""}
                        written_at = UTC_TIMESTAMP(6)""",
                    (r.job_id, r.document_id, r.doc_type, r.status, r.result_id, r.route,
                     r.groundedness, r.error, r.attempts, finished,
                     json.dumps(r.extraction, ensure_ascii=False) if r.extraction is not None else None,
                     *((r.source_url,) if web else ())))
                cur.execute(f"DELETE FROM {self.v} WHERE job_id = %s", (r.job_id,))
                if r.values:
                    cur.executemany(
                        f"INSERT INTO {self.v} (job_id, path, label, value_text, value_number, page, "
                        f"quote, confidence, verified{', locator' if web else ''}"
                        f"{', ocr' if ocr else ''}{', masked' if masked else ''}) "
                        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s{', %s' if web else ''}"
                        f"{', %s' if ocr else ''}{', %s' if masked else ''})",
                        [(r.job_id, v.path, v.label, v.value_text, v.value_number, v.page, v.quote,
                          v.confidence, v.verified, *((v.locator,) if web else ()),
                          *((v.ocr,) if ocr else ()), *((v.masked,) if masked else ()))
                         for v in r.values])
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise

    def close(self) -> None:
        self._conn.close()
