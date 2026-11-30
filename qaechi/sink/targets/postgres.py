"""PostgreSQL target, including Supabase, Neon and managed PostgreSQL.

    QAECHI_SINK_TARGET=postgresql://user:pass@host:5432/db?sslmode=require

Tables (prefix configurable): {prefix}extractions (one row per job) and
{prefix}extraction_values (one row per value, with page, quote and verified flag).
On Supabase, enable Row Level Security on both tables before exposing them through the API.
"""

from __future__ import annotations

from typing import Any

from ..record import SinkRecord


class PostgresTarget:
    name = "postgres"

    def __init__(self, url: str, *, prefix: str = "qaechi_") -> None:
        try:
            import psycopg
            from psycopg.types.json import Jsonb
        except ImportError as exc:
            raise RuntimeError("a postgresql:// target needs: pip install 'qaechi-sink[postgres]'") from exc
        self._jsonb = Jsonb
        # prepare_threshold=None keeps transaction-mode poolers (Supabase pooler, PgBouncer) working.
        self._conn: Any = psycopg.connect(url, prepare_threshold=None)
        self.t = f"{prefix}extractions"
        self.v = f"{prefix}extraction_values"

    def prepare(self) -> None:
        with self._conn.transaction():
            self._conn.execute("SELECT pg_advisory_xact_lock(hashtext('qaechi_sink_schema'))")
            self._conn.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.t} (
                    job_id       text PRIMARY KEY,
                    document_id  text NOT NULL,
                    doc_type     text NOT NULL,
                    status       text NOT NULL,
                    result_id    text,
                    route        text,
                    groundedness text,
                    error        text,
                    attempts     integer NOT NULL DEFAULT 0,
                    finished_at  timestamptz,
                    extraction   jsonb,
                    written_at   timestamptz NOT NULL DEFAULT now()
                )""")
            self._conn.execute(f"""
                CREATE INDEX IF NOT EXISTS {self.t}_document_idx
                    ON {self.t} (document_id, finished_at DESC)""")
            self._conn.execute(f"""
                CREATE TABLE IF NOT EXISTS {self.v} (
                    job_id       text NOT NULL REFERENCES {self.t} (job_id) ON DELETE CASCADE,
                    path         text NOT NULL,
                    label        text,
                    value_text   text,
                    value_number double precision,
                    page         integer,
                    quote        text,
                    confidence   real NOT NULL,
                    verified     boolean NOT NULL,
                    PRIMARY KEY (job_id, path)
                )""")

    def write(self, r: SinkRecord) -> None:
        with self._conn.transaction():
            self._conn.execute(f"""
                INSERT INTO {self.t} (job_id, document_id, doc_type, status, result_id, route,
                                      groundedness, error, attempts, finished_at, extraction)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (job_id) DO UPDATE SET
                    status = EXCLUDED.status, result_id = EXCLUDED.result_id,
                    route = EXCLUDED.route, groundedness = EXCLUDED.groundedness,
                    error = EXCLUDED.error, attempts = EXCLUDED.attempts,
                    finished_at = EXCLUDED.finished_at, extraction = EXCLUDED.extraction,
                    written_at = now()""",
                (r.job_id, r.document_id, r.doc_type, r.status, r.result_id, r.route,
                 r.groundedness, r.error, r.attempts, r.finished_at,
                 self._jsonb(r.extraction) if r.extraction is not None else None))
            self._conn.execute(f"DELETE FROM {self.v} WHERE job_id = %s", (r.job_id,))
            if r.values:
                with self._conn.cursor() as cur:
                    cur.executemany(
                        f"INSERT INTO {self.v} (job_id, path, label, value_text, value_number, "
                        "page, quote, confidence, verified) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        [(r.job_id, v.path, v.label, v.value_text, v.value_number, v.page, v.quote,
                          v.confidence, v.verified) for v in r.values])

    def close(self) -> None:
        self._conn.close()
