"""PostgreSQL target, including Supabase, Neon and managed PostgreSQL.

    QAECHI_SINK_TARGET=postgresql://user:pass@host:5432/db?sslmode=require

Tables (prefix configurable): {prefix}extractions (one row per job) and
{prefix}extraction_values (one row per value, with page, quote and verified flag).
Columns added after a table was created (contracts 1.2: extractions.source_url,
extraction_values.locator; contracts 1.3: extraction_values.ocr; contracts 1.4:
extraction_values.masked) are added on start with ADD COLUMN; without the right to alter the
tables the sink logs a warning and writes without them.
A value read by OCR (ocr = true) is never verified, so it is not embedded either.
On Supabase, enable Row Level Security on both tables before exposing them through the API.

With QAECHI_SINK_VECTORS=on a third table, {prefix}evidence_vectors, holds one pgvector embedding
per verified value: "{docType} {path} {label}: {value}" and its quote (record.evidence_text), for
retrieval with citations. The vectors come from an OpenAI-compatible embeddings API
(embeddings.py), called before the database transaction. A redelivered event only embeds values
whose text changed, so replays cost no API calls.
"""

from __future__ import annotations

import logging
from typing import Any

from .. import telemetry
from ..record import SinkRecord, vector_rows

log = logging.getLogger(__name__)

# pgvector's HNSW index takes at most 2000 dimensions for the vector type.
HNSW_MAX_DIM = 2000


def _literal(vector: list[float]) -> str:
    return "[" + ",".join(repr(float(x)) for x in vector) + "]"


class PostgresTarget:
    name = "postgres"

    def __init__(self, url: str, *, prefix: str = "qaechi_", embed: Any = None,
                 include_unverified: bool = False) -> None:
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
        self.vt = f"{prefix}evidence_vectors"
        # embed(texts) -> vectors, with .dim; None = no evidence vectors.
        self.embed, self.include_unverified = embed, include_unverified
        # False when the tables lack the contracts 1.2, 1.3 or 1.4 columns and could not be altered.
        self.web_columns = True
        self.ocr_column = True
        self.masked_column = True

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
                    written_at   timestamptz NOT NULL DEFAULT now(),
                    source_url   text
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
                    locator      text,
                    ocr          boolean NOT NULL DEFAULT false,
                    masked       boolean NOT NULL DEFAULT false,
                    PRIMARY KEY (job_id, path)
                )""")
            self.web_columns = self._add_columns(
                [(self.t, "source_url", "text"), (self.v, "locator", "text")])
            self.ocr_column = self._add_columns(
                [(self.v, "ocr", "boolean NOT NULL DEFAULT false")])
            self.masked_column = self._add_columns(
                [(self.v, "masked", "boolean NOT NULL DEFAULT false")])
            if self.embed is not None:
                self._prepare_vectors()

    def _missing(self, table: str, column: str) -> bool:
        return self._conn.execute(
            "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass(%s) AND attname = %s "
            "AND NOT attisdropped", (table, column)).fetchone() is None

    def _add_columns(self, wanted: list[tuple[str, str, str]]) -> bool:
        """Add columns that tables from an older sink lack: (table, column, type). False when
        they are missing and could not be added; the sink then writes without them."""
        missing = [(t, c, kind) for t, c, kind in wanted if self._missing(t, c)]
        if not missing:
            return True
        try:
            with self._conn.transaction():  # a savepoint inside prepare's transaction
                for table, column, kind in missing:
                    self._conn.execute(
                        f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {kind}")
        except Exception as exc:  # noqa: BLE001 - no ALTER right: keep writing the old columns
            log.warning("could not add %s (%s: %s); writing without them. Ask an admin to run: %s",
                        ", ".join(f"{t}.{c}" for t, c, _ in missing), type(exc).__name__, exc,
                        "; ".join(f"ALTER TABLE {t} ADD COLUMN {c} {k}" for t, c, k in missing))
            return False
        log.info("added %s", ", ".join(f"{t}.{c}" for t, c, _ in missing))
        return True

    def _prepare_vectors(self) -> None:
        dim = self.embed.dim
        has = self._conn.execute("SELECT 1 FROM pg_extension WHERE extname = 'vector'").fetchone()
        if not has:
            try:
                with self._conn.transaction():
                    self._conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            except Exception as exc:
                raise RuntimeError(
                    "QAECHI_SINK_VECTORS=on needs the pgvector extension. Install pgvector on the server "
                    "and run CREATE EXTENSION vector as an admin (Supabase: Database > Extensions), "
                    f"or turn vectors off ({type(exc).__name__}: {exc})") from exc
        self._conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.vt} (
                job_id      text NOT NULL REFERENCES {self.t} (job_id) ON DELETE CASCADE,
                path        text NOT NULL,
                document_id text NOT NULL,
                doc_type    text NOT NULL,
                run_id      text,
                page        integer,
                content     text NOT NULL,
                verified    boolean NOT NULL,
                embedding   vector({dim}) NOT NULL,
                PRIMARY KEY (job_id, path)
            )""")
        found = self._conn.execute(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = to_regclass(%s) AND attname = 'embedding'", (self.vt,)).fetchone()
        if found and found[0] != f"vector({dim})":
            raise RuntimeError(f"{self.vt}.embedding is {found[0]} but QAECHI_SINK_EMBEDDING_DIM is {dim}. "
                               "Use another QAECHI_SINK_TABLE_PREFIX for the new model, or drop the table")
        self._conn.execute(f"CREATE INDEX IF NOT EXISTS {self.vt}_document_idx ON {self.vt} (document_id)")
        if dim <= HNSW_MAX_DIM:
            self._conn.execute(f"""
                CREATE INDEX IF NOT EXISTS {self.vt}_embedding_idx
                    ON {self.vt} USING hnsw (embedding vector_cosine_ops)""")
        else:
            log.warning("%s: %d dimensions is over the HNSW limit (%d), so searches scan the table. "
                        "Pick a model or size of at most %d for an index", self.vt, dim, HNSW_MAX_DIM,
                        HNSW_MAX_DIM)

    def _vectors_to_write(self, r: SinkRecord) -> tuple[list[tuple[Any, str]], list[tuple[Any, str]], list]:
        """Split the values to index into (changed, unchanged) and embed the changed ones."""
        rows = vector_rows(r, self.include_unverified)
        with self._conn.transaction():
            stored = dict(self._conn.execute(f"SELECT path, content FROM {self.vt} WHERE job_id = %s",
                                             (r.job_id,)).fetchall())
        changed = [(v, text) for v, text in rows if stored.get(v.path) != text]
        unchanged = [(v, text) for v, text in rows if stored.get(v.path) == text]
        vectors = self.embed([text for _, text in changed]) if changed else []
        return changed, unchanged, vectors

    def _write_vectors(self, r: SinkRecord, changed: list, unchanged: list, vectors: list) -> None:
        keep = [v.path for v, _ in changed + unchanged]
        self._conn.execute(f"DELETE FROM {self.vt} WHERE job_id = %s AND NOT (path = ANY(%s::text[]))",
                           (r.job_id, keep))
        with self._conn.cursor() as cur:
            if changed:
                cur.executemany(
                    f"INSERT INTO {self.vt} (job_id, path, document_id, doc_type, run_id, page, content, "
                    "verified, embedding) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s::vector) "
                    "ON CONFLICT (job_id, path) DO UPDATE SET document_id = EXCLUDED.document_id, "
                    "doc_type = EXCLUDED.doc_type, run_id = EXCLUDED.run_id, page = EXCLUDED.page, "
                    "content = EXCLUDED.content, verified = EXCLUDED.verified, embedding = EXCLUDED.embedding",
                    [(r.job_id, v.path, r.document_id, r.doc_type, r.run_id, v.page, text, v.verified,
                      _literal(vec)) for (v, text), vec in zip(changed, vectors, strict=True)])
            if unchanged:
                cur.executemany(
                    f"UPDATE {self.vt} SET document_id = %s, doc_type = %s, run_id = %s, page = %s, "
                    "verified = %s WHERE job_id = %s AND path = %s",
                    [(r.document_id, r.doc_type, r.run_id, v.page, v.verified, r.job_id, v.path)
                     for v, _ in unchanged])

    def write(self, r: SinkRecord) -> None:
        # Embed first: a slow or failing API must not hold a database transaction open.
        vecs = self._vectors_to_write(r) if self.embed is not None else None
        web, ocr, masked = self.web_columns, self.ocr_column, self.masked_column
        with self._conn.transaction():
            self._conn.execute(f"""
                INSERT INTO {self.t} (job_id, document_id, doc_type, status, result_id, route,
                                      groundedness, error, attempts, finished_at, extraction
                                      {", source_url" if web else ""})
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s{", %s" if web else ""})
                ON CONFLICT (job_id) DO UPDATE SET
                    status = EXCLUDED.status, result_id = EXCLUDED.result_id,
                    route = EXCLUDED.route, groundedness = EXCLUDED.groundedness,
                    error = EXCLUDED.error, attempts = EXCLUDED.attempts,
                    finished_at = EXCLUDED.finished_at, extraction = EXCLUDED.extraction,
                    {"source_url = EXCLUDED.source_url," if web else ""}
                    written_at = now()""",
                (r.job_id, r.document_id, r.doc_type, r.status, r.result_id, r.route,
                 r.groundedness, r.error, r.attempts, r.finished_at,
                 self._jsonb(r.extraction) if r.extraction is not None else None,
                 *((r.source_url,) if web else ())))
            self._conn.execute(f"DELETE FROM {self.v} WHERE job_id = %s", (r.job_id,))
            if r.values:
                with self._conn.cursor() as cur:
                    cur.executemany(
                        f"INSERT INTO {self.v} (job_id, path, label, value_text, value_number, "
                        f"page, quote, confidence, verified{', locator' if web else ''}"
                        f"{', ocr' if ocr else ''}{', masked' if masked else ''}) "
                        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s{', %s' if web else ''}"
                        f"{', %s' if ocr else ''}{', %s' if masked else ''})",
                        [(r.job_id, v.path, v.label, v.value_text, v.value_number, v.page, v.quote,
                          v.confidence, v.verified, *((v.locator,) if web else ()),
                          *((v.ocr,) if ocr else ()), *((v.masked,) if masked else ()))
                         for v in r.values])
            if vecs is not None:
                self._write_vectors(r, *vecs)
        if vecs:
            telemetry.vectors(self.name, len(vecs[0]))

    def close(self) -> None:
        self._conn.close()
        if self.embed is not None and hasattr(self.embed, "close"):
            self.embed.close()
