"""MongoDB target: MongoDB 7+, MongoDB Atlas, Amazon DocumentDB.

    QAECHI_SINK_TARGET=mongodb+srv://user:pass@cluster.example.net/qaechi

One document per job in {prefix}extractions, with `_id` = jobId and the values embedded.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any

from ..record import SinkRecord


class MongoTarget:
    name = "mongodb"

    def __init__(self, url: str, *, prefix: str = "qaechi_") -> None:
        try:
            from pymongo import MongoClient
        except ImportError as exc:
            raise RuntimeError("a mongodb:// target needs: pip install 'qaechi-sink[mongodb]'") from exc
        self._client: Any = MongoClient(url, tz_aware=True, appname="qaechi-sink")
        self._col = self._client.get_default_database(default="qaechi")[f"{prefix}extractions"]

    def prepare(self) -> None:
        self._col.create_index([("document_id", 1), ("finished_at", -1)],
                               name="document_idx")
        self._col.create_index([("values.path", 1)], name="value_path_idx")

    def write(self, r: SinkRecord) -> None:
        self._col.replace_one({"_id": r.job_id}, {
            "document_id": r.document_id, "doc_type": r.doc_type, "status": r.status,
            "result_id": r.result_id, "route": r.route, "groundedness": r.groundedness,
            "error": r.error, "attempts": r.attempts, "finished_at": r.finished_at,
            "extraction": r.extraction, "values": [asdict(v) for v in r.values],
            "source_url": r.source_url,
            "written_at": datetime.now(timezone.utc),
        }, upsert=True)

    def close(self) -> None:
        self._client.close()
