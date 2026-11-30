from datetime import datetime, timezone

import pytest
from qaechi.contracts import Extraction, ResultEvent

NOW = datetime(2026, 11, 30, 9, 12, 44, tzinfo=timezone.utc)


@pytest.fixture
def extraction() -> Extraction:
    return Extraction.model_validate({
        "id": "r-1", "jobId": "j-1", "documentId": "inv-42", "docType": "invoice",
        "route": "llm", "createdAt": NOW.isoformat(), "groundedness": "yes",
        "fields": {
            "vendor": {"value": "ACME Ltd", "confidence": 0.9,
                       "provenance": {"documentId": "inv-42", "page": 1, "quote": "ACME Ltd"}},
            "due": {"value": None, "confidence": 0.0},
            "po": {"value": "PO-7", "confidence": 0.6,
                   "provenance": {"documentId": "inv-42", "page": 2, "quote": "PO 7"}},
        },
        "lines": [{"label": "Design", "amount": {"value": 1200, "confidence": 0.8,
                   "provenance": {"documentId": "inv-42", "page": 1, "quote": "1,200"}}}],
        "total": {"value": 1200.0, "confidence": 0.8,
                  "provenance": {"documentId": "inv-42", "page": 1, "quote": "Total 1,200"}},
        "quoteCheck": {"checked": 4, "notInSource": ["fields.po"]},
    })


@pytest.fixture
def event() -> ResultEvent:
    return ResultEvent(job_id="j-1", document_id="inv-42", doc_type="invoice", status="succeeded",
                       result_id="r-1", route="llm", groundedness="yes", attempts=1,
                       finished_at=NOW)


class FakeTarget:
    name = "fake"

    def __init__(self, fail_times: int = 0, error: Exception | None = None):
        self.records, self.fail_times, self.error = [], fail_times, error

    def prepare(self):
        pass

    def write(self, record):
        if self.fail_times:
            self.fail_times -= 1
            raise self.error or ConnectionError("database down")
        self.records.append(record)

    def close(self):
        pass


@pytest.fixture
def fake_target():
    return FakeTarget
