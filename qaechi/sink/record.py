"""What gets written: one row per job, plus one row per extracted value with its evidence."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from qaechi.contracts import Extraction, FieldValue, ResultEvent


@dataclass(frozen=True)
class ValueRow:
    path: str                    # fields.total, lines[0].amount, total
    label: str | None            # line label for lines[i]
    value_text: str | None
    value_number: float | None
    page: int | None
    quote: str | None
    confidence: float
    # Has a quote, the quote was found in the source, and the source is not an OCR reading.
    verified: bool
    # contracts 1.2 (parser 2.9+): where the quote sits in a document without fixed pages,
    # such as an HTML #anchor. None for paged formats and older parsers.
    locator: str | None = None
    # contracts 1.3 (parser 2.11+): the page was read by OCR. The quote check then only proves
    # the quote is in the OCR text, so the value is never `verified` and needs review.
    ocr: bool = False
    # contracts 1.4 (parser 2.16+): the parser covered ID numbers in the quote, or in the value
    # of a sensitive field, before it stored the result. The quote was checked first, so this
    # does not change `verified`.
    masked: bool = False


@dataclass(frozen=True)
class SinkRecord:
    job_id: str
    document_id: str
    doc_type: str
    status: str
    result_id: str | None
    route: str | None
    groundedness: str | None
    error: str | None
    attempts: int
    finished_at: datetime | None
    extraction: dict[str, Any] | None = None
    values: list[ValueRow] = field(default_factory=list)
    # contracts 1.1 (parser 2.6+); None from older workers.
    error_code: str | None = None
    run_id: str | None = None
    # contracts 1.2: where the document was published (Extraction.sourceUrl).
    source_url: str | None = None

    def summary(self) -> dict[str, Any]:
        return {"jobId": self.job_id, "documentId": self.document_id, "docType": self.doc_type,
                "status": self.status, "resultId": self.result_id, "route": self.route,
                "groundedness": self.groundedness, "error": self.error,
                "errorCode": self.error_code, "runId": self.run_id,
                "sourceUrl": self.source_url,
                "attempts": self.attempts,
                "finishedAt": self.finished_at.isoformat() if self.finished_at else None}


def _row(path: str, fv: FieldValue, missing: set[str], label: str | None = None) -> ValueRow:
    value = fv.value
    number = float(value) if isinstance(value, int | float) and not isinstance(value, bool) else None
    prov = fv.provenance
    ocr = bool(getattr(prov, "ocr", False)) if prov else False
    return ValueRow(path=path, label=label,
                    value_text=None if value is None else str(value), value_number=number,
                    page=prov.page if prov else None, quote=prov.quote if prov else None,
                    confidence=fv.confidence,
                    verified=(prov is not None and value is not None and path not in missing
                              and not ocr),
                    locator=getattr(prov, "locator", None) if prov else None, ocr=ocr,
                    masked=bool(getattr(prov, "masked", False)) if prov else False)


def build(event: ResultEvent, extraction: Extraction | None) -> SinkRecord:
    values: list[ValueRow] = []
    body = None
    if extraction is not None:
        missing = set(extraction.quote_check.not_in_source)
        values += [_row(f"fields.{name}", fv, missing) for name, fv in extraction.fields.items()]
        values += [_row(f"lines[{i}].amount", line.amount, missing, label=line.label)
                   for i, line in enumerate(extraction.lines)]
        if extraction.total is not None:
            values.append(_row("total", extraction.total, missing))
        body = extraction.model_dump(mode="json", by_alias=True)
    return SinkRecord(job_id=event.job_id, document_id=event.document_id,
                      doc_type=event.doc_type, status=event.status, result_id=event.result_id,
                      route=event.route, groundedness=event.groundedness, error=event.error,
                      attempts=event.attempts, finished_at=event.finished_at,
                      extraction=body, values=values, error_code=event.error_code,
                      run_id=event.run_id,
                      source_url=getattr(extraction, "source_url", None) if extraction else None)


def evidence_text(r: SinkRecord, v: ValueRow) -> str:
    """What gets embedded for one value: what it is, the value, and the quote it came from."""
    head = f"{r.doc_type} {v.path}" + (f" {v.label}" if v.label else "")
    text = f"{head}: {v.value_text}"
    return f"{text}\n{v.quote}" if v.quote else text


def vector_rows(r: SinkRecord, include_unverified: bool = False) -> list[tuple[ValueRow, str]]:
    """Values worth indexing, each with its text. Only verified values unless asked otherwise;
    values without a value are never indexed."""
    if r.status != "succeeded":
        return []
    return [(v, evidence_text(r, v)) for v in r.values
            if v.value_text is not None and (v.verified or include_unverified)]
