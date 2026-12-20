# qaechi-sink

Load finished [qaechi](https://qaechi.github.io/) jobs into the database you already run. The sink
consumes result events from Kafka, fetches the values with their evidence from the parser, and
writes them idempotently to **PostgreSQL** (Supabase, Neon, Amazon RDS; with **pgvector** evidence
vectors for RAG if you want them), **MySQL** (MariaDB,
Aurora), **MongoDB** (Atlas, DocumentDB), an **HTTPS webhook**, or as **Parquet** files in S3 or a
folder.

[한국어](README.ko.md) | [How the modules fit together](https://qaechi.github.io/modules/)

```text
qaechi.parse.results ──▶ qaechi-sink ──GET /results/{id}──▶ qaechi-parser
                              │
                              └──write──▶ PostgreSQL | MySQL | MongoDB | https://your-app | Parquet
```

## Run it

```bash
pip install "qaechi-sink[kafka,postgres]"      # or mysql, mongodb; the webhook needs no extra

export QAECHI_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
export QAECHI_PARSER_URL=http://parser:3100
export QAECHI_INTERNAL_TOKEN=...               # the parser's token
export QAECHI_SINK_TARGET=postgresql://app:secret@db:5432/app

qaechi-sink check                              # connect and create the tables
qaechi-sink run
```

Run one or more replicas; they share the consumer group `qaechi-sink`.

## Container image

```bash
docker run --env-file .env ghcr.io/qaechi/sink:1.3
```

Built from the PyPI release of the same version with every extra (`all`), for linux/amd64 and
linux/arm64, running as a non-root user (uid 10001). Tags: `1.3.x`, `1.3` and `1` point to the
newest build. `1.3.x-r1` never changes; a rebuild on a newer base image gets the next revision
(`-r2`). There is no `latest`.

Every image is signed with cosign (keyless) and carries build provenance and an SBOM:

```bash
cosign verify ghcr.io/qaechi/sink:1.3 \
  --certificate-identity https://github.com/qaechi/qaechi-sink/.github/workflows/image.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/qaechi/sink:1.3 --repo qaechi/qaechi-sink
```

To build from this checkout: `docker build -t qaechi-sink .` (`--build-arg EXTRAS=...` to choose the
extras). For the whole stack (Kafka, PostgreSQL, parser workers, sink, batch, Grafana) use
[qaechi-stack](https://github.com/qaechi/qaechi-stack).

## Targets

| `QAECHI_SINK_TARGET` | Extra | What is written |
|---|---|---|
| `postgresql://...` (Supabase: add `?sslmode=require`) | `postgres` | Tables `qaechi_extractions` and `qaechi_extraction_values` |
| `postgresql://...` with `QAECHI_SINK_VECTORS=on` | `vectors` | The same two tables, plus `qaechi_evidence_vectors` for search ([below](#evidence-vectors-pgvector)) |
| `mysql://...` (`?ssl=true` for managed services) | `mysql` | The same two tables |
| `mongodb://...` or `mongodb+srv://...` | `mongodb` | Collection `qaechi_extractions`, one document per job with the values embedded |
| `https://...` | none | One signed `POST` per job |
| `s3://bucket/prefix` or `file:///path` | `parquet` | Parquet datasets `extractions/` and `extraction_values/` ([below](#parquet)) |

Tables are created on first start (`qaechi-sink check` does it explicitly). Rename them with
`QAECHI_SINK_TABLE_PREFIX`. On Supabase, enable Row Level Security on both tables before exposing
them through the Supabase API.

### Tables

`qaechi_extractions`: one row per job, the latest outcome.

| Column | |
|---|---|
| `job_id` | primary key |
| `document_id`, `doc_type` | what was parsed |
| `status` | `succeeded` or `failed` |
| `result_id`, `route`, `groundedness`, `error`, `attempts`, `finished_at` | from the result event |
| `extraction` | the full result as JSON, including notes and payload |
| `source_url` | where the document was published (`sourceUrl`, web pages) |

`qaechi_extraction_values`: one row per value, ready to query.

| Column | |
|---|---|
| `job_id`, `path` | primary key. `path` is `fields.total`, `lines[0].amount` or `total` |
| `label` | line label for `lines[i]` |
| `value_text`, `value_number` | the value; numbers also in `value_number` |
| `page`, `quote` | the evidence |
| `confidence`, `verified` | `verified` = it has a quote, the quote was found in the source, and the source is not an OCR reading |
| `locator` | where the quote sits in a web page: `#anchor` or CSS path; empty for paged formats |
| `ocr` | the page was read by OCR (parser `QAECHI_OCR`). Such a value is never `verified`: OCR misreads digits, so send it for review |
| `masked` | the parser covered ID numbers in the quote, or in a sensitive value, before it stored the result (parser `QAECHI_MASK_OUTPUT` or a field marked `sensitive`). It checked the full quote first, so `verified` still holds |

Tables created by an older sink get `source_url`, `locator`, `ocr` and `masked` on start (`ALTER TABLE ... ADD COLUMN`).
If the database user may not alter the tables, the sink logs the statements to run and writes without
those columns (`verified` stays false for OCR values either way). MongoDB documents carry `source_url`,
`values[].locator`, `values[].ocr` and `values[].masked`.

The sink writes quotes and values as the parser stored them. To keep ID numbers out of your tables,
cover them in the parser; results it stored before that keep the numbers. The parser's `security`
summary (hidden-text pages, instruction-like pages, covered numbers by kind) is in the stored
`extraction` body, for example `extraction->'security'` in PostgreSQL.

```sql
-- Latest verified totals per document
SELECT e.document_id, v.value_number AS total, v.page, v.quote
FROM qaechi_extractions e JOIN qaechi_extraction_values v USING (job_id)
WHERE v.path = 'fields.total' AND v.verified AND e.status = 'succeeded';
```

### Parquet

`s3://bucket/prefix` (AWS S3; MinIO, Cloudflare R2 and other S3-compatible stores with
`QAECHI_S3_ENDPOINT_URL`) or `file:///path` writes two Parquet datasets for DuckDB, Athena, Spark or
any lake engine:

```text
{root}/extractions/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet
{root}/extraction_values/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet
```

The columns are those of the two tables above, plus `run_id`, `error_code` and `written_at` (and
`document_id`, `doc_type`, `run_id` on each value row). Files written by sink 1.4 or older have no
`source_url` or `locator` (files from sink 1.5 or older lack `ocr`, and from 1.6 or older `masked`); read across them with `union_by_name` (DuckDB) or schema merging. `run_id` is the batch run the job belongs to;
jobs sent on their own go under `run_id=_none`, which readers using the path also show as `_none`; `date` is the UTC day the file was written.
Partition values are URL-encoded, as Hive-style readers expect.

Files are written in batches (`QAECHI_SINK_BATCH_SIZE`, `QAECHI_SINK_BATCH_SECONDS`), one per
dataset, partition and Kafka partition, named after the first Kafka offset in the batch. Each file
appears whole. A sink that restarts before committing writes the same file names again, so the
files are replaced, not duplicated. A job delivered twice by the parser can still appear in two
files: keep the latest `written_at` per `job_id`.

```sql
-- DuckDB: latest outcome per job, then its verified values
INSTALL httpfs; LOAD httpfs;            -- for s3://; set credentials with CREATE SECRET
WITH jobs AS (
  SELECT * FROM read_parquet('s3://lake/qaechi/extractions/**/*.parquet', hive_partitioning = true)
  QUALIFY row_number() OVER (PARTITION BY job_id ORDER BY written_at DESC) = 1
), vals AS (
  SELECT * FROM read_parquet('s3://lake/qaechi/extraction_values/**/*.parquet', hive_partitioning = true)
  QUALIFY row_number() OVER (PARTITION BY job_id, path ORDER BY written_at DESC) = 1
)
SELECT j.document_id, v.value_number AS total, v.page, v.quote
FROM jobs j JOIN vals v USING (job_id)
WHERE j.status = 'succeeded' AND v.path = 'fields.total' AND v.verified;
```

Credentials come from the usual AWS sources (environment, profile, instance or task role).

### Evidence vectors (pgvector)

With `QAECHI_SINK_VECTORS=on`, a PostgreSQL target also writes one embedding per verified value, so
an assistant can find values by meaning and still cite the page and quote they came from. It needs
the [pgvector](https://github.com/pgvector/pgvector) extension (Supabase, Neon, Amazon RDS and the
qaechi stack images have it) and an OpenAI-compatible embeddings API: OpenAI, a vLLM, Ollama or
LiteLLM server, or a gateway in front of another provider.

```bash
pip install "qaechi-sink[kafka,vectors]"

export QAECHI_SINK_TARGET=postgresql://app:secret@db:5432/app
export QAECHI_SINK_VECTORS=on
export QAECHI_SINK_EMBEDDING_URL=https://api.openai.com/v1
export QAECHI_SINK_EMBEDDING_MODEL=text-embedding-3-small
export QAECHI_SINK_EMBEDDING_DIM=1536
export QAECHI_SINK_EMBEDDING_API_KEY=...
```

`qaechi_evidence_vectors`: one row per indexed value.

| Column | |
|---|---|
| `job_id`, `path` | primary key, as in `qaechi_extraction_values`; removed with the job |
| `document_id`, `doc_type`, `run_id`, `page` | for filters and citations |
| `content` | the embedded text: `invoice fields.total: 1200`, then the quote on the next line |
| `verified` | always true unless `QAECHI_SINK_VECTORS_INCLUDE_UNVERIFIED=on` |
| `embedding` | `vector(QAECHI_SINK_EMBEDDING_DIM)`, with an HNSW cosine index up to 2000 dimensions |

```sql
-- The five values closest to a question, with their evidence ($1 = the question's embedding)
SELECT document_id, path, page, content, embedding <=> $1 AS distance
FROM qaechi_evidence_vectors
ORDER BY embedding <=> $1
LIMIT 5;
```

Only values whose quote was found in the source are indexed, and values with no value are never
indexed. All values of a job are embedded in one request, before the database transaction. A
redelivered event, or a re-run with the same values, embeds nothing again; a failed re-run removes
the job's vectors. An embeddings error is retried like a database error and then goes to the sink
DLQ. The dimension is fixed when the table is created: to change models, use a new
`QAECHI_SINK_TABLE_PREFIX` or drop the table.

### Webhook

Each job is one `POST` with the job summary, the full extraction and the flattened values.

| Header | |
|---|---|
| `X-qaechi-Signature` | `sha256=` HMAC-SHA256 of the raw body with `QAECHI_SINK_WEBHOOK_SECRET`. Check it |
| `Idempotency-Key` | the job ID. A job can arrive more than once; deduplicate on it |
| `traceparent` | W3C trace context when available |

Answer `2xx` when stored. `408`, `429` and `5xx` are retried; other `4xx` go to the sink DLQ.
Only `https://` is accepted (`http://` only for localhost).

## Delivery

At least once, made safe by upserts: a redelivered event rewrites the same rows. A failed write is
retried with backoff (`QAECHI_SINK_MAX_RETRIES`, default 5) and then copied to `qaechi.sink.dlq`
with the reason in the `qaechi-error` header. The offset is committed only after the write or the
DLQ copy, so nothing is lost when the database is down.

## Metrics

Install the `otel` extra and set `OTEL_EXPORTER_OTLP_ENDPOINT` (or `QAECHI_OTEL=on` for the SDK
defaults) to export OpenTelemetry metrics; `QAECHI_OTEL=off` turns them off. Names as they appear in
Prometheus or VictoriaMetrics:

| Metric | Labels | |
|---|---|---|
| `qaechi_sink_records_total` | `target`, `outcome` | `written`, `skipped` or `dlq`. For Parquet, `written` means collected for the next flush |
| `qaechi_sink_retries_total` | `target`, `stage` | failed `write` or `flush` attempts that are retried |
| `qaechi_sink_flush_duration_seconds` | `target`, `reason` | batched targets: `size`, `time`, `rebalance` or `shutdown` |
| `qaechi_sink_flush_events_total` | `target` | events that reached storage in those flushes |
| `qaechi_sink_vectors_total` | `target` | evidence vectors embedded, a measure of embeddings API use |

Consumer lag is not exported by the sink; read it from Kafka (`qaechi-sink` group) as for any
consumer.

## Logs

Plain text by default. With `QAECHI_LOG_FORMAT=json` every line is one JSON object with
[ECS](https://www.elastic.co/docs/reference/ecs) field names; the line for each event carries
`job.id`, `run.id`, `document.id`, `target`, `outcome` and the Kafka offset:

```json
{"@timestamp": "2026-12-05T08:00:02.031Z", "log.level": "info", "log.logger": "qaechi.sink.runner",
 "message": "job 7f3c...: written", "service.name": "qaechi-sink", "service.version": "1.4.0",
 "process.pid": 7, "target": "postgres", "kafka.partition": "3", "kafka.offset": "1520",
 "job.id": "7f3c...", "run.id": "nightly-2026-12-05", "document.id": "inv-001", "outcome": "written"}
```

Logs go to stderr and never contain extracted values or quotes.

## Settings

| Variable | Default | |
|---|---|---|
| `QAECHI_SINK_TARGET` | | where to write (required) |
| `QAECHI_KAFKA_BOOTSTRAP_SERVERS` | | brokers (required) |
| `QAECHI_PARSER_URL` | | parser API to fetch values from. Unset = status only |
| `QAECHI_INTERNAL_TOKEN` | | the parser's internal token |
| `QAECHI_SINK_INCLUDE_FAILED` | `true` | also record failed jobs |
| `QAECHI_SINK_TABLE_PREFIX` | `qaechi_` | table and collection prefix |
| `QAECHI_SINK_WEBHOOK_SECRET` | | HMAC key for webhook signatures |
| `QAECHI_S3_ENDPOINT_URL` | | Parquet on MinIO, R2 or another S3-compatible store |
| `QAECHI_SINK_VECTORS` | `off` | PostgreSQL: also write evidence vectors (pgvector) |
| `QAECHI_SINK_VECTORS_INCLUDE_UNVERIFIED` | `off` | also index values whose quote was not found |
| `QAECHI_SINK_EMBEDDING_URL` | | embeddings API base, e.g. `https://api.openai.com/v1` (required with vectors) |
| `QAECHI_SINK_EMBEDDING_MODEL` | | model name (required with vectors) |
| `QAECHI_SINK_EMBEDDING_DIM` | | vector size of that model (required with vectors) |
| `QAECHI_SINK_EMBEDDING_API_KEY` | | sent as a Bearer token |
| `QAECHI_SINK_MAX_RETRIES` | `5` | retries before the DLQ |
| `QAECHI_SINK_BATCH_SIZE` | `5000` | batched targets: flush after this many events |
| `QAECHI_SINK_BATCH_SECONDS` | `60` | batched targets: or when the oldest held event is this old |
| `QAECHI_KAFKA_TOPIC_RESULTS` | `qaechi.parse.results` | |
| `QAECHI_SINK_TOPIC_DLQ` | `qaechi.sink.dlq` | |
| `QAECHI_SINK_GROUP_ID` | `qaechi-sink` | |
| `QAECHI_KAFKA_CONF_*` | | any librdkafka setting, e.g. SASL for Amazon MSK |
| `QAECHI_OTEL`, `OTEL_EXPORTER_OTLP_ENDPOINT` | | metrics ([above](#metrics)) |
| `QAECHI_LOG_FORMAT` | `text` | `json`: one JSON object per line ([logs](#logs)) |
| `QAECHI_LOG_LEVEL` | `info` | `debug`, `info`, `warning` or `error` |
| `QAECHI_HEALTH_PORT` | | health port: `GET /health` answers 200 once the sink consumes, 503 otherwise |
| `QAECHI_HEALTH_HOST` | `0.0.0.0` | address of the health port |

Another database? Implement the four-method `Target` protocol in `qaechi.sink.targets` and pass it
to `qaechi.sink.runner.run(target=...)`.

A store that is written in bulk rather than row by row (files, bulk loads) can set
`batched = True` and add `flush()`. `write()` then only collects records, and the sink calls
`flush()` every `QAECHI_SINK_BATCH_SIZE` events or `QAECHI_SINK_BATCH_SECONDS`, when partitions
move to another sink, and on shutdown. Offsets are committed per partition only after `flush()`
returned. A flush is retried like a write; if it keeps failing the sink stops without committing,
and the events are read again on restart. Of the built-in targets only Parquet is batched.

## License

Apache-2.0. See [LICENSE](LICENSE).
