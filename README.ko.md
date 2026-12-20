# qaechi-sink

끝난 [qaechi](https://qaechi.github.io/ko/) 작업을 이미 운영 중인 데이터베이스로 적재합니다. Kafka에서 결과
이벤트를 받아 parser에서 값과 근거를 가져온 뒤, **PostgreSQL**(Supabase, Neon, Amazon RDS. 원하면 RAG용
**pgvector** 근거 벡터까지),
**MySQL**(MariaDB, Aurora), **MongoDB**(Atlas, DocumentDB), **HTTPS webhook**에 멱등하게 쓰거나,
S3나 폴더에 **Parquet** 파일로 씁니다.

[English](README.md) | [모듈 구성](https://qaechi.github.io/ko/modules/)

```text
qaechi.parse.results ──▶ qaechi-sink ──GET /results/{id}──▶ qaechi-parser
                              │
                              └──write──▶ PostgreSQL | MySQL | MongoDB | https://내-앱 | Parquet
```

## 실행

```bash
pip install "qaechi-sink[kafka,postgres]"      # 또는 mysql, mongodb. webhook은 extra 불필요

export QAECHI_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
export QAECHI_PARSER_URL=http://parser:3100
export QAECHI_INTERNAL_TOKEN=...               # parser의 토큰
export QAECHI_SINK_TARGET=postgresql://app:secret@db:5432/app

qaechi-sink check                              # 연결하고 테이블 생성
qaechi-sink run
```

복제본을 여러 개 띄우면 consumer group `qaechi-sink`를 함께 씁니다.

## 컨테이너 이미지

```bash
docker run --env-file .env ghcr.io/qaechi/sink:1.3
```

같은 버전의 PyPI 릴리스를 모든 extra(`all`)와 함께 설치해 linux/amd64, linux/arm64용으로 빌드하며,
non-root 사용자(uid 10001)로 실행됩니다. 태그 `1.3.x`, `1.3`, `1`은 가장 최근 빌드를 가리킵니다.
`1.3.x-r1`은 바뀌지 않고, 새 베이스 이미지로 다시 빌드하면 다음 리비전(`-r2`)이 붙습니다. `latest`는 없습니다.

모든 이미지는 cosign(keyless)으로 서명되고 빌드 출처 증명과 SBOM이 함께 올라갑니다.

```bash
cosign verify ghcr.io/qaechi/sink:1.3 \
  --certificate-identity https://github.com/qaechi/qaechi-sink/.github/workflows/image.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
gh attestation verify oci://ghcr.io/qaechi/sink:1.3 --repo qaechi/qaechi-sink
```

이 저장소에서 직접 빌드하려면 `docker build -t qaechi-sink .`을 실행합니다(`--build-arg EXTRAS=...`로
extra 선택). Kafka, PostgreSQL, parser worker, sink, batch, Grafana까지 한 번에 기동하려면
[qaechi-stack](https://github.com/qaechi/qaechi-stack)을 사용합니다.

## 적재 대상

| `QAECHI_SINK_TARGET` | Extra | 쓰는 곳 |
|---|---|---|
| `postgresql://...` (Supabase는 `?sslmode=require`) | `postgres` | `qaechi_extractions`, `qaechi_extraction_values` 테이블 |
| `postgresql://...` + `QAECHI_SINK_VECTORS=on` | `vectors` | 같은 두 테이블과 검색용 `qaechi_evidence_vectors`([아래](#근거-벡터-pgvector)) |
| `mysql://...` (관리형 서비스는 `?ssl=true`) | `mysql` | 같은 두 테이블 |
| `mongodb://...` 또는 `mongodb+srv://...` | `mongodb` | `qaechi_extractions` 컬렉션. 작업당 문서 하나, 값은 내장 |
| `https://...` | 없음 | 작업마다 서명된 `POST` 하나 |
| `s3://bucket/prefix` 또는 `file:///path` | `parquet` | Parquet 데이터셋 `extractions/`, `extraction_values/`([아래](#parquet)) |

테이블은 처음 시작할 때 만들어집니다(`qaechi-sink check`로 미리 만들 수도 있음). 이름은
`QAECHI_SINK_TABLE_PREFIX`로 바꿉니다. Supabase에서는 API로 노출하기 전에 두 테이블에 Row Level
Security를 켜세요.

### 테이블

`qaechi_extractions`: 작업당 한 행, 가장 최근 결과.

| 컬럼 | |
|---|---|
| `job_id` | 기본 키 |
| `document_id`, `doc_type` | 파싱한 문서 |
| `status` | `succeeded` 또는 `failed` |
| `result_id`, `route`, `groundedness`, `error`, `attempts`, `finished_at` | 결과 이벤트에서 |
| `extraction` | 메모와 payload까지 포함한 전체 결과(JSON) |
| `source_url` | 문서가 게시된 주소(`sourceUrl`, 웹 페이지) |

`qaechi_extraction_values`: 값마다 한 행. 바로 조회할 수 있는 형태.

| 컬럼 | |
|---|---|
| `job_id`, `path` | 기본 키. `path`는 `fields.total`, `lines[0].amount`, `total` |
| `label` | `lines[i]`의 행 이름 |
| `value_text`, `value_number` | 값. 숫자는 `value_number`에도 |
| `page`, `quote` | 근거 |
| `confidence`, `verified` | `verified` = 인용이 있고, 원문에서 찾았고, 그 원문이 OCR로 읽은 글이 아닌 값 |
| `locator` | 웹 페이지에서 인용이 있는 위치(`#anchor` 또는 CSS 경로). 쪽 번호가 있는 형식은 비어 있음 |
| `ocr` | 값이 나온 쪽을 OCR로 읽음(parser `QAECHI_OCR`). 이 값은 `verified`가 되지 않음. OCR은 숫자를 잘못 읽으므로 검토로 보냄 |
| `masked` | parser가 결과를 저장하기 전에 인용이나 민감 필드 값 속 식별번호를 가림(parser `QAECHI_MASK_OUTPUT` 또는 `sensitive` 필드). 가리기 전의 인용으로 대조했으므로 `verified`는 그대로 믿을 수 있음 |

이전 sink가 만든 테이블에는 시작할 때 `source_url`, `locator`, `ocr`, `masked` 열을 추가합니다(`ALTER TABLE ... ADD COLUMN`).
DB 사용자에게 테이블 변경 권한이 없으면 실행할 문장을 로그에 남기고 그 열 없이 씁니다(OCR 값의 `verified`는 어느 경우든 false).
MongoDB 문서에는 `source_url`, `values[].locator`, `values[].ocr`, `values[].masked`가 들어갑니다.

sink는 parser가 저장한 인용과 값을 그대로 씁니다. 테이블에 식별번호를 남기지 않으려면 parser에서 가리십시오.
그 전에 parser가 저장한 결과에는 번호가 남아 있습니다. parser의 `security` 요약(숨은 글자가 있던 쪽, 지시문처럼 보이는
줄이 있던 쪽, 종류별로 가린 번호 수)은 저장된 `extraction` 본문에 있습니다. PostgreSQL에서는 `extraction->'security'`로 읽습니다.

```sql
-- 문서별 근거가 확인된 최신 합계
SELECT e.document_id, v.value_number AS total, v.page, v.quote
FROM qaechi_extractions e JOIN qaechi_extraction_values v USING (job_id)
WHERE v.path = 'fields.total' AND v.verified AND e.status = 'succeeded';
```

### Parquet

`s3://bucket/prefix`(AWS S3. MinIO, Cloudflare R2 같은 S3 호환 저장소는 `QAECHI_S3_ENDPOINT_URL`도 설정)나
`file:///path`를 주면 DuckDB, Athena, Spark 같은 레이크 엔진에서 읽을 Parquet 데이터셋 두 개를 씁니다.

```text
{root}/extractions/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet
{root}/extraction_values/run_id=<run>/date=<YYYY-MM-DD>/doc_type=<type>/<file>.parquet
```

열은 위 두 테이블과 같고 `run_id`, `error_code`, `written_at`이 더 있습니다(값 행에는 `document_id`,
`doc_type`, `run_id`도). sink 1.4 이하가 쓴 파일에는 `source_url`, `locator`가, 1.5 이하가 쓴 파일에는 `ocr`가, 1.6 이하가 쓴 파일에는 `masked`가 없으므로 DuckDB `union_by_name` 같은 스키마 병합으로 읽습니다. `run_id`는 작업이 속한 배치 실행이고, 따로 보낸 작업은 `run_id=_none` 아래에
들어가며, 경로를 읽는 리더에서도 `_none`으로 보입니다. `date`는 파일을 쓴 날짜(UTC)입니다. 파티션 값은 Hive 방식 리더가 읽도록 URL 인코딩합니다.

파일은 묶음 단위로 씁니다(`QAECHI_SINK_BATCH_SIZE`, `QAECHI_SINK_BATCH_SECONDS`). 데이터셋, 파티션,
Kafka 파티션마다 파일 하나이고, 이름은 묶음의 첫 Kafka 오프셋입니다. 파일은 완성된 상태로만 나타납니다.
commit 전에 sink가 다시 시작해도 같은 파일 이름으로 다시 쓰므로 중복되지 않고 덮어씁니다. 다만 parser가
같은 작업을 두 번 처리하면 두 파일에 나올 수 있으니 `job_id`마다 `written_at`이 가장 늦은 행을 쓰세요.

```sql
-- DuckDB: 작업별 최신 결과와 검증된 값
INSTALL httpfs; LOAD httpfs;            -- s3://용. 자격 증명은 CREATE SECRET으로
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

자격 증명은 일반적인 AWS 방식(환경 변수, 프로필, 인스턴스나 태스크 역할)으로 읽습니다.

### 근거 벡터 (pgvector)

`QAECHI_SINK_VECTORS=on`이면 PostgreSQL 대상이 검증된 값마다 임베딩을 하나씩 더 씁니다. 그러면
어시스턴트가 값을 의미로 찾으면서도 그 값이 나온 페이지와 인용문을 그대로 근거로 댈 수 있습니다.
[pgvector](https://github.com/pgvector/pgvector) 확장(Supabase, Neon, Amazon RDS, qaechi 스택 이미지에 있음)과
OpenAI 호환 임베딩 API(OpenAI, vLLM, Ollama, LiteLLM 서버, 다른 공급자 앞의 게이트웨이)가 필요합니다.

```bash
pip install "qaechi-sink[kafka,vectors]"

export QAECHI_SINK_TARGET=postgresql://app:secret@db:5432/app
export QAECHI_SINK_VECTORS=on
export QAECHI_SINK_EMBEDDING_URL=https://api.openai.com/v1
export QAECHI_SINK_EMBEDDING_MODEL=text-embedding-3-small
export QAECHI_SINK_EMBEDDING_DIM=1536
export QAECHI_SINK_EMBEDDING_API_KEY=...
```

`qaechi_evidence_vectors`: 색인한 값마다 한 행.

| 컬럼 | |
|---|---|
| `job_id`, `path` | 기본 키. `qaechi_extraction_values`와 같고, 작업이 지워지면 함께 지워짐 |
| `document_id`, `doc_type`, `run_id`, `page` | 필터와 인용용 |
| `content` | 임베딩한 텍스트. `invoice fields.total: 1200` 다음 줄에 인용문 |
| `verified` | `QAECHI_SINK_VECTORS_INCLUDE_UNVERIFIED=on`이 아니면 항상 true |
| `embedding` | `vector(QAECHI_SINK_EMBEDDING_DIM)`. 2000차원까지 HNSW 코사인 색인 |

```sql
-- 질문과 가장 가까운 값 5개와 그 근거 ($1 = 질문의 임베딩)
SELECT document_id, path, page, content, embedding <=> $1 AS distance
FROM qaechi_evidence_vectors
ORDER BY embedding <=> $1
LIMIT 5;
```

원문에서 인용문이 확인된 값만 색인하고, 값이 없는 항목은 색인하지 않습니다. 한 작업의 값은 DB
트랜잭션 전에 요청 한 번으로 임베딩합니다. 다시 전달된 이벤트나 같은 값으로 다시 돌린 작업은 다시
임베딩하지 않고, 실패로 끝난 재실행은 그 작업의 벡터를 지웁니다. 임베딩 오류는 DB 오류처럼 재시도한 뒤
sink DLQ로 갑니다. 차원은 테이블을 만들 때 정해지므로, 모델을 바꾸려면 새 `QAECHI_SINK_TABLE_PREFIX`를
쓰거나 테이블을 지우세요.

### Webhook

작업마다 요약, 전체 추출 결과, 펼친 값을 담은 `POST` 하나를 보냅니다.

| 헤더 | |
|---|---|
| `X-qaechi-Signature` | `QAECHI_SINK_WEBHOOK_SECRET`로 원본 본문을 HMAC-SHA256한 값(`sha256=`). 꼭 검증하세요 |
| `Idempotency-Key` | 작업 ID. 같은 작업이 두 번 올 수 있으니 이 값으로 중복을 거르세요 |
| `traceparent` | 있으면 W3C trace context |

저장했으면 `2xx`로 답하세요. `408`, `429`, `5xx`는 재시도하고, 그 밖의 `4xx`는 sink DLQ로 보냅니다.
`https://`만 받습니다(`http://`는 localhost만).

## 전달 보장

최소 한 번이고, upsert라서 안전합니다. 다시 전달된 이벤트는 같은 행을 다시 씁니다. 쓰기에 실패하면
backoff로 재시도하고(`QAECHI_SINK_MAX_RETRIES`, 기본 5), 그래도 안 되면 사유를 `qaechi-error` 헤더에 담아
`qaechi.sink.dlq`로 보냅니다. 오프셋은 쓰기나 DLQ 복사가 끝난 뒤에만 commit하므로 DB가 내려가도 잃는
것이 없습니다.

## 지표

`otel` extra를 설치하고 `OTEL_EXPORTER_OTLP_ENDPOINT`를 설정하면(SDK 기본값을 쓰려면 `QAECHI_OTEL=on`)
OpenTelemetry 지표를 내보냅니다. `QAECHI_OTEL=off`로 끕니다. 이름은 Prometheus나 VictoriaMetrics에서
보이는 형태입니다.

| 지표 | 레이블 | |
|---|---|---|
| `qaechi_sink_records_total` | `target`, `outcome` | `written`, `skipped`, `dlq`. Parquet에서 `written`은 다음 flush를 위해 모았다는 뜻 |
| `qaechi_sink_retries_total` | `target`, `stage` | 재시도하는 `write` 또는 `flush` 실패 |
| `qaechi_sink_flush_duration_seconds` | `target`, `reason` | 묶음 대상: `size`, `time`, `rebalance`, `shutdown` |
| `qaechi_sink_flush_events_total` | `target` | 그 flush로 저장소에 쓴 이벤트 |
| `qaechi_sink_vectors_total` | `target` | 임베딩한 근거 벡터 수. 임베딩 API 사용량 지표 |

consumer 지연은 sink가 내보내지 않습니다. 다른 consumer처럼 Kafka(`qaechi-sink` 그룹)에서 보세요.

## 로그

기본은 일반 텍스트입니다. `QAECHI_LOG_FORMAT=json`이면 한 줄에 JSON 객체 하나를
[ECS](https://www.elastic.co/docs/reference/ecs) 필드 이름으로 남깁니다. 이벤트마다 남는 줄에는 `job.id`,
`run.id`, `document.id`, `target`, `outcome`, Kafka offset이 들어갑니다.

```json
{"@timestamp": "2026-12-05T08:00:02.031Z", "log.level": "info", "log.logger": "qaechi.sink.runner",
 "message": "job 7f3c...: written", "service.name": "qaechi-sink", "service.version": "1.4.0",
 "process.pid": 7, "target": "postgres", "kafka.partition": "3", "kafka.offset": "1520",
 "job.id": "7f3c...", "run.id": "nightly-2026-12-05", "document.id": "inv-001", "outcome": "written"}
```

로그는 stderr로 나가며 추출 값과 인용문은 남기지 않습니다.

## 설정

| 변수 | 기본값 | |
|---|---|---|
| `QAECHI_SINK_TARGET` | | 적재 대상(필수) |
| `QAECHI_KAFKA_BOOTSTRAP_SERVERS` | | 브로커(필수) |
| `QAECHI_PARSER_URL` | | 값을 가져올 parser API. 없으면 상태만 기록 |
| `QAECHI_INTERNAL_TOKEN` | | parser의 내부 토큰 |
| `QAECHI_SINK_INCLUDE_FAILED` | `true` | 실패한 작업도 기록 |
| `QAECHI_SINK_TABLE_PREFIX` | `qaechi_` | 테이블과 컬렉션 접두사 |
| `QAECHI_SINK_WEBHOOK_SECRET` | | webhook 서명용 HMAC 키 |
| `QAECHI_S3_ENDPOINT_URL` | | MinIO, R2 같은 S3 호환 저장소에 Parquet을 쓸 때 |
| `QAECHI_SINK_VECTORS` | `off` | PostgreSQL: 근거 벡터(pgvector)도 기록 |
| `QAECHI_SINK_VECTORS_INCLUDE_UNVERIFIED` | `off` | 인용문이 확인되지 않은 값도 색인 |
| `QAECHI_SINK_EMBEDDING_URL` | | 임베딩 API 주소. 예: `https://api.openai.com/v1`(벡터 사용 시 필수) |
| `QAECHI_SINK_EMBEDDING_MODEL` | | 모델 이름(벡터 사용 시 필수) |
| `QAECHI_SINK_EMBEDDING_DIM` | | 그 모델의 벡터 크기(벡터 사용 시 필수) |
| `QAECHI_SINK_EMBEDDING_API_KEY` | | Bearer 토큰으로 보냄 |
| `QAECHI_SINK_MAX_RETRIES` | `5` | DLQ로 보내기 전 재시도 횟수 |
| `QAECHI_SINK_BATCH_SIZE` | `5000` | 묶음 대상: 이벤트가 이만큼 모이면 flush |
| `QAECHI_SINK_BATCH_SECONDS` | `60` | 묶음 대상: 또는 가장 오래된 이벤트가 이만큼 지나면 flush |
| `QAECHI_KAFKA_TOPIC_RESULTS` | `qaechi.parse.results` | |
| `QAECHI_SINK_TOPIC_DLQ` | `qaechi.sink.dlq` | |
| `QAECHI_SINK_GROUP_ID` | `qaechi-sink` | |
| `QAECHI_KAFKA_CONF_*` | | librdkafka 설정. 예: Amazon MSK의 SASL |
| `QAECHI_OTEL`, `OTEL_EXPORTER_OTLP_ENDPOINT` | | 지표([위](#지표)) |
| `QAECHI_LOG_FORMAT` | `text` | `json`이면 한 줄에 JSON 객체 하나([로그](#로그)) |
| `QAECHI_LOG_LEVEL` | `info` | `debug`, `info`, `warning`, `error` |
| `QAECHI_HEALTH_PORT` | | health 포트. `GET /health`는 sink가 소비를 시작했으면 200, 아니면 503 |
| `QAECHI_HEALTH_HOST` | `0.0.0.0` | health 포트의 주소 |

다른 DB가 필요하면 `qaechi.sink.targets`의 메서드 4개짜리 `Target` 프로토콜을 구현해
`qaechi.sink.runner.run(target=...)`에 넘기세요.

한 행씩이 아니라 묶어서 쓰는 저장소(파일, 대량 적재)는 `batched = True`와 `flush()`를 추가합니다.
그러면 `write()`는 레코드를 모으기만 하고, sink가 `QAECHI_SINK_BATCH_SIZE`개마다 또는
`QAECHI_SINK_BATCH_SECONDS`마다, 파티션이 다른 sink로 옮겨갈 때, 종료할 때 `flush()`를 부릅니다.
오프셋은 `flush()`가 끝난 뒤에만 파티션별로 commit합니다. flush는 쓰기처럼 재시도하고, 계속 실패하면
commit 없이 sink가 멈추므로 다시 시작할 때 이벤트를 다시 읽습니다. 기본 대상 중에서는 Parquet만 묶음
대상입니다.

## 라이선스

Apache-2.0. [LICENSE](LICENSE)를 참고하세요.
