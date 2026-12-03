# qaechi-sink

끝난 [qaechi](https://qaechi.github.io/) 작업을 이미 운영 중인 데이터베이스로 적재합니다. Kafka에서 결과
이벤트를 받아 parser에서 값과 근거를 가져온 뒤, **PostgreSQL**(Supabase, Neon, Amazon RDS),
**MySQL**(MariaDB, Aurora), **MongoDB**(Atlas, DocumentDB), **HTTPS webhook**에 멱등하게 쓰거나,
S3나 폴더에 **Parquet** 파일로 씁니다.

[English](README.md) | [모듈 구성](https://qaechi.github.io/modules/)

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

## 적재 대상

| `QAECHI_SINK_TARGET` | Extra | 쓰는 곳 |
|---|---|---|
| `postgresql://...` (Supabase는 `?sslmode=require`) | `postgres` | `qaechi_extractions`, `qaechi_extraction_values` 테이블 |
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

`qaechi_extraction_values`: 값마다 한 행. 바로 조회할 수 있는 형태.

| 컬럼 | |
|---|---|
| `job_id`, `path` | 기본 키. `path`는 `fields.total`, `lines[0].amount`, `total` |
| `label` | `lines[i]`의 행 이름 |
| `value_text`, `value_number` | 값. 숫자는 `value_number`에도 |
| `page`, `quote` | 근거 |
| `confidence`, `verified` | `verified` = 인용이 있고 원문에서 찾은 값 |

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
`doc_type`, `run_id`도). `run_id`는 작업이 속한 배치 실행이고, 따로 보낸 작업은 `run_id=_none` 아래에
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
| `QAECHI_SINK_MAX_RETRIES` | `5` | DLQ로 보내기 전 재시도 횟수 |
| `QAECHI_SINK_BATCH_SIZE` | `5000` | 묶음 대상: 이벤트가 이만큼 모이면 flush |
| `QAECHI_SINK_BATCH_SECONDS` | `60` | 묶음 대상: 또는 가장 오래된 이벤트가 이만큼 지나면 flush |
| `QAECHI_KAFKA_TOPIC_RESULTS` | `qaechi.parse.results` | |
| `QAECHI_SINK_TOPIC_DLQ` | `qaechi.sink.dlq` | |
| `QAECHI_SINK_GROUP_ID` | `qaechi-sink` | |
| `QAECHI_KAFKA_CONF_*` | | librdkafka 설정. 예: Amazon MSK의 SASL |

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
