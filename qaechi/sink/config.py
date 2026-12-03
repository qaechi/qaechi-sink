"""Settings from environment variables. Only the target and the brokers are required."""

from __future__ import annotations

import os

KAFKA_CONF_PREFIX = "QAECHI_KAFKA_CONF_"


class MissingConfig(RuntimeError):
    pass


def _get(name: str) -> str | None:
    value = os.getenv(name)
    return value.strip() if value and value.strip() else None


def _int(name: str, default: int, minimum: int = 0) -> int:
    try:
        value = int(_get(name) or default)
    except ValueError:
        return default
    return value if value >= minimum else default


def require(name: str) -> str:
    value = _get(name)
    if not value:
        raise MissingConfig(f"{name} is not set")
    return value


def target_url() -> str:
    # postgresql://, mysql://, mongodb://, https:// for a webhook, s3:// or file:// for Parquet.
    return require("QAECHI_SINK_TARGET")


def table_prefix() -> str:
    prefix = _get("QAECHI_SINK_TABLE_PREFIX") or "qaechi_"
    if not prefix.replace("_", "").isalnum():
        raise MissingConfig("QAECHI_SINK_TABLE_PREFIX may contain only letters, digits and _")
    return prefix


def parser_url() -> str | None:
    # Where to fetch values: GET {parser_url}/results/{resultId}. Unset = write status only.
    url = _get("QAECHI_PARSER_URL")
    return url.rstrip("/") if url else None


def internal_token() -> str | None:
    return _get("QAECHI_INTERNAL_TOKEN")


def s3_endpoint_url() -> str | None:
    # MinIO, Cloudflare R2, GCS interop and other S3-compatible stores. Unset = AWS.
    return _get("QAECHI_S3_ENDPOINT_URL") or _get("AWS_ENDPOINT_URL_S3") or _get("AWS_ENDPOINT_URL")


def webhook_secret() -> str | None:
    return _get("QAECHI_SINK_WEBHOOK_SECRET")


def include_failed() -> bool:
    return (_get("QAECHI_SINK_INCLUDE_FAILED") or "true").lower() in ("1", "true", "on", "yes")


def max_retries() -> int:
    return _int("QAECHI_SINK_MAX_RETRIES", 5)


def batch_size() -> int:
    # Batched targets (Parquet, ...): flush after this many events ...
    return _int("QAECHI_SINK_BATCH_SIZE", 5000, minimum=1)


def batch_seconds() -> int:
    # ... or once the oldest unflushed event is this old, whichever comes first.
    return _int("QAECHI_SINK_BATCH_SECONDS", 60, minimum=1)


def kafka_bootstrap_servers() -> str:
    return require("QAECHI_KAFKA_BOOTSTRAP_SERVERS")


def topic_results() -> str:
    return _get("QAECHI_KAFKA_TOPIC_RESULTS") or "qaechi.parse.results"


def topic_dlq() -> str:
    return _get("QAECHI_SINK_TOPIC_DLQ") or "qaechi.sink.dlq"


def group_id() -> str:
    return _get("QAECHI_SINK_GROUP_ID") or "qaechi-sink"


def kafka_conf() -> dict[str, str]:
    """QAECHI_KAFKA_CONF_SECURITY_PROTOCOL=SASL_SSL becomes security.protocol=SASL_SSL."""
    conf: dict[str, str] = {}
    for name, value in os.environ.items():
        if name.startswith(KAFKA_CONF_PREFIX) and value.strip():
            conf[name[len(KAFKA_CONF_PREFIX):].lower().replace("_", ".")] = value.strip()
    return conf
