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


def _flag(name: str, default: bool = False) -> bool:
    value = _get(name)
    return default if value is None else value.lower() in ("1", "true", "on", "yes")


def vectors() -> bool:
    # PostgreSQL target: also write evidence vectors for RAG (needs pgvector in the database).
    return _flag("QAECHI_SINK_VECTORS")


def vectors_include_unverified() -> bool:
    # Default: only values whose quote was found in the source are indexed.
    return _flag("QAECHI_SINK_VECTORS_INCLUDE_UNVERIFIED")


def embedding_url() -> str:
    # An OpenAI-compatible API: https://api.openai.com/v1, a vLLM, Ollama or LiteLLM server, ...
    return require("QAECHI_SINK_EMBEDDING_URL").rstrip("/")


def embedding_model() -> str:
    return require("QAECHI_SINK_EMBEDDING_MODEL")


def embedding_dim() -> int:
    value = require("QAECHI_SINK_EMBEDDING_DIM")
    try:
        dim = int(value)
    except ValueError:
        dim = 0
    if not 1 <= dim <= 16000:
        raise MissingConfig("QAECHI_SINK_EMBEDDING_DIM must be a whole number from 1 to 16000")
    return dim


def embedding_api_key() -> str | None:
    return _get("QAECHI_SINK_EMBEDDING_API_KEY")


def kafka_bootstrap_servers() -> str:
    return require("QAECHI_KAFKA_BOOTSTRAP_SERVERS")


def topic_results() -> str:
    return _get("QAECHI_KAFKA_TOPIC_RESULTS") or "qaechi.parse.results"


def topic_dlq() -> str:
    return _get("QAECHI_SINK_TOPIC_DLQ") or "qaechi.sink.dlq"


def group_id() -> str:
    return _get("QAECHI_SINK_GROUP_ID") or "qaechi-sink"


def health_port() -> int | None:
    # Optional health port of `qaechi-sink run` (health.py). Off when unset.
    port = _int("QAECHI_HEALTH_PORT", 0)
    return port if 0 < port < 65536 else None


def health_host() -> str:
    return _get("QAECHI_HEALTH_HOST") or "0.0.0.0"


def kafka_conf() -> dict[str, str]:
    """QAECHI_KAFKA_CONF_SECURITY_PROTOCOL=SASL_SSL becomes security.protocol=SASL_SSL."""
    conf: dict[str, str] = {}
    for name, value in os.environ.items():
        if name.startswith(KAFKA_CONF_PREFIX) and value.strip():
            conf[name[len(KAFKA_CONF_PREFIX):].lower().replace("_", ".")] = value.strip()
    return conf
