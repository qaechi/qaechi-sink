"""Turn text into vectors with an OpenAI-compatible embeddings API.

    QAECHI_SINK_EMBEDDING_URL=https://api.openai.com/v1      (POST {url}/embeddings)
    QAECHI_SINK_EMBEDDING_MODEL=text-embedding-3-small
    QAECHI_SINK_EMBEDDING_DIM=1536
    QAECHI_SINK_EMBEDDING_API_KEY=...                        (sent as a Bearer token; optional)

Works with OpenAI, Azure OpenAI behind a compatible gateway, vLLM, Ollama (/v1), LiteLLM and
other servers that speak the same request and response. All values of one job go in one request.
"""

from __future__ import annotations

from typing import Any

from . import config


class EmbeddingError(RuntimeError):
    """The API answered, but not with one vector of the expected size per input."""


class Embedder:
    def __init__(self, url: str, model: str, dim: int, api_key: str | None = None,
                 client: Any = None, timeout: float = 60.0) -> None:
        import httpx

        self.url = url if url.endswith("/embeddings") else f"{url}/embeddings"
        self.model, self.dim = model, dim
        self.headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self._client = client or httpx.Client(timeout=timeout)

    @classmethod
    def from_env(cls) -> Embedder:
        return cls(config.embedding_url(), config.embedding_model(), config.embedding_dim(),
                   config.embedding_api_key())

    def __call__(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        resp = self._client.post(self.url, headers=self.headers,
                                 json={"model": self.model, "input": texts})
        resp.raise_for_status()
        try:
            data = sorted(resp.json()["data"], key=lambda d: d.get("index", 0))
            vectors = [[float(x) for x in d["embedding"]] for d in data]
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingError(f"unexpected embeddings response ({type(exc).__name__})") from exc
        if len(vectors) != len(texts):
            raise EmbeddingError(f"asked for {len(texts)} vectors, got {len(vectors)}")
        for v in vectors:
            if len(v) != self.dim:
                raise EmbeddingError(f"the model returned {len(v)} dimensions, "
                                     f"QAECHI_SINK_EMBEDDING_DIM is {self.dim}")
        return vectors

    def close(self) -> None:
        self._client.close()
