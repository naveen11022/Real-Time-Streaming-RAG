from __future__ import annotations

import hashlib
import math
import threading
from abc import ABC, abstractmethod
from functools import lru_cache

from app.core.config import Settings, get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class BaseEmbeddingProvider(ABC):
    """Abstract embedding interface allowing hot-swappable embedding models."""

    @property
    @abstractmethod
    def model_name(self) -> str: ...

    @property
    @abstractmethod
    def dimension(self) -> int: ...

    @abstractmethod
    def embed_documents(self, texts: list[str]) -> list[list[float]]: ...

    @abstractmethod
    def embed_query(self, text: str) -> list[float]: ...


class SentenceTransformerProvider(BaseEmbeddingProvider):
    """Local SentenceTransformer embedding provider with lazy thread-safe loading."""

    def __init__(
        self,
        model_name: str,
        dimension: int = 384,
        batch_size: int = 32,
        device: str = "cpu",
    ) -> None:
        self._model_name = model_name
        self._dimension = dimension
        self._batch_size = batch_size
        self._device = device
        self._model = None
        self._lock = threading.Lock()

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def dimension(self) -> int:
        return self._dimension

    def _get_model(self):
        if self._model is None:
            with self._lock:
                if self._model is None:
                    from sentence_transformers import SentenceTransformer

                    logger.info(
                        "Loading embedding model",
                        extra={"extra_fields": {"model_name": self._model_name}},
                    )
                    self._model = SentenceTransformer(
                        self._model_name, device=self._device
                    )
                    dim = self._model.get_sentence_embedding_dimension()
                    if dim:
                        self._dimension = int(dim)
        return self._model

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        model = self._get_model()
        vectors = model.encode(
            texts,
            batch_size=self._batch_size,
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        return [vec.tolist() for vec in vectors]

    def embed_query(self, text: str) -> list[float]:
        result = self.embed_documents([text])
        return result[0] if result else [0.0] * self._dimension


class DeterministicHashEmbeddingProvider(BaseEmbeddingProvider):
    """Deterministic unit-norm n-gram projection embeddings for fast offline/unit tests."""

    def __init__(self, dimension: int = 384, model_name: str = "hash-test-384") -> None:
        self._dimension = dimension
        self._model_name = model_name

    @property
    def model_name(self) -> str:
        return self._model_name

    @property
    def dimension(self) -> int:
        return self._dimension

    def _encode_one(self, text: str) -> list[float]:
        vec = [0.0] * self._dimension
        tokens = [t.strip(".,:;!?()[]{}\"'").lower() for t in text.split() if t.strip()]
        if not tokens:
            vec[0] = 1.0
            return vec
        for tok in tokens:
            digest = hashlib.sha256(tok.encode("utf-8")).digest()
            idx = int.from_bytes(digest[:4], "little") % self._dimension
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            vec[idx] += sign
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [v / norm for v in vec]

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._encode_one(t) for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._encode_one(text)


@lru_cache
def get_embedding_provider(model_name: str | None = None) -> BaseEmbeddingProvider:
    settings: Settings = get_settings()
    chosen_model = model_name or settings.embedding_model_name
    return SentenceTransformerProvider(
        model_name=chosen_model,
        dimension=settings.embedding_dimension,
        batch_size=settings.embedding_batch_size,
        device=settings.embedding_device,
    )
