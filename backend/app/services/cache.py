from __future__ import annotations

import hashlib
import json
from typing import Any

import redis.asyncio as aioredis

from app.core.config import Settings, get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)

CACHE_EPOCH_KEY = "streaming_rag:cache_epoch"
QUERY_LATENCY_LIST_KEY = "streaming_rag:query_latencies_ms"


class RedisCacheService:
    """Version-epoch Redis query cache ensuring immediate invalidation on knowledge updates."""

    def __init__(
        self,
        client: aioredis.Redis | None = None,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._client = client
        self._local_epoch = 1

    def _get_client(self) -> aioredis.Redis | None:
        if not self._settings.cache_enabled:
            return None
        if self._client is None:
            self._client = aioredis.from_url(
                self._settings.redis_url,
                encoding="utf-8",
                decode_responses=True,
                socket_connect_timeout=2.0,
                socket_timeout=2.0,
            )
        return self._client

    async def get_epoch(self) -> int:
        client = self._get_client()
        if client is None:
            return self._local_epoch
        try:
            val = await client.get(CACHE_EPOCH_KEY)
            if val is None:
                await client.setnx(CACHE_EPOCH_KEY, "1")
                return 1
            return int(val)
        except Exception:
            return self._local_epoch

    async def invalidate_all_queries(self) -> int:
        """Atomically bump the cache epoch so all prior query cache keys become stale."""
        self._local_epoch += 1
        client = self._get_client()
        if client is None:
            return self._local_epoch
        try:
            new_epoch = await client.incr(CACHE_EPOCH_KEY)
            logger.info(
                "Invalidated query cache epoch",
                extra={"extra_fields": {"cache_epoch": new_epoch}},
            )
            return int(new_epoch)
        except Exception as exc:
            logger.warning(f"Redis cache invalidation failed: {exc}")
            return self._local_epoch

    async def _build_key(self, namespace: str, params: dict[str, Any]) -> str:
        epoch = await self.get_epoch()
        serialized = json.dumps(params, sort_keys=True, default=str)
        digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()[:32]
        return f"streaming_rag:e{epoch}:{namespace}:{digest}"

    async def get_json(self, namespace: str, params: dict[str, Any]) -> dict[str, Any] | None:
        client = self._get_client()
        if client is None:
            return None
        try:
            key = await self._build_key(namespace, params)
            raw = await client.get(key)
            if raw:
                return json.loads(raw)
        except Exception:
            return None
        return None

    async def set_json(
        self, namespace: str, params: dict[str, Any], value: dict[str, Any]
    ) -> None:
        client = self._get_client()
        if client is None:
            return
        try:
            key = await self._build_key(namespace, params)
            await client.set(
                key,
                json.dumps(value, default=str),
                ex=self._settings.cache_ttl_seconds,
            )
        except Exception:
            pass

    async def record_query_latency(self, latency_ms: float) -> None:
        client = self._get_client()
        if client is None:
            return
        try:
            await client.lpush(QUERY_LATENCY_LIST_KEY, f"{latency_ms:.2f}")
            await client.ltrim(QUERY_LATENCY_LIST_KEY, 0, 199)
        except Exception:
            pass

    async def get_average_query_latency(self) -> float:
        client = self._get_client()
        if client is None:
            return 0.0
        try:
            items = await client.lrange(QUERY_LATENCY_LIST_KEY, 0, 199)
            if not items:
                return 0.0
            vals = [float(x) for x in items]
            return round(sum(vals) / len(vals), 2)
        except Exception:
            return 0.0

    async def health_check(self) -> bool:
        if not self._settings.cache_enabled:
            return True
        client = self._get_client()
        if client is None:
            return False
        try:
            return bool(await client.ping())
        except Exception:
            return False

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None
