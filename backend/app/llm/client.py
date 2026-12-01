from __future__ import annotations

import asyncio
import json
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import httpx

from app.core.config import Settings, get_settings
from app.core.exceptions import ExternalServiceError
from app.core.logging import get_logger
from app.schemas.query import TokenUsage

logger = get_logger(__name__)


@dataclass(slots=True)
class LLMResult:
    content: str
    model: str
    usage: TokenUsage = field(default_factory=TokenUsage)


@dataclass(slots=True)
class LLMStreamEvent:
    delta: str = ""
    done: bool = False
    model: str = ""
    usage: TokenUsage | None = None


class BaseLLMClient(ABC):
    """Provider abstraction so Groq or another LLM provider can be swapped cleanly."""

    @abstractmethod
    async def generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> LLMResult: ...

    @abstractmethod
    def stream_generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> AsyncIterator[LLMStreamEvent]: ...


class GroqClient(BaseLLMClient):
    """Async Groq API client with retries, timeouts, SSE streaming, and usage tracking."""

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()

    def _headers(self) -> dict[str, str]:
        if not self._settings.groq_api_key:
            raise ExternalServiceError(
                "GROQ_API_KEY is not configured in environment variables.",
                status_code=503,
                error_code="LLM_NOT_CONFIGURED",
            )
        return {
            "Authorization": f"Bearer {self._settings.groq_api_key}",
            "Content-Type": "application/json",
        }

    async def generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> LLMResult:
        chosen_model = model or self._settings.groq_model
        url = f"{self._settings.groq_base_url.rstrip('/')}/chat/completions"
        payload: dict[str, Any] = {
            "model": chosen_model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
        }

        last_exc: Exception | None = None
        max_attempts = max(1, self._settings.groq_max_retries + 1)
        async with httpx.AsyncClient(
            timeout=self._settings.groq_timeout_seconds
        ) as client:
            for attempt in range(1, max_attempts + 1):
                try:
                    response = await client.post(
                        url, headers=self._headers(), json=payload
                    )
                    if response.status_code in (429, 500, 502, 503, 504):
                        raise httpx.HTTPStatusError(
                            f"Transient Groq status {response.status_code}",
                            request=response.request,
                            response=response,
                        )
                    response.raise_for_status()
                    data = response.json()
                    choices = data.get("choices") or []
                    if not choices:
                        raise ExternalServiceError(
                            "Groq returned an empty choices list."
                        )
                    content = (
                        choices[0].get("message", {}).get("content") or ""
                    ).strip()
                    usage_raw = data.get("usage") or {}
                    usage = TokenUsage(
                        prompt_tokens=int(usage_raw.get("prompt_tokens", 0)),
                        completion_tokens=int(usage_raw.get("completion_tokens", 0)),
                        total_tokens=int(usage_raw.get("total_tokens", 0)),
                    )
                    return LLMResult(
                        content=content,
                        model=data.get("model", chosen_model),
                        usage=usage,
                    )
                except (
                    httpx.TimeoutException,
                    httpx.HTTPStatusError,
                    httpx.RequestError,
                ) as exc:
                    last_exc = exc
                    if isinstance(
                        exc, httpx.HTTPStatusError
                    ) and exc.response.status_code not in (429, 500, 502, 503, 504):
                        raise ExternalServiceError(
                            f"Groq request rejected ({exc.response.status_code}): {exc.response.text[:300]}"
                        ) from exc
                    if attempt < max_attempts:
                        await asyncio.sleep(0.5 * (2 ** (attempt - 1)))

        raise ExternalServiceError(
            f"Groq request failed after {max_attempts} attempt(s): {last_exc}"
        )

    async def stream_generate(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> AsyncIterator[LLMStreamEvent]:
        chosen_model = model or self._settings.groq_model
        url = f"{self._settings.groq_base_url.rstrip('/')}/chat/completions"
        payload: dict[str, Any] = {
            "model": chosen_model,
            "messages": messages,
            "temperature": temperature,
            "max_tokens": max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }

        async with httpx.AsyncClient(
            timeout=self._settings.groq_timeout_seconds
        ) as client:
            try:
                async with client.stream(
                    "POST", url, headers=self._headers(), json=payload
                ) as response:
                    if response.status_code >= 400:
                        body = await response.aread()
                        raise ExternalServiceError(
                            f"Groq streaming error ({response.status_code}): {body.decode('utf-8', errors='ignore')[:300]}"
                        )
                    final_usage = TokenUsage()
                    actual_model = chosen_model
                    async for line in response.aiter_lines():
                        if not line or not line.startswith("data:"):
                            continue
                        raw = line[len("data:") :].strip()
                        if raw == "[DONE]":
                            yield LLMStreamEvent(
                                delta="",
                                done=True,
                                model=actual_model,
                                usage=final_usage,
                            )
                            return
                        try:
                            chunk = json.loads(raw)
                        except json.JSONDecodeError:
                            continue
                        actual_model = chunk.get("model", actual_model)
                        usage_obj = chunk.get("usage") or (
                            (chunk.get("x_groq") or {}).get("usage")
                        )
                        if usage_obj:
                            final_usage = TokenUsage(
                                prompt_tokens=int(usage_obj.get("prompt_tokens", 0)),
                                completion_tokens=int(
                                    usage_obj.get("completion_tokens", 0)
                                ),
                                total_tokens=int(usage_obj.get("total_tokens", 0)),
                            )
                        choices = chunk.get("choices") or []
                        if choices:
                            delta = (choices[0].get("delta") or {}).get("content") or ""
                            if delta:
                                yield LLMStreamEvent(
                                    delta=delta, done=False, model=actual_model
                                )
                    yield LLMStreamEvent(
                        delta="", done=True, model=actual_model, usage=final_usage
                    )
            except httpx.HTTPError as exc:
                raise ExternalServiceError(
                    f"Groq streaming connection error: {exc}"
                ) from exc
