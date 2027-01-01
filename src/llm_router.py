import json
import logging
import re
import time
from typing import Any

import httpx

from src.config import settings
from src.db import log_audit_event
from src.state import office_state

logger = logging.getLogger(__name__)


class LLMAllProvidersUnavailableError(RuntimeError):
    """Raised when all configured free-tier LLM providers fail or are on cooldown."""


class LLMRouter:
    def __init__(self, cooldown_seconds: int = 60) -> None:
        self.cooldown_seconds = cooldown_seconds
        self._cooldowns: dict[str, float] = {}

    def _is_on_cooldown(self, provider: str) -> bool:
        until = self._cooldowns.get(provider, 0.0)
        return time.monotonic() < until

    def _set_cooldown(self, provider: str, seconds: int | None = None) -> None:
        dur = seconds if seconds is not None else self.cooldown_seconds
        self._cooldowns[provider] = time.monotonic() + dur

    def _available_providers(self) -> list[str]:
        providers: list[str] = []
        if settings.gemini_api_key:
            providers.append("gemini-free")
            if settings.gemini_fallback_model and settings.gemini_fallback_model != settings.gemini_model:
                providers.append("gemini-gemma-free")
        if settings.groq_api_key:
            providers.append("groq-free")
        if settings.openrouter_api_key:
            providers.append("openrouter-free")
        return providers

    def generate_text(
        self,
        prompt: str,
        system_prompt: str,
        max_retries: int = 2,
        preferred_providers: list[str] | None = None,
        only_preferred: bool = False,
    ) -> tuple[str, str]:
        available = self._available_providers()
        if preferred_providers:
            ordered = [p for p in preferred_providers if p in available]
            if not only_preferred:
                ordered.extend(p for p in available if p not in ordered)
            providers = ordered
        else:
            providers = available
        if not providers:
            raise LLMAllProvidersUnavailableError(
                "No allowed LLM API key configured for this task."
            )

        last_err: Exception | None = None
        for provider in providers:
            if self._is_on_cooldown(provider):
                continue

            for attempt in range(max_retries):
                t0 = time.monotonic()
                try:
                    text = self._call_provider(provider, prompt, system_prompt)
                    ms = int((time.monotonic() - t0) * 1000)
                    office_state.set_active_llm_provider(provider)
                    log_audit_event(
                        "llm_router",
                        "LLM_CALL",
                        f"{provider} OK ({ms} ms, {len(text)} chars)",
                        status="OK",
                        details={"provider": provider, "latency_ms": ms, "output_chars": len(text)},
                    )
                    return text, provider
                except httpx.HTTPStatusError as exc:
                    last_err = exc
                    ms = int((time.monotonic() - t0) * 1000)
                    st = "RATE_LIMIT" if exc.response.status_code == 429 else "ERROR"
                    log_audit_event(
                        "llm_router",
                        "LLM_CALL",
                        f"{provider} HTTP {exc.response.status_code} ({ms} ms)",
                        status=st,
                        details={"provider": provider, "http_status": exc.response.status_code, "latency_ms": ms},
                    )
                    if exc.response.status_code in (429, 503):
                        logger.warning(
                            "[LLMRouter] %s hit %s (%s); cooling down %ss",
                            provider,
                            exc.response.status_code,
                            "rate limit" if exc.response.status_code == 429 else "high demand",
                            self.cooldown_seconds,
                        )
                        self._set_cooldown(provider)
                        break
                    logger.warning("[LLMRouter] %s HTTP %s (attempt %d)", provider, exc.response.status_code, attempt + 1)
                except Exception as exc:
                    last_err = exc
                    logger.warning("[LLMRouter] %s error: %s (attempt %d)", provider, exc, attempt + 1)

        raise LLMAllProvidersUnavailableError(f"All free-tier LLM providers failed or on cooldown: {last_err}")

    def generate_json(
        self,
        prompt: str,
        system_prompt: str,
        max_retries: int = 2,
        preferred_providers: list[str] | None = None,
        only_preferred: bool = False,
    ) -> tuple[Any, str]:
        strict_system = (
            f"{system_prompt}\n\n"
            "CRITICAL: Respond with valid JSON only. Do not include markdown fences or commentary."
        )
        raw_text, provider = self.generate_text(
            prompt,
            strict_system,
            max_retries=max_retries,
            preferred_providers=preferred_providers,
            only_preferred=only_preferred,
        )
        parsed = _extract_json(raw_text)
        return parsed, provider

    def _call_provider(self, provider: str, prompt: str, system_prompt: str) -> str:
        if provider == "gemini-free":
            return self._call_gemini(prompt, system_prompt, model=settings.gemini_model)
        if provider == "gemini-gemma-free":
            return self._call_gemini(prompt, system_prompt, model=settings.gemini_fallback_model)
        if provider == "groq-free":
            return self._call_openai_compat(
                url="https://api.groq.com/openai/v1/chat/completions",
                api_key=settings.groq_api_key,
                model=settings.groq_model,
                prompt=prompt,
                system_prompt=system_prompt,
            )
        if provider == "openrouter-free":
            return self._call_openai_compat(
                url="https://openrouter.ai/api/v1/chat/completions",
                api_key=settings.openrouter_api_key,
                model=settings.openrouter_model,
                prompt=prompt,
                system_prompt=system_prompt,
                extra_headers={"HTTP-Referer": "https://github.com/nexgap", "X-Title": "NexGap"},
            )
        raise ValueError(f"Unknown provider: {provider}")

    def _call_gemini(self, prompt: str, system_prompt: str, model: str | None = None) -> str:
        target_model = model or settings.gemini_model
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{target_model}:generateContent"
        )
        headers = {"x-goog-api-key": settings.gemini_api_key, "Content-Type": "application/json"}
        payload = {
            "system_instruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.2},
        }
        with httpx.Client(timeout=60.0) as client:
            resp = client.post(url, headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()
        candidates = data.get("candidates") or []
        if not candidates:
            raise ValueError(f"Empty Gemini response: {data}")
        parts = candidates[0].get("content", {}).get("parts") or []
        # Exclude Gemma 4 / Gemini thinking parts so strict JSON parsing stays clean
        return "".join(p.get("text", "") for p in parts if not p.get("thought")).strip()

    def _call_openai_compat(
        self,
        url: str,
        api_key: str,
        model: str,
        prompt: str,
        system_prompt: str,
        extra_headers: dict[str, str] | None = None,
    ) -> str:
        headers = {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}
        if extra_headers:
            headers.update(extra_headers)
        payload = {
            "model": model,
            "temperature": 0.2,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": prompt},
            ],
        }
        with httpx.Client(timeout=45.0) as client:
            resp = client.post(url, headers=headers, json=payload)
            resp.raise_for_status()
            data = resp.json()
        return data["choices"][0]["message"]["content"].strip()


def _extract_json(text: str) -> Any:
    cleaned = text.strip()
    fence = re.search(r"```(?:json)?\s*([\s\S]*?)```", cleaned)
    if fence:
        cleaned = fence.group(1).strip()
    return json.loads(cleaned)


llm_router = LLMRouter()
