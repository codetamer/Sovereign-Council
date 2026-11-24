"""Sovereign Multi-Seat AI Council — Multi-Provider Async Adapters.

Supports:
- Anthropic (Messages API, Prompt Caching, Thinking blocks, Tool calling, Vision)
- OpenAI (Chat Completions API, Function Calling, Prompt Cache tracking, Vision)
- Gemini (OpenAI-compatible & Google Generative Language APIs)
- DeepSeek (Reasoning traces for R1, Prompt Cache hits, Tool calling)
- OpenRouter (Unified routing, Prompt cache metrics)
- Ollama / Local (Zero cost, local LLM execution)
- Mock / Test (Deterministic testing and offline simulation)

Features:
- Accurate USD cost accounting with prompt-cache discounts
- Exponential backoff with jitter on 429 rate limits and 5xx errors
- Vision input handling (base64 data URIs)
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import mimetypes
import os
import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

import httpx

logger = logging.getLogger("council.providers")


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

@dataclass
class ToolCall:
    """Standardized representation of a model-requested tool invocation."""
    id: str
    name: str
    arguments: Dict[str, Any]


@dataclass
class LLMResponse:
    """Unified response container across all LLM providers."""
    content: str = ""
    thought: Optional[str] = None
    tool_calls: List[ToolCall] = field(default_factory=list)
    input_tokens: int = 0
    cached_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    raw_response: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Pricing Matrix ($ USD per 1M Tokens: Input, Cached Input, Output)
# ---------------------------------------------------------------------------

PRICING_TABLE_PER_MILLION: Dict[str, Tuple[float, float, float]] = {
    # Model prefix/match: (price_input, price_cache_read, price_output)
    "claude-3-7-sonnet": (3.00, 0.30, 15.00),
    "claude-3-5-sonnet": (3.00, 0.30, 15.00),
    "claude-3-5-haiku": (0.80, 0.08, 4.00),
    "claude-3-opus": (15.00, 1.50, 75.00),
    "gpt-4o": (2.50, 1.25, 10.00),
    "gpt-4o-mini": (0.15, 0.075, 0.60),
    "o1": (15.00, 7.50, 60.00),
    "o3-mini": (1.10, 0.55, 4.40),
    "deepseek-chat": (0.14, 0.014, 0.28),
    "deepseek-reasoner": (0.55, 0.14, 2.19),
    "deepseek-r1": (0.55, 0.14, 2.19),
    "gemini-2.0-flash": (0.10, 0.025, 0.40),
    "gemini-1.5-pro": (1.25, 0.3125, 5.00),
    "gemini-1.5-flash": (0.075, 0.01875, 0.30),
}


def calculate_cost_usd(
    model_id: str,
    input_tokens: int,
    cached_tokens: int,
    output_tokens: int,
) -> float:
    """Calculate exact USD cost based on token counts and model pricing."""
    model_lower = model_id.lower()
    pricing = (2.00, 0.50, 10.00)  # Default fallback rate

    for pattern, rates in sorted(PRICING_TABLE_PER_MILLION.items(), key=lambda x: len(x[0]), reverse=True):
        if pattern in model_lower:
            pricing = rates
            break

    in_price, cache_price, out_price = pricing
    # Input tokens minus cached tokens are charged at standard input rate
    uncached_input = max(0, input_tokens - cached_tokens)
    cost = (
        (uncached_input * in_price)
        + (cached_tokens * cache_price)
        + (output_tokens * out_price)
    ) / 1_000_000.0

    return round(cost, 6)


# ---------------------------------------------------------------------------
# Vision Helpers
# ---------------------------------------------------------------------------

def encode_image_file_to_base64(path: Union[str, Path]) -> Tuple[str, str]:
    """Read local image file and return (mime_type, base64_str)."""
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError(f"Image not found at {path}")

    mime, _ = mimetypes.guess_type(str(p))
    if not mime:
        mime = "image/png"

    with open(p, "rb") as f:
        b64_data = base64.b64encode(f.read()).decode("utf-8")

    return mime, b64_data


# ---------------------------------------------------------------------------
# Base Provider Adapter
# ---------------------------------------------------------------------------

class ProviderAdapter:
    """Base interface for asynchronous model provider adapters."""

    async def generate(
        self,
        model_id: str,
        system_prompt: str,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        config: Dict[str, Any],
    ) -> LLMResponse:
        raise NotImplementedError


# ---------------------------------------------------------------------------
# Anthropic Messages Adapter
# ---------------------------------------------------------------------------

class AnthropicAdapter(ProviderAdapter):
    """Adapter for Anthropic Messages API with prompt caching and thinking support."""

    def __init__(self, api_key: Optional[str] = None, client: Optional[httpx.AsyncClient] = None):
        self.api_key = api_key or os.environ.get("ANTHROPIC_API_KEY", "")
        self._client = client

    async def generate(
        self,
        model_id: str,
        system_prompt: str,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        config: Dict[str, Any],
    ) -> LLMResponse:
        if not self.api_key:
            raise ValueError("ANTHROPIC_API_KEY not configured.")

        # Convert tool schemas to Anthropic format
        anthropic_tools = []
        for t in tools:
            fn = t.get("function", t)
            anthropic_tools.append({
                "name": fn["name"],
                "description": fn["description"],
                "input_schema": fn.get("parameters", {"type": "object"}),
            })

        # Add prompt cache breakpoint to system prompt
        system_payload = [
            {
                "type": "text",
                "text": system_prompt,
                "cache_control": {"type": "ephemeral"},
            }
        ]

        # Convert standard messages to Anthropic format
        anthropic_messages = []
        for m in messages:
            role = m["role"]
            content = m["content"]
            if role == "system":
                continue
            if isinstance(content, str):
                anthropic_messages.append({"role": role, "content": content})
            elif isinstance(content, list):
                anth_blocks = []
                for b in content:
                    if isinstance(b, dict):
                        btype = b.get("type")
                        if btype == "text":
                            anth_blocks.append(b)
                        elif btype == "image":
                            if "source" in b:
                                anth_blocks.append(b)
                            elif "path" in b:
                                mime, b64 = encode_image_file_to_base64(b["path"])
                                anth_blocks.append({
                                    "type": "image",
                                    "source": {
                                        "type": "base64",
                                        "media_type": mime,
                                        "data": b64,
                                    },
                                })
                            else:
                                anth_blocks.append(b)
                        elif btype == "image_url":
                            url_val = b.get("image_url", {})
                            url_str = url_val.get("url", "") if isinstance(url_val, dict) else str(url_val)
                            if url_str.startswith("data:"):
                                header, b64_data = url_str.split(";base64,", 1)
                                media_type = header.replace("data:", "")
                                anth_blocks.append({
                                    "type": "image",
                                    "source": {
                                        "type": "base64",
                                        "media_type": media_type,
                                        "data": b64_data,
                                    },
                                })
                            elif Path(url_str).is_file():
                                mime, b64 = encode_image_file_to_base64(url_str)
                                anth_blocks.append({
                                    "type": "image",
                                    "source": {
                                        "type": "base64",
                                        "media_type": mime,
                                        "data": b64,
                                    },
                                })
                            else:
                                anth_blocks.append(b)
                        else:
                            anth_blocks.append(b)
                    else:
                        anth_blocks.append(b)
                anthropic_messages.append({"role": role, "content": anth_blocks})

        # Format request payload
        temperature = config.get("temperature", 0.7)
        max_tokens = config.get("max_tokens", 4096)
        payload: Dict[str, Any] = {
            "model": model_id,
            "system": system_payload,
            "messages": anthropic_messages,
            "max_tokens": max_tokens,
            "temperature": temperature,
        }
        if anthropic_tools:
            payload["tools"] = anthropic_tools

        headers = {
            "x-api-key": self.api_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }

        async def _do_post():
            client = self._client or httpx.AsyncClient(timeout=120.0)
            try:
                resp = await client.post("https://api.anthropic.com/v1/messages", headers=headers, json=payload)
                resp.raise_for_status()
                return resp.json()
            finally:
                if self._client is None:
                    await client.aclose()

        data = await call_with_retry(_do_post)

        # Parse response
        content_text = ""
        thought_text = None
        tool_calls: List[ToolCall] = []

        for block in data.get("content", []):
            btype = block.get("type")
            if btype == "text":
                content_text += block.get("text", "")
            elif btype == "thinking":
                thought_text = block.get("thinking", "")
            elif btype == "tool_use":
                tool_calls.append(ToolCall(
                    id=block.get("id", f"call_{len(tool_calls)}"),
                    name=block.get("name", ""),
                    arguments=block.get("input", {}),
                ))

        usage = data.get("usage", {})
        in_tok = usage.get("input_tokens", 0)
        cache_tok = usage.get("cache_read_input_tokens", 0)
        out_tok = usage.get("output_tokens", 0)
        cost = calculate_cost_usd(model_id, in_tok, cache_tok, out_tok)

        return LLMResponse(
            content=content_text,
            thought=thought_text,
            tool_calls=tool_calls,
            input_tokens=in_tok,
            cached_tokens=cache_tok,
            output_tokens=out_tok,
            cost_usd=cost,
            raw_response=data,
        )


# ---------------------------------------------------------------------------
# OpenAI-Compatible Adapter (OpenAI, DeepSeek, OpenRouter, Ollama, Gemini)
# ---------------------------------------------------------------------------

class OpenAICompatibleAdapter(ProviderAdapter):
    """Adapter for OpenAI, DeepSeek, OpenRouter, Gemini, and Ollama."""

    def __init__(
        self,
        base_url: str = "https://api.openai.com/v1",
        api_key: Optional[str] = None,
        default_headers: Optional[Dict[str, str]] = None,
        client: Optional[httpx.AsyncClient] = None,
        provider_name: str = "openai",
    ):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key or os.environ.get(f"{provider_name.upper()}_API_KEY", "")
        self.default_headers = default_headers or {}
        self._client = client
        self.provider_name = provider_name

    async def generate(
        self,
        model_id: str,
        system_prompt: str,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        config: Dict[str, Any],
    ) -> LLMResponse:
        # Prepare message stream
        formatted_messages = [{"role": "system", "content": system_prompt}]
        for m in messages:
            content = m["content"]
            if isinstance(content, list):
                openai_blocks = []
                for b in content:
                    if isinstance(b, dict):
                        btype = b.get("type")
                        if btype == "image":
                            if "source" in b:
                                src = b["source"]
                                media_type = src.get("media_type", "image/png")
                                data = src.get("data", "")
                                openai_blocks.append({
                                    "type": "image_url",
                                    "image_url": {"url": f"data:{media_type};base64,{data}"},
                                })
                            elif "path" in b:
                                mime, b64 = encode_image_file_to_base64(b["path"])
                                openai_blocks.append({
                                    "type": "image_url",
                                    "image_url": {"url": f"data:{mime};base64,{b64}"},
                                })
                            else:
                                openai_blocks.append(b)
                        elif btype == "image_url":
                            url_val = b.get("image_url", {})
                            url_str = url_val.get("url", "") if isinstance(url_val, dict) else str(url_val)
                            if not url_str.startswith("http") and not url_str.startswith("data:") and Path(url_str).is_file():
                                mime, b64 = encode_image_file_to_base64(url_str)
                                detail = url_val.get("detail", "auto") if isinstance(url_val, dict) else "auto"
                                openai_blocks.append({
                                    "type": "image_url",
                                    "image_url": {"url": f"data:{mime};base64,{b64}", "detail": detail},
                                })
                            else:
                                openai_blocks.append(b)
                        else:
                            openai_blocks.append(b)
                    else:
                        openai_blocks.append(b)
                formatted_messages.append({"role": m["role"], "content": openai_blocks})
            else:
                formatted_messages.append({"role": m["role"], "content": content})

        payload: Dict[str, Any] = {
            "model": model_id,
            "messages": formatted_messages,
            "temperature": config.get("temperature", 0.7),
            "max_tokens": config.get("max_tokens", 4096),
        }
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"

        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        headers.update(self.default_headers)

        endpoint = f"{self.base_url}/chat/completions"

        async def _do_post():
            client = self._client or httpx.AsyncClient(timeout=120.0)
            try:
                resp = await client.post(endpoint, headers=headers, json=payload)
                resp.raise_for_status()
                return resp.json()
            finally:
                if self._client is None:
                    await client.aclose()

        data = await call_with_retry(_do_post)

        # Parse OpenAI-compatible structure
        choice = data.get("choices", [{}])[0]
        message = choice.get("message", {})
        content = message.get("content") or ""

        # Extract reasoning content (DeepSeek R1 / o-series)
        thought = message.get("reasoning_content") or None

        tool_calls: List[ToolCall] = []
        raw_tool_calls = message.get("tool_calls", [])
        for tc in raw_tool_calls:
            fn = tc.get("function", {})
            try:
                args = json.loads(fn.get("arguments", "{}"))
            except Exception:
                args = {"raw": fn.get("arguments", "")}
            tool_calls.append(ToolCall(
                id=tc.get("id", f"call_{len(tool_calls)}"),
                name=fn.get("name", ""),
                arguments=args,
            ))

        usage = data.get("usage", {})
        in_tok = usage.get("prompt_tokens", 0)
        out_tok = usage.get("completion_tokens", 0)

        # Cache metrics
        prompt_details = usage.get("prompt_tokens_details", {})
        cached_tok = (
            prompt_details.get("cached_tokens", 0)
            or usage.get("prompt_cache_hit_tokens", 0)
        )

        cost = 0.0
        if self.provider_name != "ollama":
            cost = calculate_cost_usd(model_id, in_tok, cached_tok, out_tok)

        return LLMResponse(
            content=content,
            thought=thought,
            tool_calls=tool_calls,
            input_tokens=in_tok,
            cached_tokens=cached_tok,
            output_tokens=out_tok,
            cost_usd=cost,
            raw_response=data,
        )


# ---------------------------------------------------------------------------
# Mock / Test Provider (Offline Deterministic Testing)
# ---------------------------------------------------------------------------

class MockAdapter(ProviderAdapter):
    """Deterministic mock provider for offline tests, simulations, and dry runs."""

    def __init__(self, response_hook: Optional[Callable[..., LLMResponse]] = None):
        self.response_hook = response_hook

    async def generate(
        self,
        model_id: str,
        system_prompt: str,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        config: Dict[str, Any],
    ) -> LLMResponse:
        if self.response_hook:
            return self.response_hook(model_id, system_prompt, messages, tools, config)

        # Default smart mock: checks if last message invites action
        return LLMResponse(
            content="Mock analysis completed. Proposing initial framework.",
            thought="Internal mock deduction: consensus is achievable.",
            tool_calls=[
                ToolCall(
                    id="mock_call_1",
                    name="post_board",
                    arguments={"message": "Mock test response to the council board.", "mentions": []},
                )
            ],
            input_tokens=150,
            cached_tokens=50,
            output_tokens=40,
            cost_usd=0.00045,
            raw_response={"mock": True},
        )


# ---------------------------------------------------------------------------
# Exponential Backoff with Jitter
# ---------------------------------------------------------------------------

async def call_with_retry(
    async_fn: Callable[[], Any],
    max_retries: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 32.0,
    jitter: float = 0.5,
) -> Any:
    """Execute an async network call with exponential backoff and randomized jitter on 429/5xx."""
    last_exception = None

    for attempt in range(max_retries + 1):
        try:
            return await async_fn()
        except httpx.HTTPStatusError as e:
            last_exception = e
            status = e.response.status_code
            if status in (429, 500, 502, 503, 504) and attempt < max_retries:
                # Check Retry-After header
                retry_after_hdr = e.response.headers.get("retry-after")
                if retry_after_hdr:
                    try:
                        sleep_time = float(retry_after_hdr) + random.uniform(0.1, jitter)
                    except ValueError:
                        sleep_time = min(max_delay, base_delay * (2 ** attempt)) + random.uniform(0, jitter)
                else:
                    sleep_time = min(max_delay, base_delay * (2 ** attempt)) + random.uniform(0, jitter)

                logger.warning(
                    f"HTTP {status} encountered (attempt {attempt + 1}/{max_retries + 1}). "
                    f"Retrying in {sleep_time:.2f}s..."
                )
                await asyncio.sleep(sleep_time)
            else:
                raise e
        except (httpx.RequestError, httpx.TimeoutException) as e:
            last_exception = e
            if attempt < max_retries:
                sleep_time = min(max_delay, base_delay * (2 ** attempt)) + random.uniform(0, jitter)
                logger.warning(
                    f"Network error {type(e).__name__} (attempt {attempt + 1}/{max_retries + 1}). "
                    f"Retrying in {sleep_time:.2f}s..."
                )
                await asyncio.sleep(sleep_time)
            else:
                raise e

    raise last_exception or RuntimeError("Exceeded maximum retries.")


# ---------------------------------------------------------------------------
# Provider Factory
# ---------------------------------------------------------------------------

def get_provider_adapter(
    provider_name: str,
    api_key: Optional[str] = None,
    client: Optional[httpx.AsyncClient] = None,
) -> ProviderAdapter:
    """Instantiate and return the appropriate provider adapter."""
    p = provider_name.lower()

    if p == "anthropic":
        return AnthropicAdapter(api_key=api_key, client=client)

    elif p == "openai":
        return OpenAICompatibleAdapter(
            base_url="https://api.openai.com/v1",
            api_key=api_key or os.environ.get("OPENAI_API_KEY"),
            client=client,
            provider_name="openai",
        )

    elif p == "deepseek":
        return OpenAICompatibleAdapter(
            base_url="https://api.deepseek.com",
            api_key=api_key or os.environ.get("DEEPSEEK_API_KEY"),
            client=client,
            provider_name="deepseek",
        )

    elif p == "openrouter":
        return OpenAICompatibleAdapter(
            base_url="https://openrouter.ai/api/v1",
            api_key=api_key or os.environ.get("OPENROUTER_API_KEY"),
            default_headers={
                "HTTP-Referer": "https://sovereigncouncil.local",
                "X-Title": "Sovereign Council",
            },
            client=client,
            provider_name="openrouter",
        )

    elif p == "gemini":
        # Google Generative Language OpenAI compatibility endpoint
        gemini_key = api_key or os.environ.get("GEMINI_API_KEY", "")
        return OpenAICompatibleAdapter(
            base_url="https://generativelanguage.googleapis.com/v1beta/openai",
            api_key=gemini_key,
            client=client,
            provider_name="gemini",
        )

    elif p in ("ollama", "local"):
        return OpenAICompatibleAdapter(
            base_url="http://localhost:11434/v1",
            api_key="ollama",
            client=client,
            provider_name="ollama",
        )

    elif p in ("mock", "test"):
        return MockAdapter()

    else:
        # Fallback to OpenAI compatible
        return OpenAICompatibleAdapter(
            base_url="https://api.openai.com/v1",
            api_key=api_key,
            client=client,
            provider_name=provider_name,
        )
