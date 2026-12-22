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
import inspect
import json
import logging
import math
import mimetypes
import os
import random
import re
import stat
import threading
import time
import urllib.parse
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

import httpx

logger = logging.getLogger("council.providers")

BASE_DIR = Path(__file__).resolve().parent.parent
_ENV_LOADED = False
_OLLAMA_KEY_COUNTER = 0
_OLLAMA_KEY_LOCK = threading.Lock()
_OLLAMA_MODELS_CACHE: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
_OLLAMA_MODELS_CACHE_LOCK = threading.Lock()
_OLLAMA_REFRESH_TASK: Optional[asyncio.Task] = None
_REVOKED_KEY_TTL_SEC = 300.0
_REVOKED_KEYS: Dict[Tuple[str, str], float] = {}
_REVOKED_KEYS_LOCK = threading.Lock()
_CODEX_SSE_MAX_LINES = 50_000
_CODEX_SSE_MAX_BYTES = 16 * 1024 * 1024
_MAX_VISION_IMAGE_BYTES = 5 * 1024 * 1024
_ALLOWED_VISION_MIMES: Dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
}
DEFAULT_VISION_WORKSPACE_ROOT = BASE_DIR / "workspaces"
_SHARED_CLIENTS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient]" = weakref.WeakKeyDictionary()
_CLIENT_POOL_LOCK = threading.Lock()


def get_shared_async_client() -> httpx.AsyncClient:
    """Return a pooled httpx.AsyncClient bound to the current running event loop.

    Reuses persistent keep-alive connections across parallel seat waves and
    multi-step tool bursts while isolating clients per event loop lifecycle.
    """
    loop = asyncio.get_running_loop()
    with _CLIENT_POOL_LOCK:
        client = _SHARED_CLIENTS.get(loop)
        if client is None or client.is_closed:
            client = httpx.AsyncClient(
                timeout=httpx.Timeout(120.0, connect=15.0),
                limits=httpx.Limits(
                    max_connections=100,
                    max_keepalive_connections=40,
                    keepalive_expiry=60.0,
                ),
            )
            _SHARED_CLIENTS[loop] = client
        return client


async def close_shared_async_clients() -> None:
    """Gracefully close pooled httpx.AsyncClient instances (for shutdown)."""
    current_loop: Optional[asyncio.AbstractEventLoop] = None
    try:
        current_loop = asyncio.get_running_loop()
    except RuntimeError:
        pass

    to_close: List[httpx.AsyncClient] = []
    with _CLIENT_POOL_LOCK:
        if current_loop is not None and current_loop in _SHARED_CLIENTS:
            client = _SHARED_CLIENTS.pop(current_loop, None)
            if client is not None and not client.is_closed:
                to_close.append(client)

    for client in to_close:
        try:
            await client.aclose()
        except Exception as e:
            logger.debug(f"Error closing shared httpx.AsyncClient: {e}")


def parse_tool_arguments(raw_args: Any) -> Dict[str, Any]:
    """Robustly parse model-emitted tool arguments with recovery for common formatting quirks."""
    if raw_args is None:
        return {}
    if isinstance(raw_args, dict):
        return raw_args
    if not isinstance(raw_args, str):
        return {"raw": raw_args}

    text = raw_args.strip()
    if not text:
        return {}

    # Strip markdown code fences if present (e.g. ```json ... ```)
    if text.startswith("```"):
        lines = text.splitlines()
        if len(lines) >= 2 and lines[0].startswith("```"):
            lines = lines[1:]
            if lines and lines[-1].strip().startswith("```"):
                lines = lines[:-1]
            text = "\n".join(lines).strip()

    candidates = [text]
    # Sanitized variant: strip trailing commas before } or ]
    no_trailing_commas = re.sub(r",\s*([}\]])", r"\1", text)
    if no_trailing_commas != text:
        candidates.append(no_trailing_commas)

    # Substring variant: extract outermost JSON object if surrounded by stray text
    first_brace = text.find("{")
    last_brace = text.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        sub = text[first_brace:last_brace + 1]
        candidates.append(sub)
        sub_clean = re.sub(r",\s*([}\]])", r"\1", sub)
        if sub_clean != sub:
            candidates.append(sub_clean)

    for cand in candidates:
        try:
            parsed = json.loads(cand)
            # Handle double-encoded JSON strings
            if isinstance(parsed, str):
                try:
                    parsed2 = json.loads(parsed)
                    parsed = parsed2
                except Exception:
                    pass
            if isinstance(parsed, dict):
                return parsed
            return {"value": parsed}
        except Exception:
            continue

    return {"_parse_error": True, "raw": raw_args}


def load_env_file(env_path: Optional[Union[str, Path]] = None, override: bool = False) -> bool:
    """Load key=value pairs from .env into os.environ without extra dependencies."""
    global _ENV_LOADED
    if env_path is None and _ENV_LOADED and not override:
        return True

    path = Path(env_path) if env_path else (BASE_DIR / ".env")
    if not path.is_file():
        return False

    try:
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip()
            if not key:
                continue
            if len(val) >= 2 and ((val[0] == val[-1] == '"') or (val[0] == val[-1] == "'")):
                val = val[1:-1]
            if override or key not in os.environ:
                os.environ[key] = val
        _ENV_LOADED = True
        return True
    except Exception as e:
        logger.warning(f"Failed loading .env file from {path}: {e}")
        return False


load_env_file()


def get_ollama_api_keys(explicit_key: Optional[str] = None) -> List[str]:
    """Collect configured Ollama API keys from OLLAMA_API_KEYS and OLLAMA_API_KEY."""
    load_env_file()
    candidates: List[str] = []
    if explicit_key and explicit_key != "ollama":
        candidates.extend(explicit_key.replace(";", ",").split(","))
    else:
        for var_name in ("OLLAMA_API_KEYS", "OLLAMA_API_KEY"):
            raw = os.environ.get(var_name, "")
            if raw:
                candidates.extend(raw.replace("\n", ",").replace(";", ",").split(","))

    seen = set()
    keys: List[str] = []
    for item in candidates:
        k = item.strip()
        if k and k != "ollama" and k not in seen:
            seen.add(k)
            keys.append(k)
    return keys


def get_ollama_base_url(provider_name: str = "ollama", has_keys: Optional[bool] = None) -> str:
    """Resolve OpenAI-compatible base URL for Ollama Cloud or local Ollama daemon."""
    load_env_file()
    p = provider_name.lower()
    if p == "local":
        return os.environ.get("LOCAL_OLLAMA_BASE_URL", "http://localhost:11434/v1").rstrip("/")

    env_url = os.environ.get("OLLAMA_BASE_URL", "").strip()
    if env_url:
        normalized = env_url.rstrip("/")
        if normalized.endswith("/api"):
            normalized = normalized[:-4] + "/v1"
        elif not normalized.endswith("/v1"):
            normalized = normalized + "/v1"
        return normalized

    keys_present = has_keys if has_keys is not None else bool(get_ollama_api_keys())
    if keys_present or p in ("ollama_cloud", "ollama-cloud"):
        return "https://ollama.com/v1"
    return "http://localhost:11434/v1"


def get_configured_providers() -> Dict[str, bool]:
    """Return mapping of provider name -> whether credentials/endpoints are configured."""
    load_env_file()
    try:
        from orchestrator.openai_oauth import is_openai_oauth_configured
        oauth_ready = is_openai_oauth_configured()
    except Exception:
        oauth_ready = False
    return {
        "ollama": bool(get_ollama_api_keys()) or bool(os.environ.get("OLLAMA_BASE_URL")),
        "anthropic": bool(os.environ.get("ANTHROPIC_API_KEY")),
        "openai": bool(os.environ.get("OPENAI_API_KEY")),
        "openai_oauth": oauth_ready,
        "deepseek": bool(os.environ.get("DEEPSEEK_API_KEY")),
        "gemini": bool(os.environ.get("GEMINI_API_KEY")),
        "openrouter": bool(os.environ.get("OPENROUTER_API_KEY")),
    }


OLLAMA_CLOUD_MODELS_FALLBACK: List[Dict[str, Any]] = [
    {"model_id": "glm-5.3", "capabilities": ["completion", "thinking", "tools"]},
    {"model_id": "glm-5.3-flash", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "deepseek-v4.1-flash", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "deepseek-v4-pro:0813", "capabilities": ["completion", "tools", "thinking"]},
    {"model_id": "kimi-k3.1-pro", "capabilities": ["vision", "thinking", "completion", "tools"]},
    {"model_id": "kimi-k2.7-code", "capabilities": ["vision", "thinking", "completion", "tools"]},
    {"model_id": "gemma4:31b", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "mistral-large-4", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "mimo-v2.6-pro", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "muse-spark-open", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "nemotron-3-ultra", "capabilities": ["completion", "thinking", "tools"]},
    {"model_id": "gpt-oss:120b", "capabilities": ["completion", "tools", "thinking"]},
]


def _parse_ollama_tags_payload(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Parse /api/tags JSON payload into normalized model descriptor dicts."""
    models: List[Dict[str, Any]] = []
    for entry in payload.get("models", []):
        name = entry.get("name") or entry.get("model")
        if not name:
            continue
        caps = entry.get("capabilities") or []
        # Keep tool-capable completion models prioritized, still expose all valid ones
        if caps and "completion" not in caps and "tools" not in caps:
            continue
        models.append({"model_id": name, "capabilities": caps})
    return models


def _rotated_ollama_keys(keys: List[str]) -> List[str]:
    """Return Ollama API keys in rotated round-robin order for failover."""
    global _OLLAMA_KEY_COUNTER
    if not keys:
        return [""]
    if len(keys) == 1:
        return list(keys)
    with _OLLAMA_KEY_LOCK:
        start = _OLLAMA_KEY_COUNTER % len(keys)
        _OLLAMA_KEY_COUNTER += 1
    return keys[start:] + keys[:start]


async def fetch_ollama_models_async(
    force_refresh: bool = False,
    client: Optional[httpx.AsyncClient] = None,
) -> List[Dict[str, Any]]:
    """Non-blocking async discovery of Ollama Cloud/local models via /api/tags with 60s cache and key failover."""
    global _OLLAMA_MODELS_CACHE
    keys = get_ollama_api_keys()
    if not keys and not os.environ.get("OLLAMA_BASE_URL"):
        return []

    now = time.monotonic()
    with _OLLAMA_MODELS_CACHE_LOCK:
        cached_at, cached_models = _OLLAMA_MODELS_CACHE
        if not force_refresh and cached_models and (now - cached_at) < 60.0:
            return [dict(m) for m in cached_models]

    # Never hit external network during pytest unless forced
    if os.environ.get("PYTEST_CURRENT_TEST") and not force_refresh:
        return [dict(m) for m in OLLAMA_CLOUD_MODELS_FALLBACK]

    base_v1 = get_ollama_base_url("ollama", has_keys=bool(keys))
    host_root = base_v1[:-3] if base_v1.endswith("/v1") else base_v1
    tags_url = f"{host_root}/api/tags"
    key_seq = _rotated_ollama_keys(keys)

    owns_client = client is None
    active_client = client or httpx.AsyncClient(timeout=5.0)
    try:
        for idx, candidate_key in enumerate(key_seq):
            headers = {"Authorization": f"Bearer {candidate_key}"} if candidate_key else {}
            try:
                resp = await active_client.get(tags_url, headers=headers, timeout=5.0)
                resp.raise_for_status()
                models = _parse_ollama_tags_payload(resp.json())
                if models:
                    with _OLLAMA_MODELS_CACHE_LOCK:
                        _OLLAMA_MODELS_CACHE = (time.monotonic(), models)
                    return [dict(m) for m in models]
            except Exception as e:
                logger.debug(f"Ollama /api/tags lookup attempt #{idx + 1} failed: {e}")
                continue
    finally:
        if owns_client:
            try:
                await active_client.aclose()
            except Exception:
                pass

    return [dict(m) for m in OLLAMA_CLOUD_MODELS_FALLBACK]


def fetch_ollama_models(force_refresh: bool = False) -> List[Dict[str, Any]]:
    """Discover available Ollama Cloud/local models via /api/tags with a 60s cache.

    Non-blocking when called from a running asyncio event loop (schedules async refresh
    and returns cached/fallback catalog immediately); performs sync key-failover fetch
    only when invoked outside a running event loop.
    """
    global _OLLAMA_MODELS_CACHE
    keys = get_ollama_api_keys()
    if not keys and not os.environ.get("OLLAMA_BASE_URL"):
        return []

    now = time.monotonic()
    with _OLLAMA_MODELS_CACHE_LOCK:
        cached_at, cached_models = _OLLAMA_MODELS_CACHE
        if not force_refresh and cached_models and (now - cached_at) < 60.0:
            return [dict(m) for m in cached_models]

    # Never hit external network during pytest unless forced
    if os.environ.get("PYTEST_CURRENT_TEST") and not force_refresh:
        return [dict(m) for m in OLLAMA_CLOUD_MODELS_FALLBACK]

    # If called from an active event loop, avoid blocking the loop!
    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    if running_loop is not None and running_loop.is_running():
        global _OLLAMA_REFRESH_TASK
        try:
            if _OLLAMA_REFRESH_TASK is None or _OLLAMA_REFRESH_TASK.done():
                task = running_loop.create_task(fetch_ollama_models_async(force_refresh=force_refresh))
                _OLLAMA_REFRESH_TASK = task

                def _clear_task(done_task: asyncio.Task) -> None:
                    global _OLLAMA_REFRESH_TASK
                    if _OLLAMA_REFRESH_TASK is done_task:
                        _OLLAMA_REFRESH_TASK = None
                    try:
                        done_task.exception()
                    except (asyncio.CancelledError, Exception):
                        pass

                task.add_done_callback(_clear_task)
        except Exception:
            pass
        with _OLLAMA_MODELS_CACHE_LOCK:
            _, cached_models = _OLLAMA_MODELS_CACHE
            if cached_models:
                return [dict(m) for m in cached_models]
        return [dict(m) for m in OLLAMA_CLOUD_MODELS_FALLBACK]

    base_v1 = get_ollama_base_url("ollama", has_keys=bool(keys))
    host_root = base_v1[:-3] if base_v1.endswith("/v1") else base_v1
    tags_url = f"{host_root}/api/tags"
    key_seq = _rotated_ollama_keys(keys)

    for idx, candidate_key in enumerate(key_seq):
        headers = {"Authorization": f"Bearer {candidate_key}"} if candidate_key else {}
        try:
            resp = httpx.get(tags_url, headers=headers, timeout=5.0)
            resp.raise_for_status()
            models = _parse_ollama_tags_payload(resp.json())
            if models:
                with _OLLAMA_MODELS_CACHE_LOCK:
                    _OLLAMA_MODELS_CACHE = (time.monotonic(), models)
                return [dict(m) for m in models]
        except Exception as e:
            logger.debug(f"Ollama /api/tags sync lookup attempt #{idx + 1} failed: {e}")
            continue

    return [dict(m) for m in OLLAMA_CLOUD_MODELS_FALLBACK]


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

THINKING_LEVELS: Tuple[str, ...] = ("auto", "off", "low", "medium", "high", "xhigh")


def normalize_thinking_level(raw: Any, default: str = "auto") -> str:
    """Normalize thinking/reasoning level strings into a canonical value."""
    if raw is None:
        return default
    val = str(raw).strip().lower().replace("-", "_").replace(" ", "_")
    aliases = {
        "": default,
        "default": "auto",
        "auto": "auto",
        "none": "off",
        "disabled": "off",
        "off": "off",
        "minimal": "low",
        "low": "low",
        "med": "medium",
        "medium": "medium",
        "high": "high",
        "max": "xhigh",
        "very_high": "xhigh",
        "extra_high": "xhigh",
        "xhigh": "xhigh",
    }
    return aliases.get(val, default)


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
    finish_reason: Optional[str] = None
    raw_response: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Pricing Matrix ($ USD per 1M Tokens: Input, Cached Input, Output)
# ---------------------------------------------------------------------------

PRICING_TABLE_PER_MILLION: Dict[str, Tuple[float, float, float]] = {
    # Model prefix/match: (price_input, price_cache_read, price_output)
    "claude-opus-4-1": (15.00, 1.50, 75.00),
    "claude-opus-4": (15.00, 1.50, 75.00),
    "claude-sonnet-4-5": (3.00, 0.30, 15.00),
    "claude-sonnet-4": (3.00, 0.30, 15.00),
    "claude-haiku-4-5": (1.00, 0.10, 5.00),
    "claude-haiku-4": (0.80, 0.08, 4.00),
    "claude-3-7-sonnet": (3.00, 0.30, 15.00),
    "claude-3-5-sonnet": (3.00, 0.30, 15.00),
    "claude-3-5-haiku": (0.80, 0.08, 4.00),
    "claude-3-opus": (15.00, 1.50, 75.00),
    "gpt-5": (1.25, 0.125, 10.00),
    "gpt-5.1-codex-mini": (0.25, 0.025, 2.00),
    "gpt-5-mini": (0.25, 0.025, 2.00),
    "gpt-5-nano": (0.05, 0.005, 0.40),
    "gpt-4.1": (2.00, 0.50, 8.00),
    "gpt-4.1-mini": (0.40, 0.10, 1.60),
    "gpt-4.1-nano": (0.10, 0.025, 0.40),
    "gpt-4o": (2.50, 1.25, 10.00),
    "gpt-4o-mini": (0.15, 0.075, 0.60),
    "o1": (15.00, 7.50, 60.00),
    "o1-mini": (1.10, 0.55, 4.40),
    "o3": (2.00, 0.50, 8.00),
    "o3-mini": (1.10, 0.55, 4.40),
    "o4-mini": (1.10, 0.275, 4.40),
    "deepseek-v4-pro": (0.55, 0.14, 2.19),
    "deepseek-v4.1-flash": (0.27, 0.07, 1.10),
    "deepseek-v4": (0.27, 0.07, 1.10),
    "deepseek-v3": (0.27, 0.07, 1.10),
    "deepseek-chat": (0.27, 0.07, 1.10),
    "deepseek-reasoner": (0.55, 0.14, 2.19),
    "deepseek-r1": (0.55, 0.14, 2.19),
    "gemini-2.5-pro": (1.25, 0.3125, 10.00),
    "gemini-2.5-flash": (0.30, 0.075, 2.50),
    "gemini-2.5-flash-lite": (0.10, 0.025, 0.40),
    "gemini-2.0-flash": (0.10, 0.025, 0.40),
    "gemini-1.5-pro": (1.25, 0.3125, 5.00),
    "gemini-1.5-flash": (0.075, 0.01875, 0.30),
}


def _match_pricing_rates(model_id: str) -> Tuple[float, float, float]:
    """Match model_id against PRICING_TABLE_PER_MILLION using token boundaries (no substring collisions)."""
    model_lower = (model_id or "").strip().lower()
    if model_lower.endswith(":free"):
        return (0.0, 0.0, 0.0)

    bare_model = model_lower.split("/")[-1].split(":")[0]
    for pattern, rates in sorted(PRICING_TABLE_PER_MILLION.items(), key=lambda x: len(x[0]), reverse=True):
        pat_re = re.compile(rf"(?<![a-z0-9]){re.escape(pattern)}(?![a-z0-9])")
        if pat_re.search(bare_model) or pat_re.search(model_lower):
            return rates
    return (2.00, 0.50, 10.00)  # Default fallback rate


def calculate_cost_usd(
    model_id: str,
    input_tokens: int,
    cached_tokens: int,
    output_tokens: int,
    *,
    cache_creation_tokens: int = 0,
    input_tokens_includes_cache: bool = True,
) -> float:
    """Calculate exact USD cost based on token counts and model pricing.

    - OpenAI/DeepSeek/Gemini (`input_tokens_includes_cache=True`): `input_tokens` already
      includes `cached_tokens`, so uncached input = `max(0, input_tokens - cached_tokens - cache_creation_tokens)`.
    - Anthropic (`input_tokens_includes_cache=False`): `usage.input_tokens` is strictly
      uncached input tokens; `cache_read_input_tokens` (`cached_tokens`) are billed at cache_price
      and `cache_creation_input_tokens` (`cache_creation_tokens`) at 1.25x base input price.
    """
    in_price, cache_price, out_price = _match_pricing_rates(model_id)
    in_tok = max(0, int(input_tokens or 0))
    cache_read = max(0, int(cached_tokens or 0))
    cache_create = max(0, int(cache_creation_tokens or 0))
    out_tok = max(0, int(output_tokens or 0))

    if input_tokens_includes_cache:
        uncached_input = max(0, in_tok - cache_read - cache_create)
    else:
        uncached_input = in_tok

    cache_create_price = in_price * 1.25
    cost = (
        (uncached_input * in_price)
        + (cache_read * cache_price)
        + (cache_create * cache_create_price)
        + (out_tok * out_price)
    ) / 1_000_000.0

    return round(cost, 6)


# ---------------------------------------------------------------------------
# Vision Helpers
# ---------------------------------------------------------------------------

def _resolve_effective_thinking_level(config: Dict[str, Any]) -> str:
    """Resolve thinking level with `thinking_level` overriding legacy `reasoning_effort`.

    Ignores None and blank string values so unset keys never shadow the fallback field.
    """
    cfg = config or {}
    raw_tl = cfg.get("thinking_level")
    if raw_tl is not None and str(raw_tl).strip():
        return normalize_thinking_level(raw_tl, default="auto")
    raw_re = cfg.get("reasoning_effort")
    if raw_re is not None and str(raw_re).strip():
        return normalize_thinking_level(raw_re, default="auto")
    return "auto"


def _get_model_max_output_tokens(model_id: str) -> Optional[int]:
    """Return known hard output token ceiling for models with lower limits."""
    bare = (model_id or "").strip().lower().split("/")[-1].split(":")[0]
    if not bare:
        return None
    if re.match(r"^claude-3-5-sonnet-20240620(?:$|-)", bare):
        return 4096
    if re.match(r"^claude-3-5-(?:sonnet|haiku)(?:$|-)", bare):
        return 8192
    if re.match(r"^claude-3-(?:opus|sonnet|haiku)(?:$|-)", bare):
        return 4096
    if re.match(r"^deepseek-chat(?:$|-)", bare) or re.match(r"^deepseek-v3(?:$|-|\.)", bare):
        return 8192
    if re.match(r"^gpt-4o(?:-mini)?(?:$|-)", bare):
        return 16384
    if re.match(r"^gpt-4-(?:turbo|0125|1106)(?:$|-)", bare) or bare == "gpt-4":
        return 4096
    return None


def _resolve_allowed_image_path(
    path: Union[str, Path],
    allowed_root: Optional[Union[str, Path]] = None,
) -> Optional[Path]:
    """Resolve a local image path strictly inside `allowed_root` with MIME/extension allowlist."""
    raw = str(path)
    if not raw or "\x00" in raw or len(raw) >= 4096:
        return None
    root_base = Path(allowed_root) if allowed_root is not None else DEFAULT_VISION_WORKSPACE_ROOT
    try:
        root_resolved = root_base.resolve(strict=False)
        p = Path(raw)
        resolved = p.resolve(strict=False) if p.is_absolute() else (root_resolved / p).resolve(strict=False)
        rel = resolved.relative_to(root_resolved)
    except (OSError, ValueError):
        return None

    if any(part == ".auth" for part in rel.parts):
        return None
    if resolved.suffix.lower() not in _ALLOWED_VISION_MIMES:
        return None
    return resolved


def encode_image_file_to_base64(
    path: Union[str, Path],
    *,
    allowed_root: Optional[Union[str, Path]] = None,
    max_bytes: int = _MAX_VISION_IMAGE_BYTES,
) -> Tuple[str, str]:
    """Read a workspace-confined local image file and return (mime_type, base64_str)."""
    resolved = _resolve_allowed_image_path(path, allowed_root=allowed_root)
    if resolved is None:
        raise ValueError(f"Image path is outside the allowed workspace root or has an unsupported type: {path}")

    open_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(str(resolved), open_flags)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Image not found at {path}") from exc
    except OSError as exc:
        raise ValueError(f"Refusing to open image path {path}: {exc}") from exc

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"Image path is not a regular file: {path}")
        if st.st_size > max_bytes:
            raise ValueError(f"Image exceeds maximum allowed size ({max_bytes} bytes): {path}")
        with os.fdopen(fd, "rb") as fh:
            fd = -1
            raw = fh.read(max_bytes + 1)
    finally:
        if fd >= 0:
            os.close(fd)

    if len(raw) > max_bytes:
        raise ValueError(f"Image exceeds maximum allowed size ({max_bytes} bytes): {path}")

    mime = _ALLOWED_VISION_MIMES[resolved.suffix.lower()]
    return mime, base64.b64encode(raw).decode("ascii")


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

    async def aclose(self) -> None:
        """Close any adapter-owned HTTP resources (no-op for shared/injected clients)."""
        return None


# ---------------------------------------------------------------------------
# Anthropic Messages Adapter
# ---------------------------------------------------------------------------

class AnthropicAdapter(ProviderAdapter):
    """Adapter for Anthropic Messages API with prompt caching and thinking support."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        client: Optional[httpx.AsyncClient] = None,
        allowed_image_root: Optional[Union[str, Path]] = None,
    ):
        self.api_key = api_key or os.environ.get("ANTHROPIC_API_KEY", "")
        self._client = client
        self._allowed_image_root = allowed_image_root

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
                "name": fn.get("name", ""),
                "description": fn.get("description") or "",
                "input_schema": fn.get("parameters", {"type": "object"}),
            })

        # Add prompt cache breakpoint to system prompt (Anthropic requires non-empty text)
        system_payload = [
            {
                "type": "text",
                "text": system_prompt if system_prompt else "You are a helpful AI assistant.",
                "cache_control": {"type": "ephemeral"},
            }
        ]

        # Convert standard messages to Anthropic format
        anthropic_messages = []
        for m in messages:
            raw_role = str(m.get("role") or "user")
            content = m.get("content")
            if raw_role == "system":
                continue
            if raw_role == "tool":
                role = "user"
                if isinstance(content, str):
                    content = f"[TOOL_RESULT]\n{content}" if content else "[TOOL_RESULT] (empty)"
            elif raw_role in ("user", "assistant"):
                role = raw_role
            else:
                role = "user"

            if content is None:
                content = "[Called tool(s)]" if m.get("tool_calls") else "(empty)"

            if isinstance(content, str):
                safe_text = content if content.strip() else "(empty)"
                anthropic_messages.append({"role": role, "content": safe_text})
            elif isinstance(content, list):
                anth_blocks = []
                for b in content:
                    if isinstance(b, dict):
                        btype = b.get("type")
                        if btype == "text":
                            txt = b.get("text", "")
                            if txt:
                                anth_blocks.append(b)
                        elif btype == "image":
                            if "source" in b:
                                anth_blocks.append(b)
                            elif "path" in b:
                                mime, b64 = encode_image_file_to_base64(
                                    b["path"],
                                    allowed_root=self._allowed_image_root,
                                )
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
                                if ";base64," in url_str:
                                    header, b64_data = url_str.split(";base64,", 1)
                                    media_type = header[5:].split(";")[0] or "image/png"
                                    anth_blocks.append({
                                        "type": "image",
                                        "source": {
                                            "type": "base64",
                                            "media_type": media_type,
                                            "data": b64_data,
                                        },
                                    })
                                else:
                                    header, _, payload_data = url_str[5:].partition(",")
                                    media_type = (header.split(";")[0] or "").strip().lower()
                                    if media_type.startswith("image/") and payload_data:
                                        raw_bytes = urllib.parse.unquote_to_bytes(payload_data)
                                        anth_blocks.append({
                                            "type": "image",
                                            "source": {
                                                "type": "base64",
                                                "media_type": media_type,
                                                "data": base64.b64encode(raw_bytes).decode("ascii"),
                                            },
                                        })
                                    else:
                                        anth_blocks.append({
                                            "type": "text",
                                            "text": f"[Omitted non-base64 data URI ({media_type or 'unknown'})]",
                                        })
                            else:
                                if url_str.startswith(("http://", "https://")):
                                    anth_blocks.append({
                                        "type": "text",
                                        "text": f"[Image URL: {url_str}]",
                                    })
                                else:
                                    allowed_local = _resolve_allowed_image_path(
                                        url_str,
                                        allowed_root=self._allowed_image_root,
                                    )
                                    is_local_file = False
                                    if allowed_local is not None:
                                        try:
                                            is_local_file = allowed_local.is_file()
                                        except OSError:
                                            is_local_file = False
                                    if is_local_file and allowed_local is not None:
                                        mime, b64 = encode_image_file_to_base64(
                                            allowed_local,
                                            allowed_root=self._allowed_image_root,
                                        )
                                        anth_blocks.append({
                                            "type": "image",
                                            "source": {
                                                "type": "base64",
                                                "media_type": mime,
                                                "data": b64,
                                            },
                                        })
                                    else:
                                        anth_blocks.append({
                                            "type": "text",
                                            "text": "[Omitted disallowed local image path]" if url_str else "[Image]",
                                        })
                        else:
                            anth_blocks.append(b)
                    else:
                        anth_blocks.append({"type": "text", "text": str(b)})
                if not anth_blocks:
                    anth_blocks.append({"type": "text", "text": "(empty)"})
                anthropic_messages.append({"role": role, "content": anth_blocks})
            else:
                anthropic_messages.append({"role": role, "content": str(content) or "(empty)"})

        # Add ephemeral cache breakpoint on the history block (messages[0]) BEFORE merging
        # consecutive same-role messages, so Anthropic both receives valid role alternation
        # AND caches the append-only history prefix separately from the volatile tail block.
        if len(anthropic_messages) >= 2 and anthropic_messages[0]["role"] == "user":
            hist_content = anthropic_messages[0]["content"]
            if isinstance(hist_content, str):
                anthropic_messages[0]["content"] = [
                    {
                        "type": "text",
                        "text": hist_content,
                        "cache_control": {"type": "ephemeral"},
                    }
                ]
            elif isinstance(hist_content, list) and hist_content and isinstance(hist_content[-1], dict):
                hist_content[-1] = {**hist_content[-1], "cache_control": {"type": "ephemeral"}}

        # Merge consecutive same-role messages (Anthropic requires strict role alternation)
        merged_messages: List[Dict[str, Any]] = []
        for msg in anthropic_messages:
            if merged_messages and merged_messages[-1]["role"] == msg["role"]:
                prev_c = merged_messages[-1]["content"]
                curr_c = msg["content"]
                prev_blocks = prev_c if isinstance(prev_c, list) else [{"type": "text", "text": str(prev_c)}]
                curr_blocks = curr_c if isinstance(curr_c, list) else [{"type": "text", "text": str(curr_c)}]
                merged_messages[-1]["content"] = prev_blocks + curr_blocks
            else:
                merged_messages.append(msg)
        anthropic_messages = merged_messages

        # Format request payload
        thinking_level = _resolve_effective_thinking_level(config)
        anthropic_budgets = {"low": 2048, "medium": 6144, "high": 12288, "xhigh": 20480}
        model_max_cap = _get_model_max_output_tokens(model_id)
        default_max_tok = 24576 if thinking_level in ("high", "xhigh") else 16384
        max_tokens = int(config.get("max_tokens") or default_max_tok)
        if model_max_cap is not None:
            max_tokens = min(max_tokens, model_max_cap)
        temperature = config.get("temperature", 0.7)

        payload: Dict[str, Any] = {
            "model": model_id,
            "system": system_payload,
            "messages": anthropic_messages,
            "max_tokens": max_tokens,
            "temperature": temperature,
        }
        if thinking_level in anthropic_budgets:
            budget_tok = max(1024, int(config.get("thinking_budget_tokens") or anthropic_budgets[thinking_level]))
            if model_max_cap is not None:
                budget_tok = min(budget_tok, max(1024, model_max_cap - 1024))
                payload["max_tokens"] = min(model_max_cap, max(max_tokens, budget_tok + 1024))
            else:
                payload["max_tokens"] = max(max_tokens, budget_tok + 4096)
            payload["thinking"] = {"type": "enabled", "budget_tokens": budget_tok}
            payload["temperature"] = 1.0  # Required by Anthropic Messages API when thinking is enabled
        elif thinking_level == "off":
            payload["thinking"] = {"type": "disabled"}

        if anthropic_tools:
            payload["tools"] = anthropic_tools

        headers = {
            "x-api-key": self.api_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }

        async def _do_post():
            client = self._client if self._client is not None else get_shared_async_client()
            active_payload = dict(payload)
            try:
                resp = await client.post("https://api.anthropic.com/v1/messages", headers=headers, json=active_payload)
                resp.raise_for_status()
                return resp.json()
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 400 and "thinking" in active_payload:
                    err_body = (exc.response.text or "").lower()
                    if any(tok in err_body for tok in ("thinking", "budget", "unsupported", "not supported")):
                        active_payload.pop("thinking", None)
                        active_payload["temperature"] = temperature
                        logger.info(
                            f"anthropic/{model_id} rejected thinking parameter; retrying cleanly without thinking."
                        )
                        resp = await client.post("https://api.anthropic.com/v1/messages", headers=headers, json=active_payload)
                        resp.raise_for_status()
                        return resp.json()
                raise

        data = await call_with_retry(_do_post)

        # Parse response
        content_text = ""
        thought_parts: List[str] = []
        tool_calls: List[ToolCall] = []

        for block in (data.get("content") or []):
            btype = block.get("type")
            if btype == "text":
                content_text += block.get("text", "")
            elif btype == "thinking":
                t_val = block.get("thinking", "")
                if t_val:
                    thought_parts.append(t_val)
            elif btype == "tool_use":
                tool_calls.append(ToolCall(
                    id=block.get("id", f"call_{len(tool_calls)}"),
                    name=block.get("name", ""),
                    arguments=parse_tool_arguments(block.get("input", {})),
                ))

        thought_text = "\n".join(thought_parts) if thought_parts else None
        usage = data.get("usage") or {}
        uncached_in_tok = int(usage.get("input_tokens") or 0)
        cache_read_tok = int(usage.get("cache_read_input_tokens") or 0)
        cache_create_tok = int(usage.get("cache_creation_input_tokens") or 0)
        out_tok = int(usage.get("output_tokens") or 0)
        total_in_tok = uncached_in_tok + cache_read_tok + cache_create_tok
        cost = calculate_cost_usd(
            model_id,
            uncached_in_tok,
            cache_read_tok,
            out_tok,
            cache_creation_tokens=cache_create_tok,
            input_tokens_includes_cache=False,
        )

        return LLMResponse(
            content=content_text,
            thought=thought_text,
            tool_calls=tool_calls,
            input_tokens=total_in_tok,
            cached_tokens=cache_read_tok,
            output_tokens=out_tok,
            cost_usd=cost,
            finish_reason=data.get("stop_reason"),
            raw_response=data,
        )


# ---------------------------------------------------------------------------
# OpenAI-Compatible Adapter (OpenAI, DeepSeek, OpenRouter, Ollama, Gemini)
# ---------------------------------------------------------------------------

class OpenAICompatibleAdapter(ProviderAdapter):
    """Adapter for OpenAI, DeepSeek, OpenRouter, Gemini, and Ollama (Cloud & Local)."""

    def __init__(
        self,
        base_url: str = "https://api.openai.com/v1",
        api_key: Optional[str] = None,
        api_keys: Optional[List[str]] = None,
        default_headers: Optional[Dict[str, str]] = None,
        client: Optional[httpx.AsyncClient] = None,
        provider_name: str = "openai",
        allowed_image_root: Optional[Union[str, Path]] = None,
    ):
        self.base_url = base_url.rstrip("/")
        resolved_keys = [k.strip() for k in (api_keys or []) if k and k.strip()]
        primary = api_key or (resolved_keys[0] if resolved_keys else os.environ.get(f"{provider_name.upper()}_API_KEY", ""))
        self.api_key = primary
        self.api_keys = resolved_keys or ([primary] if primary else [])
        self.default_headers = default_headers or {}
        self._client = client
        self.provider_name = provider_name
        self._allowed_image_root = allowed_image_root

    def _next_api_key_sequence(self) -> List[str]:
        """Return ordered API keys for round-robin load sharing and failover."""
        global _OLLAMA_KEY_COUNTER
        if len(self.api_keys) <= 1:
            return [self.api_key] if self.api_key else [""]
        with _OLLAMA_KEY_LOCK:
            start = _OLLAMA_KEY_COUNTER % len(self.api_keys)
            _OLLAMA_KEY_COUNTER += 1
        rotated = self.api_keys[start:] + self.api_keys[:start]
        now = time.monotonic()
        with _REVOKED_KEYS_LOCK:
            expired = [pair for pair, ts in _REVOKED_KEYS.items() if (now - ts) >= _REVOKED_KEY_TTL_SEC]
            for pair in expired:
                del _REVOKED_KEYS[pair]
            revoked_snapshot = {k for (ep, k) in _REVOKED_KEYS if ep == self.base_url}
        if not revoked_snapshot:
            return rotated
        valid_keys = [k for k in rotated if k not in revoked_snapshot]
        revoked_keys = [k for k in rotated if k in revoked_snapshot]
        return valid_keys + revoked_keys if valid_keys else rotated

    @staticmethod
    def _is_reasoning_model_without_temp_max_tokens(model_id: str) -> bool:
        """Return True for OpenAI o1/o3/o4/gpt-5 series models that reject temperature/max_tokens."""
        bare_model = (model_id or "").strip().lower().split("/")[-1].split(":")[0]
        return bool(re.match(r"^(?:o[134]|gpt-5)(?:$|[-.])", bare_model))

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
            content = m.get("content")
            if isinstance(content, list):
                openai_blocks = []
                for b in content:
                    if isinstance(b, dict):
                        btype = b.get("type")
                        if btype == "image":
                            detail = b.get("detail")
                            if "source" in b:
                                src = b["source"]
                                media_type = src.get("media_type", "image/png")
                                data = src.get("data", "")
                                img_obj: Dict[str, Any] = {"url": f"data:{media_type};base64,{data}"}
                                if detail in ("low", "high", "auto"):
                                    img_obj["detail"] = detail
                                openai_blocks.append({
                                    "type": "image_url",
                                    "image_url": img_obj,
                                })
                            elif "path" in b:
                                mime, b64 = encode_image_file_to_base64(
                                    b["path"],
                                    allowed_root=self._allowed_image_root,
                                )
                                img_obj = {"url": f"data:{mime};base64,{b64}"}
                                if detail in ("low", "high", "auto"):
                                    img_obj["detail"] = detail
                                openai_blocks.append({
                                    "type": "image_url",
                                    "image_url": img_obj,
                                })
                            else:
                                openai_blocks.append(b)
                        elif btype == "image_url":
                            url_val = b.get("image_url", {})
                            url_str = url_val.get("url", "") if isinstance(url_val, dict) else str(url_val)
                            if url_str.startswith(("http://", "https://", "data:image/")):
                                openai_blocks.append(b)
                            elif url_str.startswith("data:"):
                                openai_blocks.append({
                                    "type": "text",
                                    "text": "[Omitted non-image data URI]",
                                })
                            else:
                                allowed_local = _resolve_allowed_image_path(
                                    url_str,
                                    allowed_root=self._allowed_image_root,
                                )
                                is_local_file = False
                                if allowed_local is not None:
                                    try:
                                        is_local_file = allowed_local.is_file()
                                    except OSError:
                                        is_local_file = False
                                if is_local_file and allowed_local is not None:
                                    mime, b64 = encode_image_file_to_base64(
                                        allowed_local,
                                        allowed_root=self._allowed_image_root,
                                    )
                                    detail = url_val.get("detail", "auto") if isinstance(url_val, dict) else "auto"
                                    openai_blocks.append({
                                        "type": "image_url",
                                        "image_url": {"url": f"data:{mime};base64,{b64}", "detail": detail},
                                    })
                                else:
                                    openai_blocks.append({
                                        "type": "text",
                                        "text": "[Omitted disallowed local image path]" if url_str else "[Image]",
                                    })
                        else:
                            openai_blocks.append(b)
                    else:
                        openai_blocks.append(b)
                formatted_messages.append({"role": m["role"], "content": openai_blocks})
            else:
                formatted_messages.append({"role": m["role"], "content": content})

        thinking_level = _resolve_effective_thinking_level(config)
        model_max_cap = _get_model_max_output_tokens(model_id)
        default_max_tok = 32768 if thinking_level == "xhigh" else (24576 if thinking_level == "high" else 16384)
        payload: Dict[str, Any] = {
            "model": model_id,
            "messages": formatted_messages,
        }
        if not self._is_reasoning_model_without_temp_max_tokens(model_id):
            payload["temperature"] = config.get("temperature", 0.7)
            req_max_tok = int(config.get("max_tokens") or default_max_tok)
            if model_max_cap is not None:
                req_max_tok = min(req_max_tok, model_max_cap)
            payload["max_tokens"] = req_max_tok
        elif "max_completion_tokens" in config:
            payload["max_completion_tokens"] = config["max_completion_tokens"]

        # Map canonical thinking_level to OpenAI-compatible reasoning_effort
        effort_map = {
            "off": "none",
            "low": "low",
            "medium": "medium",
            "high": "high",
            "xhigh": "xhigh" if self.provider_name in ("openai", "openrouter") else "high",
        }
        if thinking_level in effort_map:
            payload["reasoning_effort"] = effort_map[thinking_level]

        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"

        endpoint = f"{self.base_url}/chat/completions"

        async def _do_post():
            last_err: Optional[Exception] = None
            client = self._client if self._client is not None else get_shared_async_client()
            key_sequence = self._next_api_key_sequence()
            active_payload = dict(payload)
            for idx, candidate_key in enumerate(key_sequence):
                headers = {"Content-Type": "application/json"}
                if candidate_key:
                    headers["Authorization"] = f"Bearer {candidate_key}"
                headers.update(self.default_headers)
                try:
                    while True:
                        try:
                            resp = await client.post(endpoint, headers=headers, json=active_payload)
                            resp.raise_for_status()
                            if candidate_key:
                                with _REVOKED_KEYS_LOCK:
                                    _REVOKED_KEYS.pop((self.base_url, candidate_key), None)
                            return resp.json()
                        except httpx.HTTPStatusError as exc:
                            # Gracefully fall back in a loop: xhigh -> high -> pop("reasoning_effort")
                            if exc.response.status_code == 400 and "reasoning_effort" in active_payload:
                                err_body = (exc.response.text or "").lower()
                                if any(tok in err_body for tok in ("reasoning_effort", "reasoning", "effort", "xhigh", "unsupported")):
                                    if active_payload.get("reasoning_effort") == "xhigh":
                                        active_payload["reasoning_effort"] = "high"
                                    else:
                                        active_payload.pop("reasoning_effort", None)
                                    logger.info(
                                        f"{self.provider_name}/{model_id} rejected reasoning_effort; retrying cleanly with {active_payload.get('reasoning_effort', 'provider default')}."
                                    )
                                    continue
                            raise
                except httpx.HTTPStatusError as exc:
                    last_err = exc
                    if exc.response.status_code == 401 and candidate_key:
                        with _REVOKED_KEYS_LOCK:
                            _REVOKED_KEYS[(self.base_url, candidate_key)] = time.monotonic()
                    # Fail over immediately to next rotated key on quota/auth errors before outer backoff
                    if exc.response.status_code in (401, 403, 429) and idx + 1 < len(key_sequence):
                        logger.warning(
                            f"{self.provider_name} key #{idx + 1} returned HTTP {exc.response.status_code}; failing over to next key."
                        )
                        continue
                    raise
            if last_err:
                raise last_err

        data = await call_with_retry(_do_post)

        # Parse OpenAI-compatible structure safely
        choices = data.get("choices") or []
        choice = choices[0] if choices else {}
        message = choice.get("message") or {}
        raw_content = message.get("content")
        thought_parts: List[str] = []
        if isinstance(raw_content, list):
            text_parts: List[str] = []
            for blk in raw_content:
                if isinstance(blk, dict):
                    btype = str(blk.get("type") or "").lower()
                    if btype in ("thinking", "reasoning", "reasoning_content"):
                        t_val = blk.get("thinking") or blk.get("reasoning") or blk.get("text") or ""
                        if isinstance(t_val, str) and t_val.strip():
                            thought_parts.append(t_val.strip())
                    else:
                        txt_val = blk.get("text") or blk.get("content") or ""
                        if isinstance(txt_val, str) and txt_val:
                            text_parts.append(txt_val)
                elif isinstance(blk, str) and blk:
                    text_parts.append(blk)
            content = "".join(text_parts)
        elif isinstance(raw_content, str):
            content = raw_content
        else:
            content = str(raw_content) if raw_content is not None else ""

        # Extract reasoning content (DeepSeek R1 / o-series / Ollama Cloud thinking models)
        existing_thought = message.get("reasoning_content") or message.get("reasoning") or None
        if existing_thought:
            thought_parts.append(str(existing_thought).strip())
        if isinstance(content, str) and "<think>" in content:
            closed_matches = re.findall(r"<think>(.*?)</think>", content, flags=re.DOTALL)
            for match_text in closed_matches:
                if match_text.strip():
                    thought_parts.append(match_text.strip())
            content = re.sub(r"<think>.*?</think>", "", content, flags=re.DOTALL)
            if "<think>" in content:
                before, _, unclosed = content.partition("<think>")
                if unclosed.strip():
                    thought_parts.append(unclosed.strip())
                content = before
            content = content.strip()
        thought = "\n".join(p for p in thought_parts if p) or None

        tool_calls: List[ToolCall] = []
        raw_tool_calls = message.get("tool_calls") or []
        for tc in raw_tool_calls:
            fn = tc.get("function") or {}
            args = parse_tool_arguments(fn.get("arguments", "{}"))
            tool_calls.append(ToolCall(
                id=tc.get("id", f"call_{len(tool_calls)}"),
                name=fn.get("name", ""),
                arguments=args,
            ))

        usage = data.get("usage") or {}
        in_tok = usage.get("prompt_tokens", 0) or 0
        out_tok = usage.get("completion_tokens", 0) or 0

        # Cache metrics
        prompt_details = usage.get("prompt_tokens_details") or {}
        cached_tok = (
            prompt_details.get("cached_tokens", 0)
            or usage.get("prompt_cache_hit_tokens", 0)
            or 0
        )

        cost = 0.0
        if self.provider_name not in ("ollama", "ollama_cloud", "ollama-cloud", "local"):
            raw_reported_cost = usage.get("cost")
            used_reported = False
            if raw_reported_cost is not None:
                try:
                    c_val = float(raw_reported_cost)
                    if math.isfinite(c_val) and c_val >= 0.0:
                        cost = round(c_val, 6)
                        used_reported = True
                except (TypeError, ValueError):
                    pass
            if not used_reported:
                cost = calculate_cost_usd(model_id, in_tok, cached_tok, out_tok)

        return LLMResponse(
            content=content,
            thought=thought,
            tool_calls=tool_calls,
            input_tokens=in_tok,
            cached_tokens=cached_tok,
            output_tokens=out_tok,
            cost_usd=cost,
            finish_reason=choice.get("finish_reason"),
            raw_response=data,
        )


# ---------------------------------------------------------------------------
# Mock / Test Provider (Offline Deterministic Testing)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# OpenAI ChatGPT / Codex Subscription OAuth Adapter (Responses API SSE)
# ---------------------------------------------------------------------------

def _convert_tools_to_responses_api(tools: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Translate Chat Completions tool schemas to flat OpenAI Responses API tool schemas."""
    out: List[Dict[str, Any]] = []
    for tool in tools or []:
        if not isinstance(tool, dict):
            continue
        if tool.get("type") == "function" and isinstance(tool.get("function"), dict):
            fn = tool["function"]
            name = str(fn.get("name") or "").strip()
            if not name:
                continue
            out.append({
                "type": "function",
                "name": name,
                "description": str(fn.get("description") or ""),
                "parameters": fn.get("parameters") or {"type": "object", "properties": {}},
                "strict": False,
            })
        elif tool.get("name"):
            out.append({
                "type": "function",
                "name": str(tool["name"]).strip(),
                "description": str(tool.get("description") or ""),
                "parameters": tool.get("parameters") or {"type": "object", "properties": {}},
                "strict": False,
            })
    return out


def _convert_messages_to_responses_input(messages: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Convert Council internal messages into OpenAI Responses API `input` items."""
    items: List[Dict[str, Any]] = []
    seen_call_ids: set[str] = set()

    for msg in messages or []:
        role = str(msg.get("role") or "user").lower()
        content = msg.get("content")

        if role in ("system", "developer"):
            text = content if isinstance(content, str) else json.dumps(content or "")
            if text.strip():
                items.append({
                    "role": "developer",
                    "content": [{"type": "input_text", "text": text}],
                })
            continue

        if role == "tool":
            call_id = str(msg.get("tool_call_id") or msg.get("call_id") or "").strip()
            if not call_id:
                continue
            if call_id not in seen_call_ids:
                # Avoid Codex backend rejecting orphan function_call_output items
                items.append({
                    "role": "user",
                    "content": [{"type": "input_text", "text": f"[Tool Output ({call_id})]: {content if isinstance(content, str) else json.dumps(content)}"}],
                })
                continue
            out_str = content if isinstance(content, str) else json.dumps(content)
            items.append({
                "type": "function_call_output",
                "call_id": call_id,
                "output": out_str,
            })
            continue

        if role == "assistant":
            text_parts: List[str] = []
            if isinstance(content, str) and content:
                text_parts.append(content)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, str) and block:
                        text_parts.append(block)
                    elif isinstance(block, dict) and block.get("text"):
                        text_parts.append(str(block["text"]))
            joined = "\n".join(text_parts).strip()
            if joined:
                items.append({
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": joined}],
                })
            for tc in msg.get("tool_calls") or []:
                if not isinstance(tc, dict):
                    continue
                fn = tc.get("function") if isinstance(tc.get("function"), dict) else tc
                tc_name = str(fn.get("name") or "").strip()
                if not tc_name:
                    continue
                call_id = str(tc.get("id") or tc.get("call_id") or f"call_{len(seen_call_ids) + 1}").strip()
                raw_args = fn.get("arguments", "{}")
                args_str = raw_args if isinstance(raw_args, str) else json.dumps(raw_args)
                seen_call_ids.add(call_id)
                items.append({
                    "type": "function_call",
                    "call_id": call_id,
                    "name": tc_name,
                    "arguments": args_str,
                })
            continue

        # Default: user message (supports multimodal content blocks / vision data URLs)
        parts: List[Dict[str, Any]] = []
        if isinstance(content, str):
            parts.append({"type": "input_text", "text": content})
        elif isinstance(content, list):
            for block in content:
                if isinstance(block, str):
                    parts.append({"type": "input_text", "text": block})
                elif isinstance(block, dict):
                    btype = block.get("type", "")
                    if btype in ("text", "input_text"):
                        parts.append({"type": "input_text", "text": str(block.get("text") or "")})
                    elif btype in ("image_url", "input_image"):
                        img_val = block.get("image_url")
                        if isinstance(img_val, dict):
                            url = str(img_val.get("url") or "").strip()
                            detail = img_val.get("detail")
                        else:
                            url = str(img_val or "").strip()
                            detail = block.get("detail")
                        if url.startswith(("data:image/", "http://", "https://")):
                            img_item: Dict[str, Any] = {"type": "input_image", "image_url": url}
                            if detail in ("low", "high", "auto"):
                                img_item["detail"] = detail
                            parts.append(img_item)
        elif content is not None:
            parts.append({"type": "input_text", "text": str(content)})

        if parts:
            items.append({"role": "user", "content": parts})

    return items


def parse_codex_sse_lines(lines: List[str]) -> LLMResponse:
    """Parse OpenAI Codex Responses API SSE event stream lines into `LLMResponse`."""
    text_chunks: List[str] = []
    thought_chunks: List[str] = []
    done_text_parts: List[str] = []
    done_thought_parts: List[str] = []
    tool_calls: List[ToolCall] = []
    seen_tool_call_ids: set[str] = set()
    partial_fn_args: Dict[str, str] = {}
    partial_fn_meta: Dict[str, Tuple[str, str]] = {}

    input_tokens = 0
    cached_tokens = 0
    output_tokens = 0
    finish_reason: Optional[str] = None
    saw_terminal_event = False
    last_event_payload: Dict[str, Any] = {}
    current_event_name: str = ""

    def _handle_event(event_name: str, payload: Dict[str, Any]) -> None:
        nonlocal input_tokens, cached_tokens, output_tokens, finish_reason, saw_terminal_event, last_event_payload
        last_event_payload = payload
        etype = str(payload.get("type") or event_name or "").strip()

        if etype in ("error", "response.failed"):
            err_obj = payload.get("error")
            if isinstance(err_obj, dict):
                msg = err_obj.get("message") or json.dumps(err_obj)
            else:
                resp_err = (payload.get("response") or {}).get("error") if isinstance(payload.get("response"), dict) else None
                if isinstance(resp_err, dict):
                    msg = resp_err.get("message") or json.dumps(resp_err)
                else:
                    msg = str(err_obj or payload.get("message") or "Codex Responses stream error")
            raise RuntimeError(f"OpenAI Codex stream error: {msg}")

        if etype == "response.output_text.delta":
            delta = payload.get("delta")
            if isinstance(delta, str):
                text_chunks.append(delta)
            return

        if etype in ("response.reasoning_summary_text.delta", "response.reasoning_text.delta"):
            delta = payload.get("delta")
            if isinstance(delta, str):
                thought_chunks.append(delta)
            return

        if etype == "response.output_item.added":
            item = payload.get("item")
            if isinstance(item, dict) and item.get("type") == "function_call":
                item_id = str(item.get("id") or "")
                call_id = str(item.get("call_id") or item_id or f"call_{len(seen_tool_call_ids) + 1}")
                name = str(item.get("name") or "")
                if item_id:
                    partial_fn_meta[item_id] = (call_id, name)
            return

        if etype == "response.function_call_arguments.delta":
            item_id = str(payload.get("item_id") or payload.get("call_id") or "")
            delta = payload.get("delta")
            if item_id and isinstance(delta, str):
                partial_fn_args[item_id] = partial_fn_args.get(item_id, "") + delta
            return

        if etype == "response.output_item.done":
            item = payload.get("item")
            if not isinstance(item, dict):
                return
            itype = item.get("type")
            if itype == "function_call":
                item_id = str(item.get("id") or "")
                call_id = str(item.get("call_id") or item_id or f"call_{len(tool_calls) + 1}")
                name = str(item.get("name") or "").strip()
                raw_args = item.get("arguments")
                if raw_args is None or raw_args == "":
                    raw_args = partial_fn_args.get(item_id, "{}")
                if name and call_id not in seen_tool_call_ids:
                    seen_tool_call_ids.add(call_id)
                    tool_calls.append(ToolCall(
                        id=call_id,
                        name=name,
                        arguments=parse_tool_arguments(raw_args),
                    ))
            elif itype == "message":
                for c in item.get("content") or []:
                    if isinstance(c, dict) and c.get("type") in ("output_text", "text") and c.get("text"):
                        done_text_parts.append(str(c["text"]))
            elif itype == "reasoning":
                for s in item.get("summary") or []:
                    if isinstance(s, dict) and s.get("text"):
                        done_thought_parts.append(str(s["text"]))
            return

        if etype in ("response.completed", "response.done"):
            saw_terminal_event = True
            resp_obj = payload.get("response") if isinstance(payload.get("response"), dict) else payload
            usage = resp_obj.get("usage") if isinstance(resp_obj.get("usage"), dict) else {}
            if usage:
                input_tokens = int(usage.get("input_tokens") or 0)
                output_tokens = int(usage.get("output_tokens") or 0)
                in_details = usage.get("input_tokens_details") if isinstance(usage.get("input_tokens_details"), dict) else {}
                cached_tokens = int(in_details.get("cached_tokens") or usage.get("cached_tokens") or 0)

            # Fallback extraction if no output_item.done events were seen
            for item in resp_obj.get("output") or []:
                if not isinstance(item, dict):
                    continue
                if item.get("type") == "function_call":
                    call_id = str(item.get("call_id") or item.get("id") or f"call_{len(tool_calls) + 1}")
                    name = str(item.get("name") or "").strip()
                    if name and call_id not in seen_tool_call_ids:
                        seen_tool_call_ids.add(call_id)
                        tool_calls.append(ToolCall(
                            id=call_id,
                            name=name,
                            arguments=parse_tool_arguments(item.get("arguments", "{}")),
                        ))
                elif item.get("type") == "message" and not text_chunks and not done_text_parts:
                    for c in item.get("content") or []:
                        if isinstance(c, dict) and c.get("type") in ("output_text", "text") and c.get("text"):
                            done_text_parts.append(str(c["text"]))
                elif item.get("type") == "reasoning" and not thought_chunks and not done_thought_parts:
                    for s in item.get("summary") or []:
                        if isinstance(s, dict) and s.get("text"):
                            done_thought_parts.append(str(s["text"]))

            status = str(resp_obj.get("status") or "").lower()
            if status in ("failed", "cancelled"):
                err_obj = resp_obj.get("error")
                msg = err_obj.get("message") if isinstance(err_obj, dict) else (err_obj or f"status={status}")
                raise RuntimeError(f"OpenAI Codex stream error: {msg}")
            if status == "incomplete":
                finish_reason = "length"
            elif status == "completed":
                finish_reason = "tool_calls" if tool_calls else "stop"

    total_sse_bytes = 0
    for line_idx, raw_line in enumerate(lines, start=1):
        total_sse_bytes += len(raw_line.encode("utf-8", errors="replace")) + 1
        if line_idx > _CODEX_SSE_MAX_LINES or total_sse_bytes > _CODEX_SSE_MAX_BYTES:
            raise RuntimeError(
                f"OpenAI Codex SSE stream exceeded safety limit ({line_idx} lines, {total_sse_bytes} bytes)."
            )
        line = raw_line.strip()
        if not line:
            current_event_name = ""
            continue
        if line.startswith("event:"):
            current_event_name = line[6:].strip()
            continue
        if line.startswith("data:"):
            data_str = line[5:].strip()
            if not data_str or data_str == "[DONE]":
                continue
            try:
                parsed = json.loads(data_str)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                _handle_event(current_event_name, parsed)

    if not saw_terminal_event:
        raise RuntimeError(
            "OpenAI Codex SSE stream truncated before receiving response.completed/failed/error."
        )

    # Flush any partial streamed function calls that lacked an output_item.done event
    for item_id, (call_id, name) in partial_fn_meta.items():
        if name and call_id not in seen_tool_call_ids:
            seen_tool_call_ids.add(call_id)
            tool_calls.append(ToolCall(
                id=call_id,
                name=name,
                arguments=parse_tool_arguments(partial_fn_args.get(item_id, "{}")),
            ))

    content = "".join(text_chunks) if text_chunks else "\n".join(done_text_parts)
    thought_text = "".join(thought_chunks) if thought_chunks else "\n".join(done_thought_parts)
    if finish_reason is None:
        finish_reason = "tool_calls" if tool_calls else "stop"

    return LLMResponse(
        content=content,
        thought=thought_text.strip() or None,
        tool_calls=tool_calls,
        input_tokens=input_tokens,
        cached_tokens=cached_tokens,
        output_tokens=output_tokens,
        cost_usd=0.0,  # Covered by ChatGPT subscription OAuth
        finish_reason=finish_reason,
        raw_response=last_event_payload,
    )


class OpenAICodexOAuthAdapter(ProviderAdapter):
    """Adapter for OpenAI ChatGPT Subscription OAuth via the Codex Responses SSE backend."""

    def __init__(
        self,
        oauth_manager: Optional[Any] = None,
        client: Optional[httpx.AsyncClient] = None,
        endpoint_url: Optional[str] = None,
    ):
        from orchestrator.openai_oauth import CODEX_RESPONSES_URL, get_openai_oauth_manager
        self._oauth = oauth_manager or get_openai_oauth_manager()
        self._client = client
        self._endpoint_url = endpoint_url or CODEX_RESPONSES_URL

    @staticmethod
    def _resolve_reasoning_effort(config: Dict[str, Any]) -> Optional[str]:
        level = _resolve_effective_thinking_level(config)
        if level in ("off", "auto"):
            return None
        if level in ("low", "medium", "high", "xhigh"):
            return level
        return "medium"

    async def generate(
        self,
        model_id: str,
        system_prompt: str,
        messages: List[Dict[str, Any]],
        tools: List[Dict[str, Any]],
        config: Dict[str, Any],
    ) -> LLMResponse:
        from orchestrator.openai_oauth import CODEX_ORIGINATOR

        cfg = dict(config or {})
        payload: Dict[str, Any] = {
            "model": model_id,
            "instructions": (system_prompt or "You are a helpful AI council member.").strip() or "You are a helpful AI council member.",
            "input": _convert_messages_to_responses_input(messages),
            "store": False,
            "stream": True,
            "parallel_tool_calls": True,
        }
        converted_tools = _convert_tools_to_responses_api(tools)
        if converted_tools:
            payload["tools"] = converted_tools
            payload["tool_choice"] = "auto"

        effort = self._resolve_reasoning_effort(cfg)
        if effort:
            payload["reasoning"] = {"effort": effort, "summary": "auto"}

        http_client = self._client or get_shared_async_client()
        refreshed_after_401 = False
        active_effort = effort

        async def _send_once() -> LLMResponse:
            nonlocal refreshed_after_401, active_effort
            access_token, account_id = await self._oauth.get_valid_access_token(
                force_refresh=refreshed_after_401,
                client=http_client,
            )
            headers = {
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json",
                "Accept": "text/event-stream",
                "originator": CODEX_ORIGINATOR,
                "OpenAI-Beta": "responses=experimental",
            }
            if account_id:
                headers["ChatGPT-Account-ID"] = account_id

            while True:
                if active_effort:
                    payload["reasoning"] = {"effort": active_effort, "summary": "auto"}
                else:
                    payload.pop("reasoning", None)

                async with http_client.stream(
                    "POST",
                    self._endpoint_url,
                    json=payload,
                    headers=headers,
                    timeout=httpx.Timeout(180.0, connect=15.0),
                ) as resp:
                    if resp.status_code == 401 and not refreshed_after_401:
                        await resp.aread()
                        refreshed_after_401 = True
                        logger.info("OpenAI Codex OAuth returned 401; forcing token refresh and retrying once.")
                        access_token, account_id = await self._oauth.get_valid_access_token(
                            force_refresh=True,
                            client=http_client,
                        )
                        headers["Authorization"] = f"Bearer {access_token}"
                        if account_id:
                            headers["ChatGPT-Account-ID"] = account_id
                        continue

                    if resp.status_code == 400 and active_effort:
                        err_bytes = await resp.aread()
                        err_text = err_bytes.decode("utf-8", errors="replace").lower()
                        if "reasoning" in err_text or "effort" in err_text or "unsupported" in err_text:
                            if active_effort == "xhigh":
                                logger.info("Codex model %s rejected xhigh reasoning; downgrading to high.", model_id)
                                active_effort = "high"
                                continue
                            logger.info("Codex model %s rejected reasoning=%s; retrying without reasoning.", model_id, active_effort)
                            active_effort = None
                            continue
                        resp.raise_for_status()

                    if resp.status_code >= 400:
                        await resp.aread()
                        resp.raise_for_status()

                    content_type = (resp.headers.get("content-type") or "").lower()
                    if "text/event-stream" not in content_type:
                        body_chunks: List[bytes] = []
                        body_bytes = 0
                        async for chunk in resp.aiter_bytes():
                            body_bytes += len(chunk)
                            if body_bytes > _CODEX_SSE_MAX_BYTES:
                                raise RuntimeError(
                                    f"OpenAI Codex response exceeded safety limit ({body_bytes} bytes)."
                                )
                            body_chunks.append(chunk)
                        body_text = b"".join(body_chunks).decode("utf-8", errors="replace")
                        if "data:" in body_text:
                            return parse_codex_sse_lines(body_text.splitlines())
                        data = json.loads(body_text)
                        return parse_codex_sse_lines([f"data: {json.dumps({'type': 'response.completed', 'response': data})}"])

                    sse_lines: List[str] = []
                    sse_bytes = 0
                    async for line in resp.aiter_lines():
                        sse_bytes += len(line.encode("utf-8", errors="replace")) + 1
                        if len(sse_lines) >= _CODEX_SSE_MAX_LINES or sse_bytes > _CODEX_SSE_MAX_BYTES:
                            raise RuntimeError(
                                f"OpenAI Codex SSE stream exceeded safety limit "
                                f"({len(sse_lines)} lines, {sse_bytes} bytes)."
                            )
                        sse_lines.append(line)
                    return parse_codex_sse_lines(sse_lines)

        return await call_with_retry(_send_once)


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
            res = self.response_hook(model_id, system_prompt, messages, tools, config)
            if inspect.isawaitable(res):
                return await res
            return res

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
                # Check Retry-After header (clamped to [0.0, 60.0]s)
                retry_after_hdr = e.response.headers.get("retry-after")
                if retry_after_hdr:
                    try:
                        raw_ra = float(retry_after_hdr)
                        if math.isfinite(raw_ra):
                            clamped_ra = max(0.0, min(60.0, raw_ra))
                            sleep_time = min(60.0, clamped_ra + random.uniform(0.1, jitter))
                        else:
                            sleep_time = min(max_delay, base_delay * (2 ** attempt)) + random.uniform(0, jitter)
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
    allowed_image_root: Optional[Union[str, Path]] = None,
) -> ProviderAdapter:
    """Instantiate and return the appropriate provider adapter."""
    p = provider_name.lower()

    if p == "anthropic":
        return AnthropicAdapter(
            api_key=api_key,
            client=client,
            allowed_image_root=allowed_image_root,
        )

    elif p in ("openai_oauth", "openai-oauth", "chatgpt_oauth", "chatgpt-oauth", "chatgpt", "codex_oauth", "codex"):
        return OpenAICodexOAuthAdapter(client=client)

    elif p == "openai":
        return OpenAICompatibleAdapter(
            base_url="https://api.openai.com/v1",
            api_key=api_key or os.environ.get("OPENAI_API_KEY"),
            client=client,
            provider_name="openai",
            allowed_image_root=allowed_image_root,
        )

    elif p == "deepseek":
        return OpenAICompatibleAdapter(
            base_url="https://api.deepseek.com",
            api_key=api_key or os.environ.get("DEEPSEEK_API_KEY"),
            client=client,
            provider_name="deepseek",
            allowed_image_root=allowed_image_root,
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
            allowed_image_root=allowed_image_root,
        )

    elif p == "gemini":
        # Google Generative Language OpenAI compatibility endpoint
        gemini_key = api_key or os.environ.get("GEMINI_API_KEY", "")
        return OpenAICompatibleAdapter(
            base_url="https://generativelanguage.googleapis.com/v1beta/openai",
            api_key=gemini_key,
            client=client,
            provider_name="gemini",
            allowed_image_root=allowed_image_root,
        )

    elif p in ("ollama", "ollama_cloud", "ollama-cloud", "local"):
        ollama_keys = get_ollama_api_keys(api_key)
        base_url = get_ollama_base_url(p, has_keys=bool(ollama_keys))
        primary_key = ollama_keys[0] if ollama_keys else "ollama"
        return OpenAICompatibleAdapter(
            base_url=base_url,
            api_key=primary_key,
            api_keys=ollama_keys or ["ollama"],
            client=client,
            provider_name="ollama" if p != "local" else "local",
            allowed_image_root=allowed_image_root,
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
            allowed_image_root=allowed_image_root,
        )
