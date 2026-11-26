"""Unit tests for multi-provider async adapters and cost accounting (orchestrator/providers.py)."""

import pytest

from orchestrator.providers import (
    LLMResponse,
    ToolCall,
    calculate_cost_usd,
    get_provider_adapter,
)


def test_cost_calculation():
    # Claude 3.7 Sonnet: 3.00 in, 0.30 cache, 15.00 out
    cost_sonnet = calculate_cost_usd(
        model_id="claude-3-7-sonnet",
        input_tokens=10_000,
        cached_tokens=8_000,
        output_tokens=1_000,
    )
    # (2,000 * 3.00 + 8,000 * 0.30 + 1,000 * 15.00) / 1,000,000 = (6,000 + 2,400 + 15,000) / 1,000,000 = 0.0234
    assert abs(cost_sonnet - 0.0234) < 1e-5

    # DeepSeek R1: 0.55 in, 0.14 cache, 2.19 out
    cost_r1 = calculate_cost_usd(
        model_id="deepseek-r1",
        input_tokens=10_000,
        cached_tokens=5_000,
        output_tokens=2_000,
    )
    # (5,000 * 0.55 + 5,000 * 0.14 + 2,000 * 2.19) / 1,000,000 = (2,750 + 700 + 4,380) / 1,000,000 = 0.00783
    assert abs(cost_r1 - 0.00783) < 1e-5


@pytest.mark.anyio
async def test_mock_adapter():
    adapter = get_provider_adapter("mock")
    resp = await adapter.generate(
        model_id="mock",
        system_prompt="Physics",
        messages=[{"role": "user", "content": "Hello"}],
        tools=[],
        config={},
    )

    assert isinstance(resp, LLMResponse)
    assert resp.content != ""
    assert resp.thought is not None
    assert len(resp.tool_calls) > 0
    assert resp.cost_usd > 0.0


def test_provider_factory():
    anthropic = get_provider_adapter("anthropic", api_key="sk-ant-test")
    assert anthropic.__class__.__name__ == "AnthropicAdapter"

    openai = get_provider_adapter("openai", api_key="sk-test")
    assert openai.__class__.__name__ == "OpenAICompatibleAdapter"

    deepseek = get_provider_adapter("deepseek", api_key="sk-ds-test")
    assert deepseek.__class__.__name__ == "OpenAICompatibleAdapter"

    ollama = get_provider_adapter("ollama")
    assert ollama.__class__.__name__ == "OpenAICompatibleAdapter"


@pytest.mark.anyio
async def test_ollama_cloud_keys_rotation_failover_and_reasoning(monkeypatch, tmp_path):
    """Verify OLLAMA_API_KEYS parsing, Ollama Cloud base URL, round-robin failover, and reasoning field."""
    import httpx
    from orchestrator.providers import (
        get_ollama_api_keys,
        get_ollama_base_url,
        load_env_file,
    )

    env_file = tmp_path / ".env"
    env_file.write_text("OLLAMA_API_KEYS=key_one, key_two\nOLLAMA_BASE_URL=https://ollama.com/api\n")
    monkeypatch.delenv("OLLAMA_API_KEYS", raising=False)
    monkeypatch.delenv("OLLAMA_API_KEY", raising=False)
    monkeypatch.delenv("OLLAMA_BASE_URL", raising=False)

    assert load_env_file(env_file, override=True) is True
    keys = get_ollama_api_keys()
    assert keys == ["key_one", "key_two"]
    assert get_ollama_base_url("ollama") == "https://ollama.com/v1"
    assert get_ollama_base_url("local") == "http://localhost:11434/v1"

    seen_auths = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_auths.append(request.headers.get("authorization"))
        # First key hits 429, second succeeds with Ollama Cloud 'reasoning' field
        if len(seen_auths) == 1:
            return httpx.Response(429, json={"error": "rate_limited"}, request=request)
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "role": "assistant",
                            "content": "Ollama Cloud verified.",
                            "reasoning": "Chain-of-thought from Ollama Cloud.",
                        }
                    }
                ],
                "usage": {"prompt_tokens": 120, "completion_tokens": 30},
            },
            request=request,
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as mock_client:
        adapter = get_provider_adapter("ollama", client=mock_client)
        assert adapter.base_url == "https://ollama.com/v1"
        resp = await adapter.generate(
            model_id="glm-5.3",
            system_prompt="System",
            messages=[{"role": "user", "content": "Ping"}],
            tools=[],
            config={},
        )

    assert len(seen_auths) == 2
    assert seen_auths[0] != seen_auths[1]
    assert set(seen_auths) == {"Bearer key_one", "Bearer key_two"}
    assert resp.content == "Ollama Cloud verified."
    assert resp.thought == "Chain-of-thought from Ollama Cloud."
    assert resp.input_tokens == 120
    assert resp.output_tokens == 30
    assert resp.cost_usd == 0.0
