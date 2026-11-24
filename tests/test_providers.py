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
