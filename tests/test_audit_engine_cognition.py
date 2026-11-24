"""Audit verification tests for Core Engine, Cognition & Routing track."""

import asyncio
from pathlib import Path
import pytest

from orchestrator.context_builder import ContextBuilder, Event, SeatInfo, DISTILLATION_PROMPT_TEMPLATE
from orchestrator.engine import CouncilEngine
from orchestrator.providers import (
    AnthropicAdapter,
    LLMResponse,
    OpenAICompatibleAdapter,
    calculate_cost_usd,
    encode_image_file_to_base64,
)
from orchestrator.storage import SeatRecord, Storage
from orchestrator.tools import dispatch_tool
from orchestrator.watchdog import Watchdog


def test_pricing_table_prefix_order():
    """Verify that gpt-4o-mini matches its own rates and is not misidentified as gpt-4o."""
    cost_mini = calculate_cost_usd("gpt-4o-mini", input_tokens=1_000_000, cached_tokens=0, output_tokens=1_000_000)
    # Expected: 0.15 + 0.60 = 0.75
    assert abs(cost_mini - 0.75) < 1e-4

    cost_standard = calculate_cost_usd("gpt-4o", input_tokens=1_000_000, cached_tokens=0, output_tokens=1_000_000)
    # Expected: 2.50 + 10.00 = 12.50
    assert abs(cost_standard - 12.50) < 1e-4


def test_write_file_occ_deleted_file(tmp_path: Path):
    """Verify that write_file with non-empty base_sha256 on a missing file returns CONFLICT."""
    shared = tmp_path / "shared"
    shared.mkdir(parents=True)

    # Calling write_file with expected base_sha256 for a file that does not exist
    res = dispatch_tool(
        tmp_path,
        "seat_1",
        "write_file",
        {
            "scope": "shared",
            "path": "non_existent.txt",
            "content": "new text",
            "base_sha256": "some_expected_hash",
        },
    )
    assert res["status"] == "error"
    assert res["code"] == "CONFLICT"


def test_context_builder_signals_and_system_note(tmp_path: Path):
    """Verify formatting of SIGNAL_COORDINATOR, COORDINATOR_PETITION, HANDOFF, and SYSTEM_NOTE."""
    cb = ContextBuilder(workspace_dir=tmp_path)
    s1 = SeatInfo(id="seat_1", display_name="Architect", provider="mock", model_id="m1", role_brief="Architect")

    events = [
        Event(seq_id=1, session_id="s1", wave_id=1, seat_id="seat_1", event_type="SIGNAL_COORDINATOR", visibility="PUBLIC", payload={"signal_type": "OBJECTIVE_COMPLETE", "summary": "Finished project", "artifact_paths": ["/workspace/shared/main.py"]}),
        Event(seq_id=2, session_id="s1", wave_id=1, seat_id="seat_1", event_type="COORDINATOR_PETITION", visibility="PUBLIC", payload={"summary": "Need help with API key"}),
        Event(seq_id=3, session_id="s1", wave_id=1, seat_id=None, event_type="HANDOFF", visibility="PUBLIC", payload={"status": "COMPLETED", "summary": "Handoff to user"}),
        Event(seq_id=4, session_id="s1", wave_id=1, seat_id=None, event_type="SYSTEM_NOTE", visibility="PUBLIC", payload={"message": "System room note with message key"}),
    ]

    pkg = cb.build_prompt_package(s1, [s1], "Objective", events, wave_id=1)
    history = pkg["messages"][0]["content"]

    assert "Signal Coordinator (OBJECTIVE_COMPLETE)" in history
    assert "Finished project" in history
    assert "/workspace/shared/main.py" in history
    assert "Coordinator Petition" in history
    assert "Need help with API key" in history
    assert "Council Handoff (COMPLETED)" in history
    assert "System room note with message key" in history


def test_context_builder_ceiling_directive(tmp_path: Path):
    """Verify that when 75% ceiling is reached, distillation directive is injected."""
    cb = ContextBuilder(workspace_dir=tmp_path, max_context_tokens=100)
    s1 = SeatInfo(id="seat_1", display_name="Architect", provider="mock", model_id="m1", role_brief="Architect")

    pkg = cb.build_prompt_package(s1, [s1], "Objective", [], wave_id=1)
    tail = pkg["messages"][-1]["content"]

    assert pkg["needs_distillation"] is True
    assert "[CONTEXT CEILING (75%) REACHED — DISTILLATION DIRECTIVE]" in tail
    assert "<memory_checkpoint>" in tail


@pytest.mark.anyio
async def test_engine_memory_checkpoint_persistence(tmp_path: Path):
    """Verify that <memory_checkpoint>...</memory_checkpoint> in response is persisted to storage."""
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_distill", "Distill Test", "Objective")
    storage.upsert_seat(SeatRecord("s1", "sess_distill", "Seat1", "mock", "m1", "Role"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage)

    # Mock provider returning a memory checkpoint in thought
    mock_resp = LLMResponse(
        content="I have reached context ceiling.",
        thought="<memory_checkpoint>Bedrock hypothesis: algorithm converges in O(n log n).</memory_checkpoint>",
        tool_calls=[],
    )

    # Custom provider hook
    engine.providers = {"mock": type("Mock", (), {"generate": lambda *args, **kwargs: mock_resp})()}

    # Directly execute turn using hook
    from unittest.mock import AsyncMock, patch
    with patch("orchestrator.engine.get_provider_adapter") as mock_get_adapter:
        mock_adapter = AsyncMock()
        mock_adapter.generate.return_value = mock_resp
        mock_get_adapter.return_value = mock_adapter

        await engine.start_session("sess_distill")
        await asyncio.sleep(0.3)

    # Verify storage has persisted checkpoint
    seat = storage.get_seat("s1", "sess_distill")
    assert seat.memory_checkpoint_text is not None
    assert "Bedrock hypothesis: algorithm converges in O(n log n)" in seat.memory_checkpoint_text


@pytest.mark.anyio
async def test_watchdog_terminal_status_protection(tmp_path: Path):
    """Verify watchdog does not touch AWAITING_REVIEW or TERMINATED sessions."""
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_awaiting", "Awaiting Review Test", "Objective")
    storage.upsert_seat(SeatRecord("s1", "sess_awaiting", "Seat1", "mock", "m1", "Role"))
    storage.record_cost("sess_awaiting", "s1", cost_usd=100.0)  # Exceeds budget
    storage.update_session_status("AWAITING_REVIEW", "sess_awaiting")

    watchdog = Watchdog()
    status = await watchdog.evaluate("sess_awaiting", storage)

    # Session status must remain AWAITING_REVIEW, not overwritten to BUDGET_PAUSED
    sess = storage.get_session("sess_awaiting")
    assert sess.status == "AWAITING_REVIEW"
