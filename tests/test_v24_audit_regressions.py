"""Regression tests for Sovereign Council v2.4 P0/P1 audit fixes (#154, #155, #156)."""

from __future__ import annotations

import base64
import json
import math
import time
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest

from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger
from orchestrator.ipc_broker import _validate_preview_command_tokens
from orchestrator.manager import CouncilManager
from orchestrator.openai_oauth import OpenAIOAuthManager, PendingOAuthLogin
from orchestrator.providers import (
    AnthropicAdapter,
    OpenAICodexOAuthAdapter,
    OpenAICompatibleAdapter,
    _get_model_max_output_tokens,
    _resolve_effective_thinking_level,
    encode_image_file_to_base64,
)
from orchestrator.sandbox import SandboxRunner
from orchestrator.storage import SeatRecord, Storage


# Tiny valid 1x1 PNG bytes
_PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


def _mock_seats() -> List[Dict[str, Any]]:
    return [
        {
            "id": "seat_a",
            "display_name": "Architect",
            "provider": "mock",
            "model_id": "mock-v1",
            "role_brief": "Design clean systems.",
        },
        {
            "id": "seat_b",
            "display_name": "Auditor",
            "provider": "mock",
            "model_id": "mock-v1",
            "role_brief": "Audit invariants.",
        },
    ]


# ---------------------------------------------------------------------------
# #154 P0 #1 — Watchdog BUDGET_PAUSED never overwritten by QUIET_PARKED
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_watchdog_budget_paused_not_overwritten_by_quiet_parked(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session(
        "sess_bp",
        "Budget+Quiet",
        "Verify hard budget stop wins",
        budget_limit_usd=1.0,
        status="RUNNING",
        lifecycle_mode="mission",
    )
    storage.upsert_seat(SeatRecord("seat_a", "sess_bp", "A", "mock", "m1", "Role", state="PARKED"))
    storage.upsert_seat(SeatRecord("seat_b", "sess_bp", "B", "mock", "m1", "Role", state="PARKED"))
    storage.record_cost("sess_bp", "seat_a", cost_usd=1.25)
    # Restore RUNNING to simulate the same-eval race where status_str is RUNNING
    # while both budget_exceeded and quiet_room evaluate True simultaneously.
    storage.update_session("sess_bp", status="RUNNING")

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage)
    status = await engine.watchdog.evaluate("sess_bp", storage, pending_waves=0)

    assert status.is_budget_exceeded is True
    assert status.is_quiet_room is True
    assert status.action_taken == "BUDGET_PAUSED"
    assert storage.get_session("sess_bp").status == "BUDGET_PAUSED"


# ---------------------------------------------------------------------------
# #154 P0 #2 — Unpark reset on send_user_dm & broadcast_observer_post
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_unpark_quiet_session_resets_cycle_window(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session(
        "sess_unpark",
        "Continuous Unpark",
        "Verify cycle reset on wake",
        budget_limit_usd=50.0,
        status="QUIET_PARKED",
        lifecycle_mode="continuous",
        max_waves_per_cycle=5,
        cycle_budget_usd=10.0,
        cycle_start_wave=0,
        cycle_start_cost_usd=0.0,
    )
    storage.upsert_seat(SeatRecord("seat_a", "sess_unpark", "A", "mock", "m1", "Role", state="PARKED"))
    storage.upsert_seat(SeatRecord("seat_b", "sess_unpark", "B", "mock", "m1", "Role", state="PARKED"))
    storage.log_event("sess_unpark", wave_id=4, seat_id="seat_a", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "w4"})
    storage.record_cost("sess_unpark", "seat_a", cost_usd=1.25)

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage, debounce_ms=5000.0)
    engine._current_wave_ids["sess_unpark"] = 4

    # 1. Wake via send_user_dm
    await engine.send_user_dm("sess_unpark", "seat_a", "Resume cycle")
    sess_dm = storage.get_session("sess_unpark")
    assert sess_dm.status == "RUNNING"
    assert sess_dm.cycle_start_wave == 4
    assert sess_dm.cycle_start_cost_usd == pytest.approx(1.25)

    # 2. Re-park, advance wave + cost, wake via broadcast_observer_post
    storage.update_session(session_id="sess_unpark", status="QUIET_PARKED")
    storage.log_event("sess_unpark", wave_id=7, seat_id="seat_b", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "w7"})
    storage.record_cost("sess_unpark", "seat_b", cost_usd=0.75)
    engine._current_wave_ids["sess_unpark"] = 7

    await engine.broadcast_observer_post("sess_unpark", "New task @seat_b", mentions=["@seat_b"])
    sess_obs = storage.get_session("sess_unpark")
    assert sess_obs.status == "RUNNING"
    assert sess_obs.cycle_start_wave == 7
    assert sess_obs.cycle_start_cost_usd == pytest.approx(2.0)

    # Clean up debounce timer tasks
    for t in list(engine._coalesce_timer_tasks.values()):
        t.cancel()


# ---------------------------------------------------------------------------
# #154 P1 #4 / #5 — Prose self-mention & Observer unknown seat routing
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_routing_prose_self_mention_and_observer_unknown_seat(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_rt", "Routing", "Test routing", status="RUNNING", lifecycle_mode="mission")
    storage.upsert_seat(SeatRecord("seat_a", "sess_rt", "Alpha", "mock", "m1", "Role"))
    storage.upsert_seat(SeatRecord("seat_b", "sess_rt", "Beta", "mock", "m1", "Role"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage, debounce_ms=5000.0)
    seat_infos = [engine._to_seat_info(s) for s in storage.list_seats("sess_rt")]

    # P1 #4: prose self-mention with empty mentions=[] must wake []
    routing = engine._resolve_post_routing(
        session_id="sess_rt",
        sender_id="seat_a",
        msg="Self note to @seat_a only.",
        raw_mentions=[],
        seat_infos=seat_infos,
    )
    assert routing["wake_targets"] == []
    assert routing["invalid_recipient"] is False

    # P1 #5: unknown seat mention must NOT queue a phantom seat
    await engine.broadcast_observer_post("sess_rt", "Hey @ghost_typo", mentions=["@ghost_typo"])
    queued = engine._coalesce_queues.get("sess_rt", set())
    assert "ghost_typo" not in queued
    assert queued == set()

    obs_events = [e for e in storage.get_events("sess_rt") if e.event_type == "OBSERVER_POST"]
    assert obs_events[-1].payload.get("ignored_unknown_mentions") == ["ghost_typo"]

    # Mixed valid + unknown mentions wakes only the valid seat
    await engine.broadcast_observer_post("sess_rt", "Ping", mentions=["@seat_a", "@ghost_typo"])
    assert engine._coalesce_queues.get("sess_rt", set()) == {"seat_a"}

    for t in list(engine._coalesce_timer_tasks.values()):
        t.cancel()


# ---------------------------------------------------------------------------
# #154 P1 #7 — GitLedger invalid ref + >20 colliding tags on same HEAD
# ---------------------------------------------------------------------------

def test_git_ledger_create_milestone_tag_invalid_ref_and_collisions(tmp_path: Path):
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir(parents=True)
    ledger = GitLedger(shared_dir)
    ledger.auto_init()
    (shared_dir / "file.txt").write_text("v1\n", encoding="utf-8")
    ledger.auto_commit(seat_id="seat_a", message="init")

    created: List[str] = []
    for i in range(25):
        res = ledger.create_milestone_tag(
            label="bad..ref name:^~*?",
            seat_id="seat_a",
            wave_id=i,
            message=f"milestone {i}",
        )
        assert res is not None
        tag = res["tag"]
        assert tag.startswith("milestone/")
        created.append(tag)

    assert len(set(created)) == 25


# ---------------------------------------------------------------------------
# #155 P1 #2 / #3 / #7 — Storage validation, clear_cycle_caps & fork clamping
# ---------------------------------------------------------------------------

def test_storage_lifecycle_validation_clear_cycle_caps_and_fork_clamping(tmp_path: Path):
    ws_root = tmp_path / "workspaces"
    src_dir = ws_root / "src_sess"
    src_dir.mkdir(parents=True)
    (src_dir / "shared").mkdir()
    (src_dir / "private" / "seat_a").mkdir(parents=True)

    storage = Storage(src_dir / "council.db", session_id="src_sess")
    storage.create_session(
        id="src_sess",
        title="Source",
        objective="Obj",
        status="RUNNING",
        lifecycle_mode="bounded",
        max_waves=6,
        cycle_budget_usd=4.0,
        cycle_start_wave=0,
        cycle_start_cost_usd=0.0,
    )

    # P1 #7: empty / whitespace lifecycle_mode raises ValueError
    with pytest.raises(ValueError):
        storage.update_session(session_id="src_sess", lifecycle_mode="")
    with pytest.raises(ValueError):
        storage.update_session(session_id="src_sess", lifecycle_mode="   ")

    # P1 #3: clear_cycle_caps=True + new cap clears others and preserves new cap
    updated = storage.update_session(
        session_id="src_sess",
        lifecycle_mode="continuous",
        clear_cycle_caps=True,
        max_waves_per_cycle=10,
    )
    assert updated is not None
    assert updated.max_waves is None
    assert updated.cycle_budget_usd is None
    assert updated.max_waves_per_cycle == 10

    # P1 #2: fork_session nulls future memory_checkpoint_text and clamps cycle offsets
    ev1 = storage.log_event("src_sess", wave_id=1, seat_id="seat_a", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "w1"}, cost_usd=0.50)
    ev2 = storage.log_event("src_sess", wave_id=5, seat_id="seat_a", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "w5"}, cost_usd=2.00)
    storage.upsert_seat(
        SeatRecord(
            id="seat_a",
            session_id="src_sess",
            display_name="A",
            provider="mock",
            model_id="m1",
            role_brief="Role",
            last_seen_seq_id=ev2.seq_id,
            context_checkpoint_seq_id=ev2.seq_id,
            memory_checkpoint_text="FUTURE SECRET AFTER FORK",
            total_cost_usd=2.50,
        )
    )
    storage.update_session(
        session_id="src_sess",
        cycle_start_wave=5,
        cycle_start_cost_usd=2.50,
    )

    # Direct traversal rejected inside Storage.fork_session
    with pytest.raises(ValueError):
        storage.fork_session("src_sess", target_seq_id=ev1.seq_id, new_session_id="../escape", base_workspace_dir=ws_root)

    forked_sid = storage.fork_session(
        "src_sess",
        target_seq_id=ev1.seq_id,
        new_session_id="fork_ok",
        base_workspace_dir=ws_root,
    )
    assert forked_sid == "fork_ok"

    fork_storage = Storage(ws_root / "fork_ok" / "council.db", session_id="fork_ok")
    fork_sess = fork_storage.get_session("fork_ok")
    assert fork_sess.cycle_start_wave == 1
    assert fork_sess.cycle_start_cost_usd == pytest.approx(0.50)

    fork_seat = fork_storage.list_seats("fork_ok")[0]
    assert fork_seat.context_checkpoint_seq_id == 0
    assert fork_seat.memory_checkpoint_text is None


# ---------------------------------------------------------------------------
# #155 P1 #5 / #6 — Manager reopen, update_budget & terminal handoff guard
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_manager_budget_reopen_and_terminal_handoff_guard(tmp_path: Path):
    ws_dir = tmp_path / "workspaces"
    ws_dir.mkdir(parents=True)
    mgr = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_dir)
    rt = await mgr.create_council(
        lifecycle_mode="mission",
        name="Budget Test",
        objective="Check budget and handoff guards",
        budget_usd=1.0,
        seats=_mock_seats(),
        session_id="mgr_reg",
        start_immediately=False,
    )
    try:
        # Reject negative, NaN, inf
        for bad in (-1.0, float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValueError):
                await mgr.control_council("mgr_reg", "update_budget", bad)

        # Spend past $1.00 and mark BUDGET_PAUSED
        await rt.storage.record_cost("mgr_reg", "seat_a", cost_usd=1.50)
        await rt.storage.update_session(session_id="mgr_reg", status="BUDGET_PAUSED")
        rt.metadata["status"] = "BUDGET_PAUSED"

        # Setting budget_limit_usd=0.0 (unlimited) resumes BUDGET_PAUSED -> RUNNING
        res = await mgr.control_council("mgr_reg", "update_budget", 0.0)
        assert res["budget_limit_usd"] == 0.0
        assert (await rt.storage.get_session("mgr_reg")).budget_limit_usd == 0.0
        assert (await rt.get_status()) == "RUNNING"

        # Pause and reopen with unlimited budget (0.0) succeeds even though spend > 0
        await mgr.pause_council("mgr_reg")
        reopen_res = await mgr.control_council("mgr_reg", "reopen", "continue unlimited")
        assert reopen_res["status"] == "RUNNING"
        assert (await rt.get_status()) == "RUNNING"

        # generate_handoff_now(mark_awaiting_review=True) rejects COMPLETED and TERMINATED
        for terminal in ("COMPLETED", "TERMINATED"):
            await rt.storage.update_session(session_id="mgr_reg", status=terminal)
            rt.metadata["status"] = terminal
            with pytest.raises(ValueError):
                await mgr.generate_handoff_now("mgr_reg", mark_awaiting_review=True)
    finally:
        await mgr.shutdown_all()


# ---------------------------------------------------------------------------
# #156 P0 #1 / #2 / #3 — Preview npx flags, sandbox .logs symlink, vision path
# ---------------------------------------------------------------------------

def test_security_preview_npx_flags():
    assert _validate_preview_command_tokens(["npx", "--package=evil", "http-server"]) is not None
    assert _validate_preview_command_tokens(["npx", "--call=id", "vite"]) is not None
    assert _validate_preview_command_tokens(["npx", "-p", "evil", "serve"]) is not None
    assert _validate_preview_command_tokens(["npx", "--no-install", "http-server"]) is None


def test_security_sandbox_logs_symlink_escape(tmp_path: Path):
    private_dir = tmp_path / "private" / "seat_a"
    private_dir.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir(parents=True)

    runner = SandboxRunner()

    # 1. Symlinked .logs directory pointing outside private_dir must be rejected
    logs_link = private_dir / ".logs"
    logs_link.symlink_to(outside)
    with pytest.raises(ValueError):
        runner._allocate_spillover_log_file(logs_link, seq_id=1, private_dir=private_dir)
    with pytest.raises(ValueError):
        runner._write_spillover_log(private_dir, seq_id=1, content="boom")

    # 2. Real .logs dir with pre-existing symlink cmd_2.log must not overwrite target
    logs_link.unlink()
    logs_dir = private_dir / ".logs"
    logs_dir.mkdir()
    target_file = outside / "victim.txt"
    target_file.write_text("SAFE", encoding="utf-8")
    (logs_dir / "cmd_2.log").symlink_to(target_file)

    written_path, _ = runner._write_spillover_log(private_dir, seq_id=2, content="LOG")
    assert written_path is not None
    assert written_path.name == "cmd_2_2.log"
    assert target_file.read_text(encoding="utf-8") == "SAFE"


def test_security_vision_encode_image_confinement(tmp_path: Path):
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir()
    good_img = ws_root / "chart.png"
    good_img.write_bytes(_PNG_1X1)

    auth_dir = ws_root / ".auth"
    auth_dir.mkdir()
    auth_img = auth_dir / "secret.png"
    auth_img.write_bytes(_PNG_1X1)

    outside_img = tmp_path / "outside.png"
    outside_img.write_bytes(_PNG_1X1)

    bad_ext = ws_root / "notes.txt"
    bad_ext.write_text("secret", encoding="utf-8")

    mime, b64 = encode_image_file_to_base64(good_img, allowed_root=ws_root)
    assert mime == "image/png"
    assert base64.b64decode(b64) == _PNG_1X1

    with pytest.raises(ValueError):
        encode_image_file_to_base64(outside_img, allowed_root=ws_root)
    with pytest.raises(ValueError):
        encode_image_file_to_base64(auth_img, allowed_root=ws_root)
    with pytest.raises(ValueError):
        encode_image_file_to_base64(bad_ext, allowed_root=ws_root)


# ---------------------------------------------------------------------------
# #156 P1 #10 — OAuth _get_valid_pending rejects missing/empty state by default
# ---------------------------------------------------------------------------

def test_oauth_get_valid_pending_rejects_missing_state(tmp_path: Path):
    mgr = OpenAIOAuthManager(token_path=tmp_path / "openai_oauth.json")
    mgr._pending = PendingOAuthLogin(
        state="expected_state_token",
        code_verifier="verifier",
        redirect_uri="http://localhost:1455/auth/callback",
        auth_url="https://auth.openai.com/oauth/authorize?state=expected_state_token",
        created_at=time.time(),
    )

    for missing in (None, "", "   "):
        with pytest.raises(ValueError, match="Missing OAuth state"):
            mgr._get_valid_pending(state=missing)

    with pytest.raises(ValueError, match="state mismatch"):
        mgr._get_valid_pending(state="wrong_state")

    assert mgr._get_valid_pending(state="expected_state_token").state == "expected_state_token"
    assert mgr._get_valid_pending(state=None, require_state=False).state == "expected_state_token"


# ---------------------------------------------------------------------------
# #156 P1 #11 — thinking_level precedence & model-aware max_tokens caps
# ---------------------------------------------------------------------------

@pytest.mark.anyio
async def test_providers_thinking_level_precedence_and_max_tokens_caps():
    assert _resolve_effective_thinking_level({"thinking_level": "low", "reasoning_effort": "xhigh"}) == "low"
    assert _resolve_effective_thinking_level({"thinking_level": None, "reasoning_effort": "high"}) == "high"
    assert _resolve_effective_thinking_level({"thinking_level": "   ", "reasoning_effort": "medium"}) == "medium"

    assert OpenAICodexOAuthAdapter._resolve_reasoning_effort({"thinking_level": "low", "reasoning_effort": "xhigh"}) == "low"
    assert OpenAICodexOAuthAdapter._resolve_reasoning_effort({"thinking_level": "", "reasoning_effort": "high"}) == "high"

    assert _get_model_max_output_tokens("claude-3-5-sonnet-20240620") == 4096
    assert _get_model_max_output_tokens("claude-3-5-sonnet-20241022") == 8192
    assert _get_model_max_output_tokens("deepseek-chat") == 8192
    assert _get_model_max_output_tokens("gpt-4o") == 16384

    captured_anthropic: List[Dict[str, Any]] = []

    def _anthropic_handler(request: httpx.Request) -> httpx.Response:
        captured_anthropic.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "content": [{"type": "text", "text": "ok"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 10, "output_tokens": 5},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_anthropic_handler)) as client:
        adapter = AnthropicAdapter(api_key="test-key", client=client)
        await adapter.generate(
            model_id="claude-3-5-sonnet-20241022",
            system_prompt="sys",
            messages=[{"role": "user", "content": "hi"}],
            tools=[],
            config={"thinking_level": "low", "reasoning_effort": "xhigh"},
        )

    assert len(captured_anthropic) == 1
    assert captured_anthropic[0]["max_tokens"] <= 8192
    assert captured_anthropic[0]["thinking"] == {"type": "enabled", "budget_tokens": 2048}

    captured_openai: List[Dict[str, Any]] = []

    def _openai_handler(request: httpx.Request) -> httpx.Response:
        captured_openai.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_openai_handler)) as client:
        adapter = OpenAICompatibleAdapter(
            provider_name="deepseek",
            base_url="https://api.example.com/v1",
            api_key="test-key",
            client=client,
        )
        await adapter.generate(
            model_id="deepseek-chat",
            system_prompt="sys",
            messages=[{"role": "user", "content": "hi"}],
            tools=[],
            config={"thinking_level": "low", "reasoning_effort": "xhigh"},
        )

    assert len(captured_openai) == 1
    assert captured_openai[0]["max_tokens"] <= 8192
    assert captured_openai[0]["reasoning_effort"] == "low"
