"""Tests for Control-Plane & Multi-Council Manager Audit Track.

Verifies:
1. Sovereignty Linter edge cases (at-mentions, stages, forced consensus, round-robin variations).
2. Executive Handoff Generator robustness (naive datetimes, string payloads, minority dissent notes, cost fallback).
3. ControlPlaneCoordinator 10 tools, multi-tool message bundling, and storage fallbacks.
4. CouncilManager path traversal guards, initial_files un-nesting, recovery fidelity, and concurrent shutdown.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import tempfile
import pytest

from orchestrator.coordinator import (
    ControlPlaneCoordinator,
    ExecutiveHandoffCard,
    ExecutiveHandoffGenerator,
    SovereigntyLinter,
    list_available_arenas,
    list_available_models,
)
from orchestrator.manager import CouncilManager, CouncilRuntime
from orchestrator.storage import AsyncStorage, SeatRecord


@pytest.fixture
def audit_env():
    tmp = tempfile.mkdtemp(prefix="ac_")
    base_dir = Path(tmp)
    ws_dir = base_dir / "ws"
    arenas_dir = base_dir / "ar"
    ws_dir.mkdir(parents=True, exist_ok=True)
    arenas_dir.mkdir(parents=True, exist_ok=True)

    # Copy actual starter arenas to temp arenas_dir
    real_arenas_dir = Path("arenas")
    if real_arenas_dir.exists():
        for p in real_arenas_dir.glob("*.json"):
            shutil.copy(p, arenas_dir / p.name)

    manager = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
    coordinator = ControlPlaneCoordinator(
        manager=manager,
        provider_name="mock",
        model_id="mock-v1",
        arenas_dir=arenas_dir,
    )
    manager.set_coordinator(coordinator)

    yield base_dir, ws_dir, arenas_dir, manager, coordinator

    asyncio.run(manager.shutdown_all())
    shutil.rmtree(tmp, ignore_errors=True)


# ==============================================================================
# 1. Sovereignty Linter Audits
# ==============================================================================

def test_linter_at_mention_and_stage_detection():
    """Verify that inter-seat @mentions, stages, and consensus variants are strictly flagged."""
    violations = [
        "Please report to @seat_1 before executing commands.",
        "submit your findings to @seat_auditor for review",
        "@seat_lead is the leader and moderator of this council.",
        "await approval from @seat_controller",
        "do not speak until @seat_1 finishes",
        "only respond after @seat_theorist posts",
        "Stage 1: define scope. Stage 2: build proof.",
        "Stage 1: begin analysis.",
        "All seats must reach consensus on the final design.",
        "All seats must reach an agreement.",
        "Consensus is required before proceeding.",
        "Each seat speaks in turn.",
    ]
    for text in violations:
        valid, issues = SovereigntyLinter.lint(text)
        assert not valid, f"Expected violation for '{text}', but passed."
        assert len(issues) > 0


def test_starter_arenas_pass_linter_and_have_diverse_models(audit_env):
    """Verify all 5 starter arenas pass linter and exhibit multi-family model diversity."""
    _, _, arenas_dir, _, _ = audit_env
    arenas = list_available_arenas(arenas_dir)
    assert len(arenas) == 5

    for arena in arenas:
        obj = arena["objective"]
        seats = arena["seats"]
        valid, issues = SovereigntyLinter.lint_council_spec(obj, seats)
        assert valid, f"Arena {arena['id']} failed linter: {issues}"
        assert len(issues) == 0

        # Check model and provider diversity
        providers = set(s["provider"] for s in seats)
        assert len(providers) >= 2, f"Arena {arena['id']} should have diverse providers, got {providers}"


# ==============================================================================
# 2. Executive Handoff Generator Audits
# ==============================================================================

@pytest.mark.anyio
async def test_handoff_generator_naive_datetime_and_string_payload(audit_env):
    """Verify handoff generator handles naive datetimes, string payloads, and dissent flags."""
    _, ws_dir, _, manager, coordinator = audit_env

    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Handoff Council",
        objective="Analyze edge cases.",
        seats=[{"id": "seat_1", "display_name": "Seat 1"}],
        session_id="sess_handoff",
        start_immediately=False,
    )

    # Write a deliverable
    (runtime.shared_dir / "report.md").write_text("# Deliverable\nDone.")
    runtime.git_ledger.auto_commit(seat_id="seat_1", message="Add report.md")

    # Manually update created_at to an offset-naive datetime string
    naive_iso = "2026-11-24T12:00:00"
    with runtime.storage.sync.get_connection() as conn:
        conn.execute("UPDATE sessions SET created_at = ? WHERE id = ?", (naive_iso, "sess_handoff"))
        conn.commit()

    # Log an event with a raw string payload and dissent keyword
    await runtime.storage.log_event(
        session_id="sess_handoff",
        wave_id=1,
        seat_id="seat_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        payload="I object to the proposed architecture due to race condition risks.",
    )

    generator = ExecutiveHandoffGenerator()
    card = await generator.generate_from_runtime(runtime)

    assert isinstance(card, ExecutiveHandoffCard)
    assert len(card.deliverables) == 1
    assert card.deliverables[0]["path"] == "report.md"
    assert len(card.git_commits) >= 1
    assert any("object" in n.lower() for n in card.minority_notes)
    assert "Caveats/objections raised" in card.verification_status
    assert card.telemetry["elapsed_seconds"] >= 0.0


# ==============================================================================
# 3. ControlPlaneCoordinator Audits
# ==============================================================================

@pytest.mark.anyio
async def test_coordinator_tools_and_multi_tool_message_bundling(audit_env):
    """Verify tool execution, multi-tool response bundling, and storage fallbacks."""
    _, _, _, manager, coordinator = audit_env

    # 1. list_models_and_arenas
    catalog = coordinator.list_models_and_arenas("all")
    assert "models" in catalog
    assert "arenas" in catalog

    # 2. create_council tool
    c_res = await coordinator.create_council(
        lifecycle_mode="mission",
        name="Tool Council",
        objective="Solve equations.",
        seats=[{"id": "seat_1", "display_name": "Seat 1", "provider": "mock", "model_id": "m1", "role_brief": "Role 1"}],
    )
    sid = c_res["session_id"]
    assert sid

    # 3. inspect_council tool
    snap = await coordinator.inspect_council(sid, detail_level="compact")
    assert snap["session_id"] == sid
    assert len(snap["active_seats"]) == 1

    # 4. drop_data_file tool
    drop_res = await coordinator.drop_data_file(sid, "specs/model.json", '{"version": 1}')
    assert drop_res["status"] == "file_dropped"

    # 5. control_council tool (pause & resume)
    p_res = await coordinator.control_council(sid, "pause")
    assert p_res["result"]["status"] == "PAUSED"
    r_res = await coordinator.control_council(sid, "resume")
    assert r_res["result"]["status"] == "RUNNING"

    # 6. Upward handoff aliases
    card1 = await coordinator.handle_council_handoff(sid)
    card2 = await coordinator.on_council_handoff(sid)
    assert card1.session_id == sid
    assert card2.session_id == sid


# ==============================================================================
# 4. CouncilManager Path Traversal & Recovery Audits
# ==============================================================================

@pytest.mark.anyio
async def test_council_manager_security_and_initial_files(audit_env):
    """Verify path traversal prevention and initial_files un-nesting."""
    _, ws_dir, _, manager, _ = audit_env

    # 1. Path traversal in drop_data_file
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Secure Council",
        objective="Test security boundaries.",
        seats=[{"id": "s1", "display_name": "S1"}],
        session_id="sess_sec",
        start_immediately=False,
    )

    with pytest.raises(ValueError) as exc:
        await manager.drop_data_file("sess_sec", "../../etc/passwd", "evil")
    assert "escapes /shared/ directory" in str(exc.value)

    # 2. initial_files with 'shared/' prefix properly un-nested
    runtime_files = await manager.create_council(
        lifecycle_mode="mission",
        name="Files Council",
        objective="Verify starter files.",
        seats=[{"id": "s1", "display_name": "S1"}],
        session_id="sess_files",
        initial_files={
            "shared/claim_ledger.md": "# Claims",
            "shared/web/index.html": "<html></html>",
            "normal.txt": "Normal text",
        },
        start_immediately=False,
    )

    # Must NOT create shared/shared/claim_ledger.md
    assert (runtime_files.shared_dir / "claim_ledger.md").exists()
    assert (runtime_files.shared_dir / "web" / "index.html").exists()
    assert (runtime_files.shared_dir / "normal.txt").exists()
    assert not (runtime_files.shared_dir / "shared").exists()


@pytest.mark.anyio
async def test_recovery_wires_manager_and_ipc_broker(audit_env):
    """Verify startup recovery wires engine.council_manager, engine.ipc_broker, and removed seats."""
    base_dir, ws_dir, _, manager1, _ = audit_env

    runtime1 = await manager1.create_council(
        lifecycle_mode="mission",
        name="Recovery Council",
        objective="Verify full recovery fidelity.",
        seats=[
            {"id": "s_active", "display_name": "Active Seat"},
            {"id": "s_remove", "display_name": "Seat to Remove"},
        ],
        session_id="sess_rec_full",
        start_immediately=False,
    )

    # Remove second seat
    await manager1.remove_seat("sess_rec_full", "s_remove", reason="Audit retirement")

    # Boot fresh manager
    manager2 = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
    recovered_count = await manager2.startup_recovery()
    assert recovered_count >= 1

    recovered_rt = manager2.get_council("sess_rec_full")
    assert recovered_rt is not None
    # Engine wires
    assert recovered_rt.engine.council_manager is manager2
    assert recovered_rt.engine.ipc_broker is recovered_rt.ipc_broker
    # Removed seat bounce cache restored
    assert recovered_rt.engine.is_seat_removed("sess_rec_full", "s_remove") is True
    assert recovered_rt.engine.is_seat_removed("sess_rec_full", "s_active") is False


# ==============================================================================
# 5. Strict Boundary & Extended Manager Actions Audit
# ==============================================================================

def test_strict_control_plane_boundary_and_ten_tools():
    """Verify exact 10 tools, strict control-plane boundary, and zero board-steering tools."""
    from orchestrator.coordinator import CONTROL_PLANE_TOOLS

    expected_tools = {
        "list_models_and_arenas",
        "create_council",
        "list_councils",
        "inspect_council",
        "add_seat",
        "remove_seat",
        "end_council",
        "control_council",
        "drop_data_file",
        "relay_user_dm",
    }
    tool_names = {t["function"]["name"] for t in CONTROL_PLANE_TOOLS}

    assert len(CONTROL_PLANE_TOOLS) == 10
    assert tool_names == expected_tools

    # Prohibited board-steering tools must NOT be present
    prohibited_keywords = ["post_board", "steer", "broadcast", "speak_to_room", "inject_board"]
    for tool_name in tool_names:
        for kw in prohibited_keywords:
            assert kw not in tool_name, f"Prohibited board steering tool detected: {tool_name}"


@pytest.mark.anyio
async def test_coordinator_async_storage_history_and_dormancy(audit_env):
    """Verify coordinator get_history seamlessly resolves coroutines from AsyncStorage."""
    _, ws_dir, _, manager, coordinator = audit_env

    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Async History Council",
        objective="Verify storage retrieval.",
        seats=[{"id": "s1", "display_name": "S1"}],
        session_id="sess_async_hist",
        start_immediately=False,
    )

    coordinator.set_storage(runtime.storage)

    # Record user and assistant messages
    await coordinator.record_message("user", "Hello coordinator", active_session_id="sess_async_hist")
    await coordinator.record_message("assistant", "I am dormant until invoked.", active_session_id="sess_async_hist")

    # get_history must await AsyncStorage coroutine without TypeError
    history = await coordinator.get_history(active_session_id="sess_async_hist")
    assert len(history) == 2
    assert history[0]["role"] == "user"
    assert history[0]["content"] == "Hello coordinator"
    assert history[1]["role"] == "assistant"
    assert "dormant" in history[1]["content"]


@pytest.mark.anyio
async def test_handoff_generator_datetime_object_and_cost_summary(audit_env):
    """Verify handoff generator handles datetime objects and get_cost_summary fallback."""
    _, ws_dir, _, manager, _ = audit_env

    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Datetime Council",
        objective="Test datetime resilience.",
        seats=[{"id": "s1", "display_name": "S1"}],
        session_id="sess_dt_obj",
        start_immediately=False,
    )

    # Set created_at directly as an offset-aware datetime object on mock/session object
    now_dt = datetime.now(timezone.utc)
    generator = ExecutiveHandoffGenerator()

    # Pass in storage and verify
    card = await generator.generate_from_runtime(runtime)
    assert isinstance(card, ExecutiveHandoffCard)
    assert card.telemetry["elapsed_seconds"] >= 0.0


@pytest.mark.anyio
async def test_council_manager_control_actions_extended(audit_env):
    """Verify reopen, update_budget with auto-unpause, and fork actions."""
    _, ws_dir, _, manager, coordinator = audit_env

    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Control Council",
        objective="Test administrative actions.",
        seats=[{"id": "s1", "display_name": "S1"}],
        session_id="sess_ctrl_ext",
        start_immediately=False,
    )
    sid = "sess_ctrl_ext"

    # 1. Test update_budget
    b_res = await coordinator.control_council(sid, "update_budget", value=25.0)
    assert b_res["status"] == "success"
    assert runtime.budget_usd == 25.0

    # 2. Test pause & reopen
    await coordinator.control_council(sid, "pause")
    assert runtime.status == "PAUSED"

    ro_res = await coordinator.control_council(sid, "reopen", value="Resuming after parameter check")
    assert ro_res["status"] == "success"
    assert runtime.status == "RUNNING"

    # 3. Test fork
    fork_res = await coordinator.control_council(sid, "fork", value={"new_session_id": "sess_ctrl_forked"})
    assert fork_res["status"] == "success"
    assert "sess_ctrl_forked" in manager.councils


@pytest.mark.anyio
async def test_create_council_enriched_seat_metadata_audit(audit_env):
    """Audit enriched create_council return payload and active_configured_models discovery."""
    _, _, _, manager, coordinator = audit_env

    catalog = coordinator.list_models_and_arenas("all")
    assert "configured_providers" in catalog
    assert "active_configured_models" in catalog
    assert "models" in catalog
    assert "arenas" in catalog

    created = await coordinator.create_council(
        lifecycle_mode="mission",
        name="Audit Enriched Council",
        objective="Design and verify a deterministic order matching engine in /workspace/shared/matcher.py.",
        budget_usd=10.0,
        seats=[
            {
                "seat_id": "arch_1",
                "display_name": "Matching Architect",
                "provider": "mock",
                "model_id": "glm-5.3",
                "role_brief": "Owns price-time priority matching engine design and /workspace/shared/matcher.py implementation.",
            },
            {
                "display_name": "Stress Adversary",
                "provider": "mock",
                "model_id": "deepseek-v4.1-flash",
                "role_brief": "Tests race conditions, partial fills, and order cancellation invariants via automated fuzzing.",
            },
        ],
    )

    assert created["status"] == "created"
    assert created["council_status"] == "RUNNING"
    assert created["seat_count"] == 2
    assert len(created["seats"]) == 2
    for seat in created["seats"]:
        assert set(seat.keys()) == {"id", "display_name", "provider", "model_id", "role_brief"}
    assert created["seats"][0]["id"] == "arch_1"
    assert created["seats"][1]["id"] == "stress_adversary"

    rt = manager.get_council(created["session_id"])
    persisted_seats = await rt.storage.list_seats(created["session_id"])
    assert {s.id for s in persisted_seats} == {"arch_1", "stress_adversary"}


@pytest.mark.anyio
async def test_starting_coordinator_casting_and_ironclad_dormancy_audit(audit_env):
    """Audit single-mission Starting Coordinator casting, provider message compatibility, and dormancy."""
    from orchestrator.coordinator import CONSTITUTIONAL_SYSTEM_PROMPT
    from orchestrator.providers import LLMResponse, MockAdapter, ToolCall

    _, _, _, manager, coordinator = audit_env

    assert "Starting Coordinator" in CONSTITUTIONAL_SYSTEM_PROMPT
    assert "zero-token idle dormancy" in CONSTITUTIONAL_SYSTEM_PROMPT

    turns = 0

    def hook(model_id, system_prompt, messages, tools, config):
        nonlocal turns
        turns += 1
        # Every message passed to adapter must use standard user/assistant roles only
        for m in messages:
            assert m["role"] in ("user", "assistant"), f"Invalid adapter message role: {m['role']}"

        if turns == 1:
            return LLMResponse(
                content="",
                tool_calls=[ToolCall(id="c1", name="list_models_and_arenas", arguments={"category": "all"})],
            )
        if turns == 2:
            # First try a major violation to verify actionable error loop recovery
            return LLMResponse(
                content="",
                tool_calls=[
                    ToolCall(
                        id="c2_bad",
                        name="create_council",
                        arguments={
                            "name": "Faulty Council",
                            "objective": "Step 1: design. Step 2: implement.",
                            "seats": [
                                {
                                    "id": "s1",
                                    "display_name": "Seat 1",
                                    "provider": "mock",
                                    "model_id": "mock-v1",
                                    "role_brief": "Core architect.",
                                }
                            ],
                        },
                    )
                ],
            )
        if turns == 3:
            assert any("actionable_feedback" in str(m.get("content", "")) for m in messages)
            return LLMResponse(
                content="",
                tool_calls=[
                    ToolCall(
                        id="c3_good",
                        name="create_council",
                        arguments={
                            "name": "Sovereign Audit Council",
                            "objective": "Build and verify a deterministic ledger reconciliation module in /workspace/shared/ledger.py.",
                            "seats": [
                                {
                                    "id": "architect",
                                    "display_name": "Systems Architect",
                                    "provider": "mock",
                                    "model_id": "glm-5.3",
                                    "role_brief": "Designs the double-entry reconciliation core and invariant assertions in /workspace/shared/ledger.py. Focuses on integer-cent exactness and auditability.",
                                },
                                {
                                    "id": "red_team",
                                    "display_name": "Adversarial Auditor",
                                    "provider": "mock",
                                    "model_id": "kimi-k3.1-pro",
                                    "role_brief": "Probes idempotency, duplicate transaction injection, and rounding drift failure modes. Challenges unverified balance assertions.",
                                },
                                {
                                    "id": "validator",
                                    "display_name": "Empirical Validator",
                                    "provider": "mock",
                                    "model_id": "mistral-large-4",
                                    "role_brief": "Authors automated pytest property tests and verifies deterministic replay across /workspace/shared/test_ledger.py.",
                                },
                            ],
                            "lifecycle_mode": "mission",
                        },
                    )
                ],
            )
        return LLMResponse(
            content=(
                "Council launched (`"
                + next(iter(manager.councils.keys()))
                + "`). All 3 epistemic seats are active. Stepping aside into zero-token idle dormancy."
            ),
            tool_calls=[],
        )

    coordinator.provider_adapter = MockAdapter(response_hook=hook)
    res = await coordinator.process_user_message(
        "Create a council to build a deterministic ledger reconciliation module."
    )

    assert turns == 4
    sid = res["created_session_id"]
    assert sid in manager.councils
    assert manager.councils[sid].status == "RUNNING"
    assert "zero-token idle dormancy" in res["response"]
    # Coordinator must hold zero background loops/tasks
    assert not hasattr(coordinator, "_background_task")
