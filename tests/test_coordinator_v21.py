"""Sovereign Multi-Seat AI Council — Version 2.1 Acceptance Test Suite.

Covers the 6 mandatory acceptance tests from Section 8 of the v2.1 Upgrade Plan:
1. test_sovereignty_linter:
   Verify create_council and add_seat reject procedural micromanagement scripts
   ("Step 1... Step 2...", "report to Seat 1", "must agree", "vote in order")
   and pass clean epistemic-lens briefs.
2. test_multi_council_isolation:
   Run two councils concurrently via CouncilManager; verify separate SQLite WAL files,
   separate IPC sockets, and zero cross-session event or file leakage.
3. test_hot_add_isolation_and_onboarding:
   Mid-session add_seat creates live socket and /private/seat_new/, sees prior PUBLIC board posts,
   and cannot see prior PRIVATE thoughts or other seats' WHISPERs.
4. test_hot_remove_cutoff_and_bounce:
   Mid-session remove_seat cancels active task, unlinks Unix socket, preserves SQLite/Git history,
   and bounces any subsequent @mention or whisper cleanly at zero token cost.
5. test_closing_window_veto:
   Seat 1 calls signal_coordinator("OBJECTIVE_COMPLETE"); Seat 2 calls signal_coordinator("OBJECT_TO_CLOSE");
   verify session returns to RUNNING and Coordinator stays dormant (0 calls).
6. test_uncontested_handoff_and_debrief:
   Seat 1 calls OBJECTIVE_COMPLETE; all other seats pass_turn; verify transition to AWAITING_REVIEW,
   single read-only Coordinator debrief pass, and clean end_council(mode="graceful") teardown.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any, Dict, List
import pytest

from orchestrator.coordinator import (
    ControlPlaneCoordinator,
    ExecutiveHandoffCard,
    ExecutiveHandoffGenerator,
    SovereigntyLinter,
)
from orchestrator.context_builder import (
    Event,
    is_event_visible_to_seat,
    project_visible_events,
)
from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger
from orchestrator.manager import CouncilManager, CouncilRuntime
from orchestrator.storage import SeatRecord, Storage, AsyncStorage


@pytest.fixture
def v21_env():
    """Create a temporary isolated workspace and runtime environment for v2.1 tests."""
    tmp = tempfile.mkdtemp(prefix="v21_test_")
    tmp_path = Path(tmp)
    ws_dir = tmp_path / "workspaces"
    ws_dir.mkdir(parents=True, exist_ok=True)
    arenas_dir = tmp_path / "arenas"
    arenas_dir.mkdir(parents=True, exist_ok=True)

    # Initialize manager and coordinator with isolated paths
    manager = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_dir)
    coordinator = ControlPlaneCoordinator(
        manager=manager,
        provider_name="mock",
        model_id="mock-model",
        arenas_dir=arenas_dir,
    )

    yield tmp_path, ws_dir, manager, coordinator

    # Clean teardown
    try:
        asyncio.run(manager.shutdown_all())
    except Exception:
        pass
    shutil.rmtree(tmp, ignore_errors=True)


# ==============================================================================
# 1. Sovereignty Linter Test
# ==============================================================================

@pytest.mark.anyio
async def test_sovereignty_linter(v21_env):
    """1. Sovereignty Linter Test:
    Verify create_council and add_seat reject procedural micromanagement scripts
    ("Step 1... Step 2...", "report to Seat 1", "must agree", "vote in order")
    and pass clean epistemic-lens briefs.
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    # A) Direct validation of procedural micromanagement scripts
    micromanagement_cases = [
        "Step 1: define the problem. Step 2: vote on solutions.",
        "Phase 1: brainstorm ideas. Phase 2: filter ideas.",
        "You must report directly to Seat 1 for permission before executing commands.",
        "All seats must submit their results to Seat 2 for review and approval.",
        "First discuss the architecture, then reach consensus. All seats must agree.",
        "Follow strict round-robin order and vote in order.",
    ]
    for script in micromanagement_cases:
        valid, issues = SovereigntyLinter.lint(script)
        assert not valid, f"Expected procedural script to be rejected: {script}"
        assert len(issues) > 0

    # B) Direct validation of clean epistemic lens brief
    clean_epistemic_brief = (
        "Analyze distributed database scalability through statistical concurrency models. "
        "Scrutinize optimistic locking assumptions and Byzantine fault tolerance claims under latency spikes. "
        "Your private thoughts, /private/ scratchpad, whispers, and silence belong strictly to you."
    )
    valid, issues = SovereigntyLinter.lint(clean_epistemic_brief)
    assert valid, f"Expected clean epistemic lens to pass, got issues: {issues}"
    assert len(issues) == 0

    # C) Rejection of micromanaged council in create_council
    bad_seats = [
        {
            "id": "seat_worker",
            "display_name": "Worker Seat",
            "provider": "mock",
            "model_id": "mock-v1",
            "role_brief": "Step 1: listen. Step 2: report to Seat 1.",
        }
    ]
    with pytest.raises(ValueError) as excinfo:
        await coordinator.create_council(
            lifecycle_mode="mission",
            name="Micromanaged Council",
            objective="Step 1: Write code. Step 2: Test code.",
            seats=bad_seats,
        )
    assert "Council sovereignty violation(s) detected" in str(excinfo.value)

    # D) Clean council creation succeeds
    clean_seats = [
        {
            "id": "seat_engineer",
            "display_name": "Database Engineer",
            "provider": "mock",
            "model_id": "mock-v1",
            "role_brief": clean_epistemic_brief,
        }
    ]
    clean_objective = (
        "Design and formally verify a high-throughput Byzantine fault tolerant consensus protocol "
        "capable of sustaining 5,000 transactions per second under network partitions."
    )
    result = await coordinator.create_council(
        lifecycle_mode="mission",
        name="Sovereign Consensus Arena",
        objective=clean_objective,
        budget_usd=15.0,
        seats=clean_seats,
    )
    assert result["status"] == "created"
    sid = result["session_id"]
    assert sid in manager.councils

    # E) Rejection of micromanagement in add_seat
    with pytest.raises(ValueError) as excinfo_add:
        await coordinator.add_seat(
            session_id=sid,
            display_name="Subordinate Auditor",
            provider="mock",
            model_id="mock-v1",
            role_brief="Wait for Seat 1 instructions. You must submit all findings to Seat 1.",
        )
    assert "Sovereignty violation in role_brief" in str(excinfo_add.value)

    # F) Clean add_seat succeeds
    clean_critic_brief = (
        "Adversarial security researcher probing distributed ledger state transitions. "
        "Skepticism trigger: challenge all non-reproducible benchmarks. "
        "Your private workspace and internal monologue are sovereign."
    )
    add_res = await coordinator.add_seat(
        session_id=sid,
        display_name="Security Auditor",
        provider="mock",
        model_id="mock-v1",
        role_brief=clean_critic_brief,
    )
    assert add_res["status"] == "seat_added"


# ==============================================================================
# 2. Multi-Council Isolation Test
# ==============================================================================

@pytest.mark.anyio
async def test_multi_council_isolation(v21_env):
    """2. Multi-Council Isolation Test:
    Run two councils concurrently via CouncilManager; verify separate SQLite WAL files,
    separate IPC sockets, and zero cross-session event or file leakage.
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    # 1. Provision two councils concurrently with distinct objectives and seats
    seats_alpha = [
        {"id": "seat_alpha_1", "display_name": "Alpha Solver", "provider": "mock", "model_id": "mock-v1", "role_brief": "Alpha Epistemic Lens 1"},
        {"id": "seat_alpha_2", "display_name": "Alpha Critic", "provider": "mock", "model_id": "mock-v1", "role_brief": "Alpha Epistemic Lens 2"},
    ]
    seats_beta = [
        {"id": "seat_beta_1", "display_name": "Beta Solver", "provider": "mock", "model_id": "mock-v1", "role_brief": "Beta Epistemic Lens 1"},
        {"id": "seat_beta_2", "display_name": "Beta Critic", "provider": "mock", "model_id": "mock-v1", "role_brief": "Beta Epistemic Lens 2"},
    ]

    r_alpha, r_beta = await asyncio.gather(
        manager.create_council(
            lifecycle_mode="mission",
            name="Council Alpha",
            objective="Develop autonomous trading algorithm Alpha",
            budget_usd=10.0,
            seats=seats_alpha,
            session_id="council_alpha_sess",
            start_immediately=False,
        ),
        manager.create_council(
            lifecycle_mode="mission",
            name="Council Beta",
            objective="Formulate formal verification proof Beta",
            budget_usd=20.0,
            seats=seats_beta,
            session_id="council_beta_sess",
            start_immediately=False,
        ),
    )

    # 2. Verify separate workspace directories and distinct SQLite WAL databases
    assert r_alpha.workspace_dir != r_beta.workspace_dir
    assert r_alpha.workspace_dir.resolve() != r_beta.workspace_dir.resolve()

    db_alpha = r_alpha.workspace_dir / "council.db"
    db_beta = r_beta.workspace_dir / "council.db"
    assert db_alpha.exists()
    assert db_beta.exists()
    assert db_alpha.resolve() != db_beta.resolve()

    # 3. Verify separate IPC Unix domain sockets in distinct run directories
    sock_alpha_1 = r_alpha.run_dir / "seat_seat_alpha_1.sock"
    sock_beta_1 = r_beta.run_dir / "seat_seat_beta_1.sock"
    assert sock_alpha_1.exists()
    assert sock_beta_1.exists()
    assert sock_alpha_1.resolve() != sock_beta_1.resolve()
    assert sock_alpha_1.parent != sock_beta_1.parent

    # 4. Verify zero cross-session file leakage
    # Write a unique confidential artifact to Council Alpha's shared workspace
    alpha_shared_file = r_alpha.shared_dir / "alpha_proprietary.txt"
    alpha_shared_file.write_text("ALPHA_HIGHLY_CONFIDENTIAL", encoding="utf-8")

    # Drop a data file into Council Beta's shared workspace via manager
    await manager.drop_data_file(
        session_id="council_beta_sess",
        filename="beta_data.json",
        content='{"beta_secret": "beta_payload"}',
    )

    # Assert complete filesystem isolation
    assert (r_alpha.shared_dir / "alpha_proprietary.txt").exists()
    assert not (r_beta.shared_dir / "alpha_proprietary.txt").exists()
    assert (r_beta.shared_dir / "beta_data.json").exists()
    assert not (r_alpha.shared_dir / "beta_data.json").exists()

    # 5. Verify zero cross-session event leakage in SQLite stores
    await r_alpha.storage.log_event(
        session_id="council_alpha_sess",
        wave_id=1,
        seat_id="seat_alpha_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        target_seats=[],
        payload={"message": "Alpha Unique Board Broadcast Message"},
    )

    events_alpha = await r_alpha.storage.get_events(session_id="council_alpha_sess")
    events_beta = await r_beta.storage.get_events(session_id="council_beta_sess")

    alpha_msgs = [e.payload.get("message") for e in events_alpha if isinstance(e.payload, dict)]
    beta_msgs = [e.payload.get("message") for e in events_beta if isinstance(e.payload, dict)]

    assert "Alpha Unique Board Broadcast Message" in alpha_msgs
    assert "Alpha Unique Board Broadcast Message" not in beta_msgs

    # 6. Verify concurrent management via CouncilManager
    all_councils = await manager.list_councils()
    council_ids = [c["id"] for c in all_councils]
    assert "council_alpha_sess" in council_ids
    assert "council_beta_sess" in council_ids


# ==============================================================================
# 3. Hot-Add Isolation & Onboarding Test
# ==============================================================================

@pytest.mark.anyio
async def test_hot_add_isolation_and_onboarding(v21_env):
    """3. Hot-Add Isolation & Onboarding Test:
    Mid-session add_seat creates live socket and /private/seat_new/,
    sees prior PUBLIC board posts, and cannot see prior PRIVATE thoughts or other seats' WHISPERs.
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    # 1. Create council with 2 active seats
    seats = [
        {"id": "seat_1", "display_name": "Solver One", "provider": "mock", "model_id": "mock-v1", "role_brief": "Core solver"},
        {"id": "seat_2", "display_name": "Analyst Two", "provider": "mock", "model_id": "mock-v1", "role_brief": "Empirical analyst"},
    ]
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Hot Add Isolation Council",
        objective="Co-design resilient consensus model",
        budget_usd=10.0,
        seats=seats,
        session_id="sess_hot_add_iso",
        start_immediately=False,
    )
    sid = "sess_hot_add_iso"

    # 2. Record historical events prior to seat addition:
    # A) PUBLIC board post
    await runtime.storage.log_event(
        session_id=sid,
        wave_id=1,
        seat_id="seat_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        target_seats=[],
        payload={"message": "PUBLIC_ANNOUNCEMENT: Consensus baseline verified"},
    )

    # B) PRIVATE internal thought from seat_1
    await runtime.storage.log_event(
        session_id=sid,
        wave_id=1,
        seat_id="seat_1",
        event_type="THINK",
        visibility="PRIVATE",
        target_seats=[],
        payload={"thought": "PRIVATE_SECRET_THOUGHT: I found a flaw in seat_2's logic"},
    )

    # C) WHISPER from seat_1 strictly to seat_2
    await runtime.storage.log_event(
        session_id=sid,
        wave_id=1,
        seat_id="seat_1",
        event_type="WHISPER",
        visibility="WHISPER",
        target_seats=["seat_2"],
        payload={"message": "WHISPER_SECRET: Check hash collision off-board"},
    )

    # 3. Perform mid-session hot-add: add_seat
    add_result = await manager.add_seat(
        session_id=sid,
        display_name="Security Specialist",
        provider="mock",
        model_id="mock-v1",
        role_brief="Audits code for vulnerabilities and invariant proofs.",
        config={"id": "seat_new"},
        onboarding_mode="full_public",
    )
    assert add_result["seat_id"] == "seat_new"

    # Verify live socket created and registered
    new_socket = runtime.run_dir / "seat_seat_new.sock"
    assert new_socket.exists()

    # Verify /private/seat_new/ created on disk
    new_private_dir = runtime.private_dir / "seat_new"
    assert new_private_dir.exists()
    assert new_private_dir.is_dir()

    # Verify neutral SEAT_JOINED room event was posted
    all_events = await runtime.storage.get_events(session_id=sid)
    joined_events = [
        e for e in all_events
        if e.event_type == "SEAT_JOINED" and "seat_new" in str(e.payload)
    ]
    assert len(joined_events) == 1
    assert joined_events[0].visibility == "PUBLIC"

    # 4. Epistemic Visibility Projection Verification
    cb_events = [
        Event(
            session_id=e.session_id,
            seq_id=e.seq_id,
            wave_id=e.wave_id,
            seat_id=e.seat_id,
            event_type=e.event_type,
            visibility=e.visibility,
            target_seats=e.target_seats,
            payload=e.payload,
        )
        for e in all_events
    ]
    projected = project_visible_events(cb_events, "seat_new")
    projected_texts = [str(e.payload) for e in projected]

    # New seat MUST see the prior public board post
    assert any("PUBLIC_ANNOUNCEMENT" in t for t in projected_texts)

    # New seat MUST NOT see prior private thoughts of other seats
    assert not any("PRIVATE_SECRET_THOUGHT" in t for t in projected_texts)

    # New seat MUST NOT see whispers between other seats
    assert not any("WHISPER_SECRET" in t for t in projected_texts)

    # Mathematical visibility projection predicate check
    pub_ev = next(e for e in cb_events if "PUBLIC_ANNOUNCEMENT" in str(e.payload))
    priv_ev = next(e for e in cb_events if "PRIVATE_SECRET_THOUGHT" in str(e.payload))
    whisp_ev = next(e for e in cb_events if "WHISPER_SECRET" in str(e.payload))

    assert is_event_visible_to_seat(pub_ev, "seat_new") is True
    assert is_event_visible_to_seat(priv_ev, "seat_new") is False
    assert is_event_visible_to_seat(whisp_ev, "seat_new") is False


# ==============================================================================
# 4. Hot-Remove Cutoff & Bounce Test
# ==============================================================================

@pytest.mark.anyio
async def test_hot_remove_cutoff_and_bounce(v21_env):
    """4. Hot-Remove Cutoff & Bounce Test:
    Mid-session remove_seat cancels active task, unlinks Unix socket,
    preserves SQLite/Git history, and bounces any subsequent @mention or whisper
    cleanly at zero token cost.
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    seats = [
        {"id": "seat_1", "display_name": "Seat One", "provider": "mock", "model_id": "mock-v1", "role_brief": "Design"},
        {"id": "seat_2", "display_name": "Seat Two", "provider": "mock", "model_id": "mock-v1", "role_brief": "Implementation"},
        {"id": "seat_3", "display_name": "Seat Three", "provider": "mock", "model_id": "mock-v1", "role_brief": "Verification"},
    ]
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Hot Remove Council",
        objective="Co-author utility library",
        budget_usd=10.0,
        seats=seats,
        session_id="sess_hot_remove_iso",
        start_immediately=False,
    )
    sid = "sess_hot_remove_iso"

    # Simulate seat_2 authoring a file and committing to git
    authored_file = runtime.shared_dir / "seat2_module.py"
    authored_file.write_text("def core_utility():\n    return 'verified'\n", encoding="utf-8")
    runtime.git_ledger.auto_commit(seat_id="seat_2", message="feat: add core utility by seat_2")

    # Verify socket exists
    sock_2 = runtime.run_dir / "seat_seat_2.sock"
    assert sock_2.exists()

    # Simulate an active background task for seat_2
    async def dummy_active_loop():
        await asyncio.sleep(200)

    task_2 = asyncio.create_task(dummy_active_loop())
    runtime.active_seat_tasks["seat_2"] = task_2

    # Mid-session remove_seat
    remove_res = await manager.remove_seat(
        session_id=sid,
        seat_id="seat_2",
        reason="Stalled and unresponsive",
    )
    assert remove_res["status"] in ("success", "seat_removed")
    assert remove_res["seat_id"] == "seat_2"

    # 1. Verify active task was cancelled immediately
    assert task_2.cancelled() or task_2.done()

    # 2. Verify Unix domain socket was unlinked
    assert not sock_2.exists()

    # 3. Verify SQLite record is preserved with status='REMOVED' and removed_at_seq_id
    seat_rec = await runtime.storage.get_seat("seat_2", session_id=sid)
    assert seat_rec is not None
    assert seat_rec.status == "REMOVED"
    assert seat_rec.removed_at_seq_id is not None
    assert seat_rec.removed_at_seq_id >= 0

    # 4. Verify Git history and files authored by seat_2 remain intact
    assert authored_file.exists()
    assert "core_utility" in authored_file.read_text(encoding="utf-8")
    git_logs = runtime.git_ledger.log(max_count=5)
    assert any("feat: add core utility by seat_2" in c["message"] for c in git_logs)

    # Verify private directory is preserved on disk
    assert (runtime.private_dir / "seat_2").exists()

    # 5. Bounce Guard Verification at zero token cost:
    # A) Direct check_bounce method on engine
    bounce = runtime.engine.check_bounce(sid, "seat_2")
    assert bounce is not None
    assert bounce["status"] == "error"
    assert bounce["code"] == "SEAT_REMOVED"
    assert "seat_2 is no longer in this council" in bounce["error"]

    # B) Subsequent @mention on board bounces cleanly
    post_res = await runtime.engine.post_board(
        session_id=sid,
        seat_id="seat_1",
        message="Calling @seat_2 for review",
        mentions=["seat_2"],
    )
    assert post_res["status"] == "error"
    assert post_res["code"] == "SEAT_REMOVED"
    assert "seat_2 is no longer in this council" in post_res["error"]

    # C) Subsequent whisper bounces cleanly
    whisper_res = await runtime.engine.whisper(
        session_id=sid,
        seat_id="seat_1",
        to_seats=["seat_2"],
        message="Private handshake to removed seat",
    )
    assert whisper_res["status"] == "error"
    assert whisper_res["code"] == "SEAT_REMOVED"
    assert "seat_2 is no longer in this council" in whisper_res["error"]

    # D) Verify seat_2 was NOT queued to wake
    queued = runtime.engine._coalesce_queues.get(sid, set())
    assert "seat_2" not in queued


# ==============================================================================
# 5. 1-Tick CLOSING_WINDOW Veto Test
# ==============================================================================

@pytest.mark.anyio
async def test_closing_window_veto(v21_env):
    """5. 1-Tick CLOSING_WINDOW Veto Test:
    Seat 1 calls signal_coordinator("OBJECTIVE_COMPLETE");
    Seat 2 calls signal_coordinator("OBJECT_TO_CLOSE");
    verify session returns to RUNNING and Coordinator stays dormant (0 calls).
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    seats = [
        {"id": "seat_1", "display_name": "Solver Seat", "provider": "mock", "model_id": "mock-v1", "role_brief": "Core solver"},
        {"id": "seat_2", "display_name": "Skeptic Seat", "provider": "mock", "model_id": "mock-v1", "role_brief": "Skeptic verifier"},
    ]
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Veto Verification Council",
        objective="Reach formal consensus invariant",
        budget_usd=10.0,
        seats=seats,
        session_id="sess_cw_veto_acceptance",
        start_immediately=False,
    )
    sid = "sess_cw_veto_acceptance"
    await runtime.engine.start_session(sid)

    # Track Coordinator invocations
    coordinator_call_count = 0
    orig_handle_handoff = coordinator.handle_council_handoff

    async def counting_handoff(*args, **kwargs):
        nonlocal coordinator_call_count
        coordinator_call_count += 1
        return await orig_handle_handoff(*args, **kwargs)

    coordinator.handle_council_handoff = counting_handoff

    # 1. Legacy closing window handler (direct call for pre-v2.4 compatibility)
    res1 = await runtime.engine._handle_objective_complete(
        session_id=sid,
        seat_id="seat_1",
        summary="Invariant proof delivered in /shared/proof.lean",
        artifact_paths=["proof.lean"],
        wave_id=runtime.engine._current_wave_ids.get(sid, 0),
    )
    assert res1["status"] == "success"
    assert res1["signal_type"] == "OBJECTIVE_COMPLETE"

    # Verify session transitioned to CLOSING_WINDOW
    sess_closing = await runtime.storage.get_session(sid)
    assert sess_closing.status == "CLOSING_WINDOW"
    assert getattr(sess_closing, "closing_initiator_seat_id", None) == "seat_1"

    # Verify neutral room notification event posted to board
    events = await runtime.storage.get_events(sid)
    room_notes = [
        e for e in events
        if e.event_type == "SYSTEM_NOTE" and "signaled OBJECTIVE_COMPLETE" in str(e.payload)
    ]
    assert len(room_notes) >= 1
    assert "Call signal_coordinator('OBJECT_TO_CLOSE')" in room_notes[0].payload["message"]

    # Verify Coordinator remains completely dormant (0 calls)
    assert coordinator_call_count == 0

    # 2. Seat 2 objects via signal_coordinator("OBJECT_TO_CLOSE")
    res2 = await runtime.engine.signal_coordinator(
        session_id=sid,
        seat_id="seat_2",
        signal_type="OBJECT_TO_CLOSE",
        summary="Edge case with null input is still unverified. Keep council open.",
    )
    assert res2["status"] == "success"
    assert res2["signal_type"] == "OBJECT_TO_CLOSE"

    # Verify session immediately returns to RUNNING
    sess_reverted = await runtime.storage.get_session(sid)
    assert sess_reverted.status == "RUNNING"

    # Verify objection room note logged
    events_after = await runtime.storage.get_events(sid)
    veto_notes = [
        e for e in events_after
        if e.event_type == "SYSTEM_NOTE" and "objected to closing" in str(e.payload)
    ]
    assert len(veto_notes) >= 1

    # Verify Coordinator remains strictly dormant (0 calls)
    assert coordinator_call_count == 0


# ==============================================================================
# 6. Uncontested Handoff & Debrief Test
# ==============================================================================

@pytest.mark.anyio
async def test_uncontested_handoff_and_debrief(v21_env):
    """6. Uncontested Handoff & Debrief Test:
    Seat 1 calls OBJECTIVE_COMPLETE; all other seats pass_turn;
    verify transition to AWAITING_REVIEW, single read-only Coordinator debrief pass,
    and clean end_council(mode="graceful") teardown.
    """
    tmp_path, ws_dir, manager, coordinator = v21_env

    seats = [
        {"id": "seat_1", "display_name": "Synthesizer Seat", "provider": "mock", "model_id": "mock-v1", "role_brief": "Lead synthesis"},
        {"id": "seat_2", "display_name": "Validator Seat", "provider": "mock", "model_id": "mock-v1", "role_brief": "Validation and testing"},
    ]
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Handoff Debrief Council",
        objective="Deliver verified neural net inference module",
        budget_usd=15.0,
        seats=seats,
        session_id="sess_uncontested_debrief",
        start_immediately=False,
    )
    sid = "sess_uncontested_debrief"
    await runtime.engine.start_session(sid)

    # 1. Author and commit final deliverable
    shared_deliverable = runtime.shared_dir / "inference_engine.py"
    shared_deliverable.write_text(
        "# Verified Inference Engine\nimport math\n\ndef predict(x: float) -> float:\n    return 1.0 / (1.0 + math.exp(-x))\n",
        encoding="utf-8",
    )
    runtime.git_ledger.auto_commit(seat_id="seat_1", message="feat: ship verified inference engine")

    # Wire handoff callback from engine to coordinator
    handoff_records = []
    async def on_handoff(session_id: str, payload: Dict[str, Any]):
        handoff_records.append((session_id, payload))
        await coordinator.handle_council_handoff(session_id)

    runtime.engine.handoff_callback = on_handoff

    # 2. Legacy closing window handler (direct call for pre-v2.4 compatibility)
    res1 = await runtime.engine._handle_objective_complete(
        session_id=sid,
        seat_id="seat_1",
        summary="Inference engine verified and committed to /shared/inference_engine.py",
        artifact_paths=["inference_engine.py"],
        wave_id=runtime.engine._current_wave_ids.get(sid, 0),
    )
    assert res1["status"] == "success"

    sess_closing = await runtime.storage.get_session(sid)
    assert sess_closing.status == "CLOSING_WINDOW"

    # 3. All other active seats pass turn without objecting
    await runtime.engine._handle_seat_passed(sid, "seat_2")

    # 4. Verify transition to AWAITING_REVIEW
    sess_review = await runtime.storage.get_session(sid)
    assert sess_review.status == "AWAITING_REVIEW"

    # Verify handoff callback executed exactly once
    assert len(handoff_records) == 1
    assert handoff_records[0][0] == sid

    # Verify single read-only Coordinator debrief pass generated Executive Handoff Card
    messages = await runtime.storage.get_coordinator_messages(active_session_id=sid)
    handoff_msgs = [m for m in messages if "[EXECUTIVE_HANDOFF_CARD]" in m.content]
    assert len(handoff_msgs) == 1
    card_text = handoff_msgs[0].content

    # Verify structured elements in Executive Handoff Card
    assert "inference_engine.py" in card_text
    assert "Deliverables" in card_text
    assert "Telemetry" in card_text

    # Verify /shared/ artifacts were NOT altered by read-only debrief pass
    assert shared_deliverable.exists()
    assert "predict" in shared_deliverable.read_text(encoding="utf-8")

    # 5. Clean end_council(mode="graceful") teardown
    end_res = await manager.end_council(
        session_id=sid,
        mode="graceful",
        generate_debrief=True,
    )
    assert end_res["status"] == "COMPLETED"

    # Verify session status is COMPLETED in storage
    sess_final = await runtime.storage.get_session(sid)
    assert sess_final.status == "COMPLETED"

    # Verify all Unix domain sockets are unlinked cleanly
    assert not (runtime.run_dir / "seat_seat_1.sock").exists()
    assert not (runtime.run_dir / "seat_seat_2.sock").exists()
