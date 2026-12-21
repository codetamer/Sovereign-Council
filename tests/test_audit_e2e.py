"""End-to-End Edge-Case and System Stress Verification Tests.

Covers:
1. Full end-to-end multi-council lifecycle with live hot-add, hot-remove, and unanimous closing handoff.
2. Micro-batch coalescing window under rapid concurrent posts.
3. Dynamic IPC socket register/unregister under concurrent requests.
4. Rolling distillation threshold boundary test.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
import shutil
import tempfile
from typing import Any, Dict, List

import pytest

from bridge_sdk.council_bridge import BridgeError, CouncilBridge
from orchestrator.context_builder import (
    ContextBuilder,
    Event,
    SeatInfo,
    check_context_ceiling,
)
from orchestrator.engine import CouncilEngine
from orchestrator.ipc_broker import IPCBroker
from orchestrator.manager import CouncilManager
from orchestrator.storage import AsyncStorage, SeatRecord


@pytest.mark.anyio
async def test_full_multi_council_lifecycle_with_hot_mutations_and_unanimous_handoff():
    """Verify multi-council lifecycle with complete isolation, live hot-add,
    hot-remove with zero-cost bounce guard, and unanimous closing handoff.
    """
    # Use short path mkdtemp to satisfy Linux AF_UNIX 108-byte sockaddr path limit
    tmp = tempfile.mkdtemp(prefix="cm_e2e_")
    tmp_path = Path(tmp)
    ws_dir = tmp_path / "ws"
    ws_dir.mkdir(parents=True, exist_ok=True)

    try:
        mgr = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_dir)

        handoffs: List[tuple[str, Dict[str, Any]]] = []

        def on_handoff(sid: str, payload: Dict[str, Any]):
            handoffs.append((sid, payload))

        seats_alpha = [
            {
                "id": "alpha_arch",
                "display_name": "Alpha Architect",
                "provider": "mock",
                "model_id": "m1",
                "role_brief": "System Architect",
            },
            {
                "id": "alpha_dev",
                "display_name": "Alpha Developer",
                "provider": "mock",
                "model_id": "m1",
                "role_brief": "Core Developer",
            },
            {
                "id": "alpha_critic",
                "display_name": "Alpha Critic",
                "provider": "mock",
                "model_id": "m1",
                "role_brief": "Code Reviewer",
            },
        ]

        r_alpha = await mgr.create_council(
            lifecycle_mode="mission",
            name="Council Alpha",
            objective="Deliver production settlement engine",
            budget_usd=10.0,
            seats=seats_alpha,
            auto_close_on_handoff=True,
            initial_files={"README.md": "# Alpha Gateway"},
            session_id="council_alpha",
            start_immediately=False,
        )
        r_alpha.engine.handoff_callback = on_handoff

        seats_beta = [
            {
                "id": "beta_analyst",
                "display_name": "Beta Analyst",
                "provider": "mock",
                "model_id": "m1",
                "role_brief": "Data Analyst",
            },
            {
                "id": "beta_eval",
                "display_name": "Beta Evaluator",
                "provider": "mock",
                "model_id": "m1",
                "role_brief": "Model Evaluator",
            },
        ]

        r_beta = await mgr.create_council(
            lifecycle_mode="mission",
            name="Council Beta",
            objective="Analyze market liquidity dynamics",
            budget_usd=15.0,
            seats=seats_beta,
            auto_close_on_handoff=False,
            initial_files={"market.csv": "timestamp,price\n1,100"},
            session_id="council_beta",
            start_immediately=False,
        )

        # 1. Multi-council Isolation Check
        assert r_alpha.workspace_dir != r_beta.workspace_dir
        assert (r_alpha.shared_dir / "README.md").exists()
        assert not (r_alpha.shared_dir / "market.csv").exists()
        assert (r_beta.shared_dir / "market.csv").exists()
        assert not (r_beta.shared_dir / "README.md").exists()

        assert (r_alpha.run_dir / "seat_alpha_arch.sock").exists()
        assert (r_beta.run_dir / "seat_beta_analyst.sock").exists()

        # 2. Hot-add seat to Council Alpha
        add_res = await mgr.add_seat(
            session_id="council_alpha",
            display_name="Security Auditor",
            provider="mock",
            model_id="m1",
            role_brief="Offensive security invariant audit",
            config={"seat_id": "alpha_sec"},
        )
        assert add_res["status"] == "success"
        assert add_res["seat_id"] == "alpha_sec"
        assert (r_alpha.run_dir / "seat_alpha_sec.sock").exists()
        assert (r_alpha.private_dir / "alpha_sec").exists()

        sec_seat = await r_alpha.storage.get_seat("alpha_sec", session_id="council_alpha")
        assert sec_seat is not None
        assert sec_seat.status == "ACTIVE"

        # Verify Council Beta remains completely untouched
        beta_seats = await r_beta.storage.list_seats(session_id="council_beta")
        assert not any(s.id == "alpha_sec" for s in beta_seats)

        # 3. Hot-remove seat from Council Alpha
        rem_res = await mgr.remove_seat(
            session_id="council_alpha",
            seat_id="alpha_critic",
            reason="Critic completed initial review",
        )
        assert rem_res["status"] == "success"
        assert rem_res["seat_id"] == "alpha_critic"
        assert not (r_alpha.run_dir / "seat_alpha_critic.sock").exists()

        critic_seat = await r_alpha.storage.get_seat("alpha_critic", session_id="council_alpha")
        assert critic_seat.status == "REMOVED"

        # 4. Zero-Cost Bounce Guard in Council Alpha
        # A. post_board explicit mentions parameter
        bounce_post = await r_alpha.engine.post_board(
            session_id="council_alpha",
            seat_id="alpha_arch",
            message="Requesting signoff from @alpha_critic",
            mentions=["alpha_critic"],
        )
        assert bounce_post["status"] == "error"
        assert bounce_post["code"] == "SEAT_REMOVED"
        assert "alpha_critic is no longer in this council" in bounce_post["message"]

        # B. post_board body regex mention without mentions list
        bounce_post_body = await r_alpha.engine.post_board(
            session_id="council_alpha",
            seat_id="alpha_arch",
            message="Checking if @alpha_critic agrees with plan",
            mentions=[],
        )
        assert bounce_post_body["status"] == "error"
        assert bounce_post_body["code"] == "SEAT_REMOVED"
        assert "alpha_critic is no longer in this council" in bounce_post_body["message"]

        # C. whisper to removed seat
        bounce_whisper = await r_alpha.engine.whisper(
            session_id="council_alpha",
            seat_id="alpha_arch",
            to_seats=["alpha_critic"],
            message="Private query to removed seat",
        )
        assert bounce_whisper["status"] == "error"
        assert bounce_whisper["code"] == "SEAT_REMOVED"
        assert "alpha_critic is no longer in this council" in bounce_whisper["message"]

        # 5. Unanimous Closing Ticket in Council Alpha
        # Active seats in Council Alpha: alpha_arch, alpha_dev, alpha_sec (3 active; alpha_critic is REMOVED!)
        # Step 1: alpha_arch initiates legacy closing window (direct internal handler for pre-v2.4 compatibility)
        sig1 = await r_alpha.engine._handle_objective_complete(
            session_id="council_alpha",
            seat_id="alpha_arch",
            summary="Payment gateway MVP implemented with atomic settlement",
            artifact_paths=["/shared/gateway.py"],
            wave_id=r_alpha.engine._current_wave_ids.get("council_alpha", 0),
        )
        assert sig1["status"] == "success"
        sess_alpha = await r_alpha.storage.get_session("council_alpha")
        assert sess_alpha.status == "CLOSING_WINDOW"
        assert getattr(sess_alpha, "closing_initiator_seat_id", None) == "alpha_arch"

        cw_state = r_alpha.engine._closing_states.get("council_alpha")
        assert cw_state is not None
        # Crucial invariant: removed seat must NOT be pending consensus!
        assert "alpha_critic" not in cw_state.pending_seat_ids
        assert "alpha_dev" in cw_state.pending_seat_ids
        assert "alpha_sec" in cw_state.pending_seat_ids
        assert cw_state.agreed_seat_ids == {"alpha_arch"}

        # Step 2: alpha_dev concurs -> 2 of 3 agreed, still in CLOSING_WINDOW
        sig2 = await r_alpha.engine.signal_coordinator(
            session_id="council_alpha",
            seat_id="alpha_dev",
            signal_type="AGREE_TO_CLOSE",
            summary="Dev concurred: test suite passes",
        )
        assert sig2["status"] == "success"
        assert "2/3" in sig2["message"]
        sess_alpha_mid = await r_alpha.storage.get_session("council_alpha")
        assert sess_alpha_mid.status == "CLOSING_WINDOW"
        assert len(handoffs) == 0

        # Step 3: alpha_sec concurs -> 3 of 3 agreed! Unanimous consensus!
        sig3 = await r_alpha.engine.signal_coordinator(
            session_id="council_alpha",
            seat_id="alpha_sec",
            signal_type="AGREE_TO_CLOSE",
            summary="Security auditor concurred: 0 critical vulnerabilities found",
        )
        assert sig3["status"] == "success"

        # Because auto_close_on_handoff=True, session is COMPLETED and handoff callback fired
        sess_alpha_final = await r_alpha.storage.get_session("council_alpha")
        assert sess_alpha_final.status == "COMPLETED"
        assert len(handoffs) == 1
        assert handoffs[0][0] == "council_alpha"
        assert handoffs[0][1]["initiator_seat_id"] == "alpha_arch"
        assert handoffs[0][1]["status"] == "COMPLETED"

        # 6. Council Beta isolation check
        sess_beta = await r_beta.storage.get_session("council_beta")
        assert sess_beta.status != "COMPLETED"
        assert sess_beta.status in ("CREATED", "RUNNING", "PAUSED")

        await mgr.shutdown_all()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.anyio
async def test_micro_batch_coalescing_window_rapid_concurrent_posts(
    tmp_path: Path,
):
    """Verify micro-batch coalescing window aggregates rapid concurrent posts,
    prevents wake storms, deduplicates seats, and drops removed seats before wave flush.
    """
    db_path = tmp_path / "coalesce.db"
    storage = AsyncStorage(str(db_path), session_id="sess_coalesce")
    await storage.init_db()

    await storage.create_session(
        "sess_coalesce", "Coalesce Test", "Debounce test", budget_limit_usd=10.0
    )
    for sid in ["seat_a", "seat_b", "seat_c", "seat_d"]:
        await storage.upsert_seat(
            SeatRecord(sid, "sess_coalesce", f"Seat {sid}", "mock", "m1", "Role")
        )

    waves_executed: List[tuple[str, List[str]]] = []

    class InstrumentedEngine(CouncilEngine):
        async def _execute_wave(self, session_id: str, seat_ids: List[str]):
            waves_executed.append((session_id, list(seat_ids)))
            for sid in seat_ids:
                await self._update_seat_state(sid, "PARKED", session_id)

    engine = InstrumentedEngine(
        workspace_dir=tmp_path,
        storage=storage,
        debounce_ms=200.0,
    )
    # Start session and let initial blind opening wave complete
    await engine.start_session("sess_coalesce")
    await asyncio.sleep(0.05)
    # 1 blind opening wave executed initially
    assert len(waves_executed) == 1
    waves_executed.clear()

    # With the quiet-room watchdog fix, Tick-0 parking all seats with 0 pending wakes
    # cleanly transitions the session to QUIET_PARKED. Resume to RUNNING before testing
    # raw queue_seat_wake() micro-batch coalescing.
    sess_after_open = await storage.get_session("sess_coalesce")
    assert sess_after_open is not None and sess_after_open.status == "QUIET_PARKED"
    await storage.update_session_status("RUNNING", session_id="sess_coalesce")

    # Rapid concurrent wakes over 100ms
    engine.queue_seat_wake("sess_coalesce", ["seat_a"])
    await asyncio.sleep(0.03)
    engine.queue_seat_wake("sess_coalesce", ["seat_b"])
    await asyncio.sleep(0.03)
    # Duplicate wake of seat_a + new wake of seat_c
    engine.queue_seat_wake("sess_coalesce", ["seat_c", "seat_a"])
    await asyncio.sleep(0.03)
    engine.queue_seat_wake("sess_coalesce", ["seat_d"])

    # At this point (~90ms), debounce_ms=200ms has not expired because timer was reset on each wake!
    assert len(waves_executed) == 0
    assert engine._coalesce_queues["sess_coalesce"] == {
        "seat_a",
        "seat_b",
        "seat_c",
        "seat_d",
    }

    # Hot-remove seat_d before debounce timer fires
    engine.mark_seat_removed("sess_coalesce", "seat_d")
    assert "seat_d" not in engine._coalesce_queues["sess_coalesce"]

    # Now wait for debounce window to expire and wave to flush
    await asyncio.sleep(0.30)

    # Exactly 1 consolidated wave executed!
    assert len(waves_executed) == 1
    woken_seats = set(waves_executed[0][1])
    assert woken_seats == {"seat_a", "seat_b", "seat_c"}
    assert "seat_d" not in woken_seats
    assert len(engine._coalesce_queues.get("sess_coalesce", set())) == 0


@pytest.mark.anyio
async def test_dynamic_ipc_socket_concurrent_register_unregister_under_load():
    """Stress test dynamic IPC socket registration, concurrent client communication,
    mid-stream unregistration, and clean resource destruction under load.
    """
    tmp = tempfile.mkdtemp(prefix="cm_ipc_")
    tmp_path = Path(tmp)
    try:
        broker = IPCBroker("sess_stress", tmp_path)

        # 1. Concurrently register 12 seat sockets
        seat_ids = [f"seat_st_{i}" for i in range(12)]
        paths = await asyncio.gather(
            *(broker.register_seat_socket("sess_stress", sid) for sid in seat_ids)
        )
        for p in paths:
            assert Path(p).exists()
        assert len(broker._socket_servers) == 12

        # 2. Concurrently execute queries while unregistering half and registering new ones
        async def do_query(seat_id: str, path: str) -> bool:
            try:
                bridge = CouncilBridge(
                    socket_path=path, seat_id=seat_id, session_id="sess_stress"
                )
                res = await asyncio.to_thread(bridge.market.get_tickers)
                return len(res) > 0
            except Exception:
                return False

        # Fire queries on active sockets (0..5)
        query_tasks = [do_query(sid, p) for sid, p in zip(seat_ids[:6], paths[:6])]

        # Concurrently unregister sockets (6..11)
        unreg_tasks = [
            broker.unregister_seat_socket("sess_stress", sid) for sid in seat_ids[6:]
        ]

        # Concurrently register 4 new sockets (12..15)
        new_seats = [f"seat_st_{i}" for i in range(12, 16)]
        reg_tasks = [
            broker.register_seat_socket("sess_stress", sid) for sid in new_seats
        ]

        results = await asyncio.gather(*query_tasks, *unreg_tasks, *reg_tasks)

        # Query tasks (first 6) succeeded
        for q_res in results[:6]:
            assert q_res is True

        # Unregister tasks (next 6) returned True
        for u_res in results[6:12]:
            assert u_res is True
        for sid in seat_ids[6:]:
            sock = broker.run_dir / f"seat_{sid}.sock"
            assert not sock.exists()

        # Register tasks (last 4) returned valid paths
        for p in results[12:]:
            assert Path(p).exists()

        # 3. Clean close shuts down everything
        await broker.close()
        for sid in list(seat_ids[:6]) + new_seats:
            sock = broker.run_dir / f"seat_{sid}.sock"
            assert not sock.exists()
        assert len(broker._socket_servers) == 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.anyio
async def test_rolling_distillation_threshold_boundary(tmp_path: Path):
    """Verify context ceiling boundary calculations, prompt package token distillation trigger,
    and memory checkpoint compaction pruning.
    """
    # 1. Exact mathematical boundary verification
    max_tokens = 1000
    ceiling = 0.75

    assert check_context_ceiling(749, max_tokens, ceiling) is False
    assert check_context_ceiling(750, max_tokens, ceiling) is True
    assert check_context_ceiling(751, max_tokens, ceiling) is True

    # Custom ceiling ratios
    assert check_context_ceiling(499, 1000, 0.50) is False
    assert check_context_ceiling(500, 1000, 0.50) is True
    assert check_context_ceiling(899, 1000, 0.90) is False
    assert check_context_ceiling(900, 1000, 0.90) is True

    # 2. ContextBuilder integration with progressive token expansion
    # Use max_context_tokens=2000 so ceiling (75%) is 1500 tokens
    # ContextBuilder base tokens is ~541 tokens.
    cb = ContextBuilder(workspace_dir=tmp_path, max_context_tokens=2000)
    target_seat = SeatInfo(
        id="seat_distill",
        display_name="Distiller Seat",
        provider="mock",
        model_id="m1",
        role_brief="Mathematical verification",
    )
    all_seats = [target_seat]

    # Baseline with no events (Tick-0)
    pkg0 = cb.build_prompt_package(
        target_seat, all_seats, "Objective", events=[], wave_id=1
    )
    assert pkg0["needs_distillation"] is False
    assert pkg0["estimated_tokens"] < 1500

    # Add enough events to cross 1500 tokens (40 events * ~130 chars ~= 1300 tokens)
    events: List[Event] = []
    for i in range(1, 41):
        events.append(
            Event(
                seq_id=i,
                session_id="sess_distill",
                wave_id=i,
                seat_id="seat_distill",
                event_type="BOARD_POST",
                visibility="PUBLIC",
                payload={
                    "message": f"Step {i}: Verification of Lemma {i} complete. Findings recorded in /shared/proof_{i}.tex with detailed derivation steps."
                },
            )
        )

    pkg_heavy = cb.build_prompt_package(
        target_seat, all_seats, "Objective", events=events, wave_id=41
    )
    assert pkg_heavy["estimated_tokens"] >= 1500
    assert pkg_heavy["needs_distillation"] is True

    # 3. Apply rolling distillation checkpoint
    checkpoint_seq = 35
    checkpoint_text = (
        "### MEMORY CHECKPOINT at seq_35 ###\n"
        "- Lemmas 1-34 verified.\n"
        "- Invariants hold across all models.\n"
        "- Critical proof pointer: /shared/proof_34.tex"
    )
    target_seat.context_checkpoint_seq_id = checkpoint_seq
    target_seat.memory_checkpoint_text = checkpoint_text

    pkg_distilled = cb.build_prompt_package(
        target_seat, all_seats, "Objective", events=events, wave_id=41
    )
    history_content = pkg_distilled["messages"][0]["content"]

    # Verify older events (seq 1 to 34) are omitted
    assert "Step 1: Verification" not in history_content
    assert "Step 30: Verification" not in history_content
    assert "Step 34: Verification" not in history_content

    # Verify checkpoint is inserted
    assert (
        f"[ROLLING MEMORY CHECKPOINT authored at seq_{checkpoint_seq}]:"
        in history_content
    )
    assert checkpoint_text in history_content

    # Verify events from seq 35 onwards are retained
    assert "Step 35: Verification" in history_content
    assert "Step 40: Verification" in history_content

    # Verify token count dropped back below ceiling and needs_distillation is False
    assert pkg_distilled["estimated_tokens"] < 1500
    assert pkg_distilled["needs_distillation"] is False

    # 4. Boundary edge cases
    # Edge Case A: context_checkpoint_seq_id = 0 (even with text) does not prune
    target_seat.context_checkpoint_seq_id = 0
    pkg_seq0 = cb.build_prompt_package(
        target_seat, all_seats, "Objective", events=events, wave_id=41
    )
    assert "Step 1: Verification" in pkg_seq0["messages"][0]["content"]

    # Edge Case B: empty checkpoint text does not prune
    target_seat.context_checkpoint_seq_id = 35
    target_seat.memory_checkpoint_text = ""
    pkg_empty_txt = cb.build_prompt_package(
        target_seat, all_seats, "Objective", events=events, wave_id=41
    )
    assert "Step 1: Verification" in pkg_empty_txt["messages"][0]["content"]
