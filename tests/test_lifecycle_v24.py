"""Sovereign AI Council v2.4 — Natural Non-Voting Lifecycle & Checkpoint Tests."""

from __future__ import annotations

import json
import sqlite3
import tempfile
from pathlib import Path

import httpx
import pytest

from orchestrator.coordinator import ControlPlaneCoordinator
from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger
from orchestrator.main import app
from orchestrator.manager import CouncilManager
from orchestrator.providers import MockAdapter
from orchestrator.storage import (
    AsyncStorage,
    Storage,
    validate_lifecycle_config,
)


def _sample_seats():
    return [
        {
            "id": "seat_a",
            "display_name": "Architect",
            "provider": "mock",
            "model_id": "mock-model",
            "role_brief": "Design clean systems and verify assumptions.",
        },
        {
            "id": "seat_b",
            "display_name": "Auditor",
            "provider": "mock",
            "model_id": "mock-model",
            "role_brief": "Challenge weak claims with reproducible checks.",
        },
    ]


def test_validate_lifecycle_config_zero_defaults():
    with pytest.raises(ValueError, match="lifecycle_mode is required"):
        validate_lifecycle_config(None, require_mode=True)

    with pytest.raises(ValueError, match="Invalid lifecycle_mode"):
        validate_lifecycle_config("infinite", require_mode=True)

    with pytest.raises(ValueError, match="requires at least one explicit cap"):
        validate_lifecycle_config("bounded", require_mode=True)

    assert validate_lifecycle_config("mission")["lifecycle_mode"] == "mission"
    assert validate_lifecycle_config("continuous", max_waves_per_cycle=4, cycle_budget_usd=2.5) == {
        "lifecycle_mode": "continuous",
        "max_waves": None,
        "max_waves_per_cycle": 4,
        "cycle_budget_usd": 2.5,
    }
    assert validate_lifecycle_config("bounded", max_waves=6)["max_waves"] == 6


@pytest.mark.anyio
async def test_creation_paths_require_explicit_lifecycle_mode():
    with tempfile.TemporaryDirectory() as tmp:
        mgr = CouncilManager(workspaces_dir=Path(tmp))
        try:
            with pytest.raises(ValueError, match="lifecycle_mode is required"):
                await mgr.create_council(
                    name="No Mode",
                    objective="Should fail without mode.",
                    seats=_sample_seats(),
                )
            with pytest.raises(ValueError, match="requires at least one explicit cap"):
                await mgr.create_council(
                    name="Uncapped Bounded",
                    objective="Should fail without caps.",
                    seats=_sample_seats(),
                    lifecycle_mode="bounded",
                )
        finally:
            await mgr.shutdown_all()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8090") as client:
        r_sess = await client.post("/api/sessions", json={
            "title": "Missing Mode API",
            "objective": "Verify HTTP 400 without lifecycle_mode.",
            "seats": _sample_seats(),
        })
        assert r_sess.status_code == 400

        r_arena = await client.post("/api/arenas/game_forge/launch", json={})
        assert r_arena.status_code == 400

        r_bounded = await client.post("/api/arenas/debate_strategy/launch", json={"lifecycle_mode": "bounded"})
        assert r_bounded.status_code == 400


def test_legacy_db_migration_keeps_lifecycle_mode_null():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "legacy.db"
        conn = sqlite3.connect(str(db_path))
        conn.execute("""
            CREATE TABLE sessions (
                id TEXT PRIMARY KEY,
                parent_session_id TEXT,
                forked_from_seq_id INTEGER,
                title TEXT NOT NULL,
                objective TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PAUSED',
                config_json TEXT NOT NULL,
                budget_limit_usd REAL NOT NULL DEFAULT 10.0,
                total_cost_usd REAL NOT NULL DEFAULT 0.0,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            )
        """)
        conn.execute("""
            INSERT INTO sessions (id, title, objective, status, config_json, budget_limit_usd, total_cost_usd)
            VALUES ('legacy_1', 'Old Council', 'Legacy task', 'QUIET_PARKED', '{}', 10.0, 0.25)
        """)
        conn.commit()
        conn.close()

        storage = Storage(db_path)
        storage.init_db()
        sess = storage.get_session("legacy_1")
        assert sess is not None
        assert sess.lifecycle_mode is None  # Never silently coerced!


@pytest.mark.anyio
async def test_milestone_ready_tags_git_and_never_pauses_or_closes():
    with tempfile.TemporaryDirectory() as tmp:
        ws = Path(tmp)
        shared = ws / "shared"
        shared.mkdir(parents=True)
        ledger = GitLedger(shared)
        (shared / "notes.md").write_text("# v0.1\n", encoding="utf-8")
        ledger.auto_commit(seat_id="seat_a", message="Initial v0.1")

        storage = AsyncStorage(ws / "council.db")
        await storage.init_db()
        await storage.create_session(
            id="s_mile",
            title="Continuous Lab",
            objective="Ongoing research.",
            lifecycle_mode="continuous",
            status="RUNNING",
        )
        for s in _sample_seats():
            await storage.upsert_seat(
                s["id"],
                display_name=s["display_name"],
                provider="mock",
                model_id="mock-model",
                role_brief=s["role_brief"],
                session_id="s_mile",
            )

        broadcasts = []
        engine = CouncilEngine(
            storage=storage,
            workspace_dir=ws,
            git_ledger=ledger,
            event_broadcaster=lambda msg: broadcasts.append(msg),
        )
        res = await engine.signal_coordinator(
            session_id="s_mile",
            seat_id="seat_a",
            signal_type="MILESTONE_READY",
            label="v0.1-alpha",
            summary="First checkpoint ready.",
            artifact_paths=["/workspace/shared/notes.md"],
            wave_id=1,
        )
        assert res["status"] == "success"
        assert res["signal_type"] == "MILESTONE_READY"
        assert res["git_tag"] and res["git_tag"].startswith("milestone/v0.1-alpha-")
        assert res["end_turn"] is False
        sess = await storage.get_session("s_mile")
        assert sess.status == "RUNNING"
        assert any(b.get("type") == "MILESTONE_CARD" for b in broadcasts)

        # Legacy OBJECTIVE_COMPLETE in continuous mode maps cleanly to non-blocking MILESTONE_READY
        leg = await engine.signal_coordinator(
            session_id="s_mile",
            seat_id="seat_b",
            signal_type="OBJECTIVE_COMPLETE",
            summary="Legacy signal test.",
            wave_id=2,
        )
        assert leg["status"] == "success"
        assert leg["signal_type"] == "MILESTONE_READY"
        assert leg["deprecated_signal"] == "OBJECTIVE_COMPLETE"
        sess_after = await storage.get_session("s_mile")
        assert sess_after.status == "RUNNING"


@pytest.mark.anyio
async def test_continuous_cycle_cap_and_bounded_synthesis_handoff():
    with tempfile.TemporaryDirectory() as tmp:
        mgr = CouncilManager(workspaces_dir=Path(tmp))
        try:
            # 1. Continuous mode with max_waves_per_cycle parks cleanly at QUIET_PARKED (never closes!)
            rt_cont = await mgr.create_council(
                name="Trading Desk",
                objective="Monitor markets and post periodic briefs.",
                seats=_sample_seats(),
                lifecycle_mode="continuous",
                max_waves_per_cycle=2,
                start_immediately=True,
            )
            rt_cont.engine._current_wave_ids[rt_cont.session_id] = 2
            await rt_cont.engine._run_watchdog(rt_cont.session_id)
            s_cont = await rt_cont.storage.get_session(rt_cont.session_id)
            assert s_cont.status == "QUIET_PARKED"

            # Waking resets cycle_start_wave so next cycle gets fresh 2 waves
            await rt_cont.engine.start_session(rt_cont.session_id)
            s_woken = await rt_cont.storage.get_session(rt_cont.session_id)
            assert s_woken.cycle_start_wave == 2

            # On-demand handoff card generation works without closing
            card = await mgr.generate_handoff_now(rt_cont.session_id, mark_awaiting_review=False)
            assert card["session_id"] == rt_cont.session_id

            # 2. Bounded mode transitions to AWAITING_REVIEW on max_waves and invokes handoff callback
            handoff_calls = []
            rt_bnd = await mgr.create_council(
                name="Strategy Debate",
                objective="Compare options and synthesize trade-offs.",
                seats=_sample_seats(),
                lifecycle_mode="bounded",
                max_waves=3,
                start_immediately=True,
            )
            rt_bnd.engine.handoff_callback = lambda sid, data: handoff_calls.append((sid, data))
            rt_bnd.engine._current_wave_ids[rt_bnd.session_id] = 3
            await rt_bnd.engine._run_watchdog(rt_bnd.session_id)
            s_bnd = await rt_bnd.storage.get_session(rt_bnd.session_id)
            assert s_bnd.status == "AWAITING_REVIEW"
            assert len(handoff_calls) == 1
            assert handoff_calls[0][1]["reason"] == "bounded_cap_reached"
        finally:
            await mgr.shutdown_all()


@pytest.mark.anyio
async def test_coordinator_create_council_forwards_lifecycle_and_arenas_have_no_defaults():
    # Every starter arena must omit static lifecycle_mode defaults
    arenas_dir = Path(__file__).resolve().parent.parent / "arenas"
    for fp in sorted(arenas_dir.glob("*.json")):
        data = json.loads(fp.read_text(encoding="utf-8"))
        assert "lifecycle_mode" not in data, f"{fp.name} should not hardcode lifecycle_mode"

    with tempfile.TemporaryDirectory() as tmp:
        mgr = CouncilManager(workspaces_dir=Path(tmp))
        try:
            coord = ControlPlaneCoordinator(manager=mgr, provider_name="mock", model_id="mock-model")
            res = await coord.create_council(
                name="Bounded Review",
                objective="Explore architectures and compare trade-offs with benchmarks.",
                seats=_sample_seats(),
                lifecycle_mode="bounded",
                max_waves=5,
                cycle_budget_usd=3.0,
            )
            assert res["status"] == "created"
            assert res["lifecycle_mode"] == "bounded"
            assert res["max_waves"] == 5
            rt = mgr.get_council(res["session_id"])
            sess = await rt.storage.get_session(res["session_id"])
            assert sess.lifecycle_mode == "bounded"
            assert sess.max_waves == 5
            assert sess.cycle_budget_usd == 3.0
        finally:
            await mgr.shutdown_all()
