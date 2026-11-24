"""Integration tests for engine event loop, blind opening, and wake routing (orchestrator/engine.py)."""

import asyncio
from pathlib import Path
import pytest

from orchestrator.engine import CouncilEngine
from orchestrator.storage import SeatRecord, Storage


@pytest.mark.anyio
async def test_tick0_blind_opening(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_tick0", "Blind Opening Test", "Invent a new sport")

    storage.upsert_seat(SeatRecord("s1", "sess_tick0", "Seat1", "mock", "m1", "Strategist"))
    storage.upsert_seat(SeatRecord("s2", "sess_tick0", "Seat2", "mock", "m2", "Referee"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage, debounce_ms=50.0)

    # Start session triggers Tick-0 Blind Opening
    await engine.start_session("sess_tick0")
    await asyncio.sleep(0.3)

    events = storage.get_events("sess_tick0")
    assert len(events) >= 2

    # Verify both seats contributed thoughts/posts
    contributing_seats = {e.seat_id for e in events if e.seat_id}
    assert "s1" in contributing_seats
    assert "s2" in contributing_seats


@pytest.mark.anyio
async def test_routing_matrix_and_user_dm(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_routing", "Routing Matrix Test", "Debate economics")

    storage.upsert_seat(SeatRecord("seat_a", "sess_routing", "SeatA", "mock", "m1", "Debater 1"))
    storage.upsert_seat(SeatRecord("seat_b", "sess_routing", "SeatB", "mock", "m2", "Debater 2"))
    storage.upsert_seat(SeatRecord("seat_c", "sess_routing", "SeatC", "mock", "m3", "Debater 3"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage, debounce_ms=50.0)

    # 1. User DM: Observer -> seat_b
    await engine.send_user_dm("sess_routing", "seat_b", "Secret instructions for B")
    dm_event = [e for e in storage.get_events("sess_routing") if e.event_type == "USER_DM"][0]
    assert dm_event.visibility == "USER_DM"
    assert dm_event.target_seats == ["seat_b"]

    # 2. Observer broadcast directed to seat_a
    await engine.broadcast_observer_post("sess_routing", "Review paragraph 4", mentions=["seat_a"])
    obs_event = [e for e in storage.get_events("sess_routing") if e.event_type == "OBSERVER_POST"][0]
    assert obs_event.visibility == "PUBLIC"
    assert obs_event.target_seats == ["seat_a"]


@pytest.mark.anyio
async def test_watchdog_budget_and_quiet_room(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_watchdog", "Budget Test", "Testing budget", budget_limit_usd=1.0)
    storage.upsert_seat(SeatRecord("seat_1", "sess_watchdog", "Seat1", "mock", "m1", "Role"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage)

    # Simulate cost exceeding budget limit
    storage.record_cost("sess_watchdog", "seat_1", cost_usd=1.50)

    status = await engine.watchdog.evaluate("sess_watchdog", storage)
    assert status.is_budget_exceeded is True
    assert status.action_taken == "BUDGET_PAUSED"

    sess_after = storage.get_session("sess_watchdog")
    assert sess_after.status == "BUDGET_PAUSED"
