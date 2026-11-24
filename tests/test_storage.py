"""Tests for orchestrator/storage.py — WAL SQLite schema, events, visibility, costs, and time-travel forking."""

import os
import json
import pytest
from pathlib import Path
from orchestrator.storage import (
    Storage,
    AsyncStorage,
    SessionRecord,
    SeatRecord,
    EventRecord,
    IPCAuditRecord,
    fork_session,
)

def test_storage_init_and_schema(temp_workspace):
    """Test SQLite initialization with WAL mode, foreign keys, and complete schema."""
    db_path = temp_workspace / "council.db"
    storage = Storage(str(db_path), session_id="sess_test_1")
    storage.init_db()

    conn = storage.get_connection()
    try:
        # Check WAL mode
        journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert journal_mode.lower() == "wal"

        # Check foreign keys
        fk = conn.execute("PRAGMA foreign_keys;").fetchone()[0]
        assert fk == 1

        # Check tables exist
        tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()]
        assert "sessions" in tables
        assert "seats" in tables
        assert "events" in tables
        assert "ipc_audit_log" in tables

        # Check indices exist
        indices = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index';").fetchall()]
        assert any("idx_events_session_seq" in idx for idx in indices)
        assert any("idx_events_visibility" in idx for idx in indices)
        assert any("idx_ipc_session" in idx for idx in indices)
    finally:
        conn.close()

def test_session_lifecycle_and_costs(temp_workspace):
    """Test session creation, update, cost tracking, and budget enforcement."""
    db_path = temp_workspace / "council.db"
    storage = Storage(str(db_path), session_id="sess_cost_test")
    storage.init_db()

    # Create session
    session = storage.create_session(
        id="sess_cost_test",
        title="Cost Test Arena",
        objective="Verify accounting",
        budget_limit_usd=5.0,
        config={"debounce_ms": 1500, "max_tool_steps": 8},
    )
    assert session.id == "sess_cost_test"
    assert session.status == "PAUSED"
    assert session.budget_limit_usd == 5.0
    assert session.total_cost_usd == 0.0

    # Upsert seats
    seat1 = storage.upsert_seat(
        SeatRecord(
            id="seat_1",
            session_id="sess_cost_test",
            display_name="Claude-Opus",
            provider="anthropic",
            model_id="claude-3-opus-20240229",
            role_brief="Lead Architect",
        )
    )
    assert seat1.id == "seat_1"
    assert seat1.state == "PARKED"

    # Record costs
    storage.record_cost(seat_id="seat_1", cost_usd=0.045)
    storage.record_cost(seat_id="seat_1", cost_usd=0.015)

    summary = storage.get_cost_summary()
    assert pytest.approx(summary["total_cost_usd"], 0.0001) == 0.060
    assert pytest.approx(summary["seats"]["seat_1"], 0.0001) == 0.060
    assert summary["is_budget_exceeded"] is False

    # Update session status
    updated_session = storage.update_session(status="RUNNING")
    assert updated_session.status == "RUNNING"

def test_visibility_filtering(temp_workspace):
    """Test strict visibility projection: PUBLIC, PRIVATE, WHISPER, and USER_DM."""
    db_path = temp_workspace / "council.db"
    storage = Storage(str(db_path), session_id="sess_vis_test")
    storage.init_db()

    storage.create_session(
        id="sess_vis_test",
        title="Visibility Arena",
        objective="Test visibility guarantees",
    )
    storage.upsert_seat(SeatRecord("seat_1", "sess_vis_test", "Seat 1", "anthropic", "claude-3", "Role 1"))
    storage.upsert_seat(SeatRecord("seat_2", "sess_vis_test", "Seat 2", "openai", "gpt-4", "Role 2"))
    storage.upsert_seat(SeatRecord("seat_3", "sess_vis_test", "Seat 3", "google", "gemini-1.5", "Role 3"))

    # 1. Public Board Post
    storage.log_event(
        wave_id=1,
        seat_id="seat_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        payload={"message": "Hello council"},
    )

    # 2. Private Thought (seat_1)
    storage.log_event(
        wave_id=1,
        seat_id="seat_1",
        event_type="THOUGHT",
        visibility="PRIVATE",
        payload={"thought": "Secret plan of seat_1"},
    )

    # 3. Whisper (seat_1 -> seat_2)
    storage.log_event(
        wave_id=1,
        seat_id="seat_1",
        event_type="WHISPER",
        visibility="WHISPER",
        target_seats=["seat_2"],
        payload={"message": "Secret between 1 and 2"},
    )

    # 4. Off-board User DM (Observer -> seat_3)
    storage.log_event(
        wave_id=2,
        seat_id=None,
        event_type="USER_DM",
        visibility="USER_DM",
        target_seats=["seat_3"],
        payload={"dm": "Observer secret tip to seat_3"},
    )

    # Observer perspective (all visible)
    observer_events = storage.get_visible_events(seat_id=None)
    assert len(observer_events) == 4

    # Seat 1 perspective: Sees Public, Seat 1 Thought, Whisper sent by Seat 1. Should NOT see User DM to Seat 3.
    seat1_events = storage.get_visible_events(seat_id="seat_1")
    types_1 = [e.event_type for e in seat1_events]
    assert "BOARD_POST" in types_1
    assert "THOUGHT" in types_1
    assert "WHISPER" in types_1
    assert "USER_DM" not in types_1
    assert len(seat1_events) == 3

    # Seat 2 perspective: Sees Public, Whisper received from Seat 1. Should NOT see Seat 1 Thought, nor User DM.
    seat2_events = storage.get_visible_events(seat_id="seat_2")
    types_2 = [e.event_type for e in seat2_events]
    assert "BOARD_POST" in types_2
    assert "WHISPER" in types_2
    assert "THOUGHT" not in types_2
    assert "USER_DM" not in types_2
    assert len(seat2_events) == 2

    # Seat 3 perspective: Sees Public, User DM to Seat 3. Should NOT see Seat 1 Thought, nor Whisper.
    seat3_events = storage.get_visible_events(seat_id="seat_3")
    types_3 = [e.event_type for e in seat3_events]
    assert "BOARD_POST" in types_3
    assert "USER_DM" in types_3
    assert "THOUGHT" not in types_3
    assert "WHISPER" not in types_3
    assert len(seat3_events) == 2

def test_time_travel_fork(temp_workspace):
    """Test exact time-travel forking at target_seq_id."""
    parent_ws = temp_workspace / "sess_parent"
    parent_ws.mkdir(parents=True, exist_ok=True)
    (parent_ws / "shared").mkdir(exist_ok=True)
    (parent_ws / "private" / "seat_1").mkdir(parents=True, exist_ok=True)
    (parent_ws / "private" / "seat_2").mkdir(parents=True, exist_ok=True)

    db_path = parent_ws / "council.db"
    storage = Storage(str(db_path), session_id="sess_parent")
    storage.init_db()

    storage.create_session(
        id="sess_parent",
        title="Parent Timeline",
        objective="Cloning test",
        status="RUNNING",
    )
    storage.upsert_seat(SeatRecord("seat_1", "sess_parent", "Seat 1", "anthropic", "claude-3", "Lead"))
    storage.upsert_seat(SeatRecord("seat_2", "sess_parent", "Seat 2", "openai", "gpt-4", "Analyst"))

    # Sequence of 5 events
    e1 = storage.log_event(wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"text": "Step 1"})
    e2 = storage.log_event(wave_id=1, seat_id="seat_2", event_type="BOARD_POST", visibility="PUBLIC", payload={"text": "Step 2"})
    e3 = storage.log_event(wave_id=2, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"text": "Step 3 (Checkpoint)"})
    e4 = storage.log_event(wave_id=2, seat_id="seat_2", event_type="BOARD_POST", visibility="PUBLIC", payload={"text": "Step 4 (Divergent)"})
    e5 = storage.log_event(wave_id=3, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"text": "Step 5 (Future)"})

    assert e3.seq_id == 3

    # Fork session at seq_id = 3
    new_sess_id = storage.fork_session(
        session_id="sess_parent",
        target_seq_id=3,
        new_session_id="sess_forked",
        new_title="Forked Divergence",
        base_workspace_dir=temp_workspace,
    )

    assert new_sess_id == "sess_forked"
    forked_ws = temp_workspace / "sess_forked"
    assert forked_ws.exists()

    forked_storage = Storage(str(forked_ws / "council.db"), session_id="sess_forked")
    forked_sess = forked_storage.get_session("sess_forked")
    assert forked_sess.id == "sess_forked"
    assert forked_sess.parent_session_id == "sess_parent"
    assert forked_sess.forked_from_seq_id == 3
    assert forked_sess.status == "PAUSED"

    # Forked session should only have events up to seq_id <= 3
    forked_events = forked_storage.get_events()
    assert len(forked_events) == 3
    assert [e.payload["text"] for e in forked_events] == ["Step 1", "Step 2", "Step 3 (Checkpoint)"]

    # Parent session should still have all 5 events intact
    parent_events = storage.get_events()
    assert len(parent_events) == 5

@pytest.mark.anyio
async def test_async_storage_operations(temp_workspace):
    """Test AsyncStorage asynchronous methods."""
    db_path = temp_workspace / "council.db"
    async_store = AsyncStorage(str(db_path), session_id="sess_async")
    await async_store.init_db()

    sess = await async_store.create_session("sess_async", "Async Title", "Async Objective")
    assert sess.id == "sess_async"

    seat = await async_store.upsert_seat(
        SeatRecord("seat_1", "sess_async", "Worker 1", "local", "llama-3", "Async Worker")
    )
    assert seat.id == "seat_1"

    ev = await async_store.log_event(
        wave_id=1,
        seat_id="seat_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        payload={"async": True},
        cost_usd=0.002,
    )
    assert ev.seq_id == 1

    events = await async_store.get_visible_events(seat_id="seat_1")
    assert len(events) == 1
    assert events[0].payload["async"] is True
