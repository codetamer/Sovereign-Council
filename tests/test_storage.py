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
    CoordinatorMessageRecord,
    CoordinatorMessage,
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


def test_storage_v2_1_schema_migration(temp_workspace):
    """Test automatic migration from v2.0 schema without new columns to v2.1."""
    import sqlite3
    db_path = temp_workspace / "council_legacy.db"

    # 1. Create a legacy database manually with v2.0 schema
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            """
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
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE seats (
                id TEXT NOT NULL,
                session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
                display_name TEXT NOT NULL,
                provider TEXT NOT NULL,
                model_id TEXT NOT NULL,
                role_brief TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'PARKED',
                last_seen_seq_id INTEGER NOT NULL DEFAULT 0,
                context_checkpoint_seq_id INTEGER NOT NULL DEFAULT 0,
                memory_checkpoint_text TEXT,
                total_cost_usd REAL NOT NULL DEFAULT 0.0,
                config_json TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY (session_id, id)
            );
            """
        )
        conn.execute(
            """
            INSERT INTO sessions (id, title, objective, config_json)
            VALUES ('sess_legacy', 'Legacy Arena', 'Migrate Me', '{}');
            """
        )
        conn.execute(
            """
            INSERT INTO seats (id, session_id, display_name, provider, model_id, role_brief)
            VALUES ('seat_leg_1', 'sess_legacy', 'Legacy Seat', 'mock', 'm1', 'Pioneer');
            """
        )
        conn.commit()

    # 2. Open via Storage (triggers init_db and _run_migrations)
    storage = Storage(str(db_path), session_id="sess_legacy")

    # 3. Verify columns exist in sessions
    with storage.get_connection() as conn:
        s_cols = {row[1] for row in conn.execute("PRAGMA table_info(sessions);").fetchall()}
        assert "auto_close_on_handoff" in s_cols
        assert "closing_initiator_seat_id" in s_cols

        st_cols = {row[1] for row in conn.execute("PRAGMA table_info(seats);").fetchall()}
        assert "status" in st_cols
        assert "joined_at_seq_id" in st_cols
        assert "removed_at_seq_id" in st_cols

        # Check coordinator_messages table exists
        tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()]
        assert "coordinator_messages" in tables

    # 4. Verify existing record survived and got sensible defaults
    sess = storage.get_session("sess_legacy")
    assert sess is not None
    assert sess.title == "Legacy Arena"
    assert sess.auto_close_on_handoff == 0
    assert sess.closing_initiator_seat_id is None

    seat = storage.get_seat("seat_leg_1", "sess_legacy")
    assert seat is not None
    assert seat.display_name == "Legacy Seat"
    assert seat.status == "ACTIVE"
    assert seat.joined_at_seq_id == 0
    assert seat.removed_at_seq_id is None


def test_coordinator_messages_crud(temp_workspace):
    """Test recording and retrieving coordinator messages."""
    db_path = temp_workspace / "council_coord.db"
    storage = Storage(str(db_path), session_id="sess_cm_1")

    # 1. Record coordinator message
    msg1 = storage.record_coordinator_message(
        role="coordinator",
        content="Welcome to the council",
        active_session_id="sess_cm_1",
        tool_calls=[{"name": "inspect", "args": {}}],
        cost_usd=0.015,
    )
    assert msg1.id is not None
    assert msg1.role == "coordinator"
    assert msg1.content == "Welcome to the council"
    assert len(msg1.tool_calls) == 1
    assert msg1.tool_calls[0]["name"] == "inspect"
    assert pytest.approx(msg1.cost_usd, 0.0001) == 0.015

    # 2. Record another message with session_id default
    msg2 = storage.record_coordinator_message(
        role="assistant",
        content="Synthesized consensus reached.",
    )
    assert msg2.id == msg1.id + 1
    assert msg2.active_session_id == "sess_cm_1"

    # 3. Retrieve by ID
    fetched = storage.get_coordinator_message(msg1.id)
    assert fetched is not None
    assert fetched.content == "Welcome to the council"

    # 4. Retrieve list filtered by session
    msgs = storage.get_coordinator_messages(active_session_id="sess_cm_1")
    assert len(msgs) == 2

    # 5. Retrieve with cursor since_id
    msgs_since = storage.get_coordinator_messages(since_id=msg1.id)
    assert len(msgs_since) == 1
    assert msgs_since[0].id == msg2.id


def test_session_status_transitions_v2_1(temp_workspace):
    """Test transitions to CLOSING_WINDOW, AWAITING_REVIEW, COMPLETED, TERMINATED, and closing_initiator."""
    db_path = temp_workspace / "council_status.db"
    storage = Storage(str(db_path), session_id="sess_stat")

    sess = storage.create_session(
        id="sess_stat",
        title="Status Arena",
        objective="Verify state machine",
        auto_close_on_handoff=1,
    )
    assert sess.status == "PAUSED"
    assert sess.auto_close_on_handoff == 1

    # Transition to CLOSING_WINDOW with initiator seat
    storage.upsert_seat(SeatRecord("seat_lead", "sess_stat", "Leader", "mock", "m1", "Lead"))
    s_closing = storage.set_closing_window(closing_initiator_seat_id="seat_lead")
    assert s_closing.status == "CLOSING_WINDOW"
    assert s_closing.closing_initiator_seat_id == "seat_lead"

    # Transition to AWAITING_REVIEW
    s_review = storage.set_awaiting_review()
    assert s_review.status == "AWAITING_REVIEW"
    assert s_review.closing_initiator_seat_id == "seat_lead"

    # Transition to COMPLETED
    s_done = storage.set_completed()
    assert s_done.status == "COMPLETED"

    # Transition to TERMINATED
    s_term = storage.set_terminated()
    assert s_term.status == "TERMINATED"


def test_hot_add_and_soft_remove_seat(temp_workspace):
    """Test hot-adding seats and soft-removing them with query filters."""
    db_path = temp_workspace / "council_seats.db"
    storage = Storage(str(db_path), session_id="sess_seats")
    storage.create_session(id="sess_seats", title="Hot Seat Arena", objective="Dynamic Seats")

    # Initial event to advance sequence
    storage.log_event(wave_id=1, event_type="SYSTEM_NOTE", payload={"init": True})
    storage.log_event(wave_id=1, event_type="SYSTEM_NOTE", payload={"tick": 1})
    assert storage.get_latest_seq_id() == 2

    # 1. Hot add seat_alpha at seq_id 2
    seat_a = storage.add_seat_record(
        seat="seat_alpha",
        display_name="Alpha",
        provider="anthropic",
        model_id="claude-3-5-sonnet",
        role_brief="Architect",
    )
    assert seat_a.id == "seat_alpha"
    assert seat_a.status == "ACTIVE"
    assert seat_a.joined_at_seq_id == 2
    assert seat_a.removed_at_seq_id is None

    # 2. Hot add seat_beta via SeatRecord
    seat_b_rec = SeatRecord(
        id="seat_beta",
        session_id="sess_seats",
        display_name="Beta",
        provider="openai",
        model_id="gpt-4o",
        role_brief="Coder",
    )
    seat_b = storage.add_seat_record(seat_b_rec)
    assert seat_b.id == "seat_beta"
    assert seat_b.status == "ACTIVE"
    assert seat_b.joined_at_seq_id == 2

    # 3. Soft remove seat_alpha after an event
    storage.log_event(wave_id=2, event_type="BOARD_POST", payload={"text": "Hello"})
    curr_seq = storage.get_latest_seq_id()
    assert curr_seq == 3

    rem_seat = storage.soft_remove_seat("seat_alpha")
    assert rem_seat is not None
    assert rem_seat.status == "REMOVED"
    assert rem_seat.removed_at_seq_id == 3
    assert rem_seat.state == "PARKED"

    # 4. Query filters: list_seats vs active_only vs get_active_seats
    all_seats = storage.list_seats()
    assert len(all_seats) == 2  # Both alpha (REMOVED) and beta (ACTIVE) are preserved

    active_seats = storage.list_seats(active_only=True)
    assert len(active_seats) == 1
    assert active_seats[0].id == "seat_beta"

    active_direct = storage.get_active_seats()
    assert len(active_direct) == 1
    assert active_direct[0].id == "seat_beta"

    # get_seat active_only filter
    assert storage.get_seat("seat_alpha", active_only=True) is None
    assert storage.get_seat("seat_alpha", active_only=False) is not None
    assert storage.get_seat("seat_beta", active_only=True) is not None


def test_time_travel_fork_v2_1(temp_workspace):
    """Test time-travel fork preserving v2.1 columns and seat histories."""
    parent_ws = temp_workspace / "sess_tt_parent"
    parent_ws.mkdir(parents=True, exist_ok=True)
    (parent_ws / "shared").mkdir(exist_ok=True)
    (parent_ws / "private" / "seat_lead").mkdir(parents=True, exist_ok=True)

    db_path = parent_ws / "council.db"
    storage = Storage(str(db_path), session_id="sess_tt_parent")
    storage.create_session(
        id="sess_tt_parent",
        title="Parent Timeline v2.1",
        objective="Forking v2.1 test",
        auto_close_on_handoff=1,
    )

    # Initial seats
    storage.upsert_seat(SeatRecord("seat_lead", "sess_tt_parent", "Leader", "anthropic", "claude-3", "Lead"))
    storage.log_event(wave_id=1, seat_id="seat_lead", event_type="BOARD_POST", payload={"text": "Event 1"})

    # Seat 2 hot-added at seq 1
    storage.add_seat_record(
        seat="seat_helper",
        session_id="sess_tt_parent",
        display_name="Helper",
        provider="mock",
        model_id="m1",
        role_brief="Helper",
        joined_at_seq_id=1,
    )
    storage.log_event(wave_id=1, seat_id="seat_helper", event_type="BOARD_POST", payload={"text": "Event 2"})
    # Target fork point will be seq 2

    # Later event and soft-remove after seq 2
    storage.log_event(wave_id=2, seat_id="seat_lead", event_type="BOARD_POST", payload={"text": "Event 3"})
    storage.soft_remove_seat("seat_helper", removed_at_seq_id=3)

    # Seat 3 joined at seq 4 (future relative to fork point)
    storage.log_event(wave_id=3, seat_id="seat_lead", event_type="BOARD_POST", payload={"text": "Event 4"})
    storage.add_seat_record(
        seat="seat_future",
        session_id="sess_tt_parent",
        display_name="Future",
        provider="mock",
        model_id="m1",
        role_brief="Future",
        joined_at_seq_id=4,
    )

    # Coordinator message
    storage.record_coordinator_message("coordinator", "Parent review note", active_session_id="sess_tt_parent")

    # Fork at seq_id = 2
    fork_sid = storage.fork_session(
        session_id="sess_tt_parent",
        target_seq_id=2,
        new_session_id="sess_tt_fork",
        base_workspace_dir=temp_workspace,
    )
    assert fork_sid == "sess_tt_fork"

    forked_storage = Storage(str(temp_workspace / "sess_tt_fork" / "council.db"), session_id="sess_tt_fork")
    forked_sess = forked_storage.get_session("sess_tt_fork")
    assert forked_sess.auto_close_on_handoff == 1
    assert forked_sess.closing_initiator_seat_id is None
    assert forked_sess.status == "PAUSED"

    # Seat verification in fork:
    # 1. seat_lead: active
    assert forked_storage.get_seat("seat_lead", active_only=True) is not None
    # 2. seat_helper: joined at seq 1 <= 2, removed at seq 3 > 2 => should be ACTIVE in fork!
    seat_h = forked_storage.get_seat("seat_helper")
    assert seat_h is not None
    assert seat_h.status == "ACTIVE"
    assert seat_h.removed_at_seq_id is None
    # 3. seat_future: joined at seq 4 > 2 => should NOT exist in fork!
    assert forked_storage.get_seat("seat_future") is None

    # Coordinator messages should be cloned
    c_msgs = forked_storage.get_coordinator_messages(active_session_id="sess_tt_fork")
    assert len(c_msgs) == 1
    assert c_msgs[0].content == "Parent review note"


@pytest.mark.anyio
async def test_async_storage_v2_1_operations(temp_workspace):
    """Test AsyncStorage v2.1 async methods."""
    db_path = temp_workspace / "council_async_v21.db"
    async_store = AsyncStorage(str(db_path), session_id="sess_async_v21")
    await async_store.init_db()

    await async_store.create_session("sess_async_v21", "Async v2.1", "Testing", auto_close_on_handoff=1)

    # Hot add seat
    s = await async_store.add_seat_record(
        seat="worker_1",
        display_name="Worker",
        provider="mock",
        model_id="m1",
        role_brief="Worker",
    )
    assert s.status == "ACTIVE"

    # Soft remove seat
    s_rem = await async_store.soft_remove_seat("worker_1")
    assert s_rem.status == "REMOVED"

    active_seats = await async_store.get_active_seats()
    assert len(active_seats) == 0

    # Status update
    s_close = await async_store.set_closing_window(closing_initiator_seat_id="worker_1")
    assert s_close.status == "CLOSING_WINDOW"
    assert s_close.closing_initiator_seat_id == "worker_1"

    # Coordinator message
    c_msg = await async_store.record_coordinator_message("coordinator", "Async Hello")
    assert c_msg.id is not None
    msgs = await async_store.get_coordinator_messages()
    assert len(msgs) == 1
