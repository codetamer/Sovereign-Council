"""Tests for Time-Travel Forking matching Section 7 and Section 12 (Phase 4)."""

import os
import shutil
import sqlite3
import pytest
from pathlib import Path
from orchestrator.main import (
    execute_fork_session,
    init_workspace_dirs,
    init_session_db,
    get_db_path,
    get_session_dir,
    WORKSPACES_DIR,
)
from orchestrator.git_ledger import GitLedger
from orchestrator.storage import Storage, SeatRecord

def test_time_travel_fork_isolation_and_divergence(temp_workspace, monkeypatch):
    """Phase 4 Acceptance Test: Exact Time-Travel Forking.
    1. Parent session runs with multiple seats and commits.
    2. Fork at target_seq_id = 3.
    3. Verify parent timeline is completely untouched.
    4. Verify forked timeline contains exact historical snapshot.
    5. Swap model / inject private twist in forked timeline and verify clean divergence.
    """
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    parent_sid = "sess_parent_timeline"
    init_workspace_dirs(parent_sid)
    init_session_db(parent_sid)
    parent_db = get_db_path(parent_sid)

    # Initialize Git repository in parent /shared/
    parent_shared = get_session_dir(parent_sid) / "shared"
    ledger = GitLedger(parent_shared)
    ledger.auto_init()

    # Setup parent session in DB
    storage = Storage(str(parent_db), session_id=parent_sid)
    storage.create_session(
        id=parent_sid,
        title="Parent Timeline Arena",
        objective="Find game equilibrium",
        status="RUNNING",
    )
    storage.upsert_seat(SeatRecord("seat_1", parent_sid, "Strategist", "anthropic", "claude-3-opus", "Game Strategist"))
    storage.upsert_seat(SeatRecord("seat_2", parent_sid, "Critic", "openai", "gpt-4o", "Adversary"))

    # Commit 1 by seat_1
    (parent_shared / "strategy.py").write_text("# Strategy v1\ndef move(): return 'cooperate'\n")
    sha_1 = ledger.auto_commit(seat_id="seat_1", message="v1: cooperate")

    e1 = storage.log_event(wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"msg": "I suggest cooperating"}, git_commit_sha=sha_1)
    e2 = storage.log_event(wave_id=1, seat_id="seat_2", event_type="BOARD_POST", visibility="PUBLIC", payload={"msg": "I agree on cooperation"})
    
    # Commit 2 by seat_1 (Checkpoint @ seq_id 3)
    (parent_shared / "strategy.py").write_text("# Strategy v2\ndef move(): return 'tit-for-tat'\n")
    sha_2 = ledger.auto_commit(seat_id="seat_1", message="v2: tit-for-tat")
    e3 = storage.log_event(wave_id=2, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"msg": "Switching to tit-for-tat"}, git_commit_sha=sha_2)

    # Future events in parent timeline (seq 4 and 5)
    (parent_shared / "strategy.py").write_text("# Strategy v3\ndef move(): return 'defect'\n")
    sha_3 = ledger.auto_commit(seat_id="seat_2", message="v3: defect")
    e4 = storage.log_event(wave_id=2, seat_id="seat_2", event_type="BOARD_POST", visibility="PUBLIC", payload={"msg": "Betrayal: defecting"}, git_commit_sha=sha_3)
    e5 = storage.log_event(wave_id=3, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"msg": "Retaliation"})

    assert e3.seq_id == 3
    assert storage.get_latest_seq_id(parent_sid) == 5

    # Execute Time-Travel Fork at seq_id = 3
    forked_sid = execute_fork_session(
        parent_session_id=parent_sid,
        target_seq_id=3,
        new_session_id="sess_forked_timeline",
        title="Divergent Peaceful Timeline",
    )
    assert forked_sid == "sess_forked_timeline"

    # 1. Verify Parent Timeline remains completely untouched
    assert storage.get_latest_seq_id(parent_sid) == 5
    parent_events = storage.get_events(parent_sid)
    assert len(parent_events) == 5
    assert (parent_shared / "strategy.py").read_text() == "# Strategy v3\ndef move(): return 'defect'\n"

    # 2. Verify Forked Timeline state
    forked_db = get_db_path(forked_sid)
    forked_storage = Storage(str(forked_db), session_id=forked_sid)
    forked_sess = forked_storage.get_session(forked_sid)
    assert forked_sess.status == "PAUSED"
    assert forked_sess.parent_session_id == parent_sid
    assert forked_sess.forked_from_seq_id == 3

    # Cloned events should only be seq_id <= 3
    forked_events = forked_storage.get_events(forked_sid)
    assert len(forked_events) == 3
    assert [e.seq_id for e in forked_events] == [1, 2, 3]

    # Verify forked /shared/ git checkout is at sha_2 (Strategy v2)
    forked_shared = get_session_dir(forked_sid) / "shared"
    assert (forked_shared / "strategy.py").read_text() == "# Strategy v2\ndef move(): return 'tit-for-tat'\n"

    # 3. Swap model in forked timeline & inject divergent event
    forked_seat2 = forked_storage.get_seat("seat_2", forked_sid)
    assert forked_seat2.model_id == "gpt-4o"

    # Swap Seat 2 to DeepSeek in forked session
    forked_storage.upsert_seat(SeatRecord(
        id="seat_2",
        session_id=forked_sid,
        display_name="DeepSeek-Peacemaker",
        provider="deepseek",
        model_id="deepseek-reasoner",
        role_brief="Generous Tit-for-Tat Advocate",
    ))

    # Add divergent event in forked timeline
    e_divergent = forked_storage.log_event(
        session_id=forked_sid,
        wave_id=3,
        seat_id="seat_2",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        payload={"msg": "Forgiving move: propose permanent treaty"},
    )
    assert e_divergent.seq_id == 4

    # Verify parent is still untouched and has old seat 2 model
    parent_seat2 = storage.get_seat("seat_2", parent_sid)
    assert parent_seat2.model_id == "gpt-4o"
    assert parent_seat2.provider == "openai"
    assert len(storage.get_events(parent_sid)) == 5
