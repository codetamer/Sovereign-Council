"""Unit and integration tests for v2.1 Upward Handoff Protocol, CLOSING_WINDOW State Machine, and Bounce Guard."""

import asyncio
from pathlib import Path
import pytest

from orchestrator.engine import CouncilEngine, ClosingWindowState
from orchestrator.storage import SeatRecord, Storage


@pytest.mark.anyio
async def test_roster_lock_initialization(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage)

    assert isinstance(engine.roster_lock, asyncio.Lock)
    session_lock = engine.get_roster_lock("sess_1")
    assert isinstance(session_lock, asyncio.Lock)
    assert engine.get_roster_lock("sess_1") is session_lock
    assert engine.get_roster_lock() is engine.roster_lock


@pytest.mark.anyio
async def test_closing_window_veto(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_cw_veto", "Veto Test", "Complete game engine")

    storage.upsert_seat(SeatRecord("seat_1", "sess_cw_veto", "Seat 1", "mock", "m1", "Role 1"))
    storage.upsert_seat(SeatRecord("seat_2", "sess_cw_veto", "Seat 2", "mock", "m2", "Role 2"))

    notifications = []
    engine = CouncilEngine(
        workspace_dir=tmp_path,
        storage=storage,
        handoff_callback=lambda sid, p: notifications.append((sid, p)),
    )
    await engine.start_session("sess_cw_veto")

    # 1. Seat 1 signals OBJECTIVE_COMPLETE
    res1 = await engine.signal_coordinator(
        session_id="sess_cw_veto",
        seat_id="seat_1",
        signal_type="OBJECTIVE_COMPLETE",
        summary="Engine ready for production review",
        artifact_paths=["/workspace/shared/game.py"],
    )
    assert res1["status"] == "success"

    sess_record = storage.get_session("sess_cw_veto")
    assert sess_record.status == "CLOSING_WINDOW"
    assert getattr(sess_record, "closing_initiator_seat_id", None) == "seat_1"

    # Verify room event was posted
    events = storage.get_events("sess_cw_veto")
    room_events = [e for e in events if e.event_type == "SYSTEM_NOTE" and "signaled OBJECTIVE_COMPLETE" in e.payload.get("message", "")]
    assert len(room_events) >= 1
    assert "Call signal_coordinator('OBJECT_TO_CLOSE')" in room_events[0].payload["message"]

    # 2. Seat 2 objects via OBJECT_TO_CLOSE
    res2 = await engine.signal_coordinator(
        session_id="sess_cw_veto",
        seat_id="seat_2",
        signal_type="OBJECT_TO_CLOSE",
        summary="Unit test on physics collision is still failing",
    )
    assert res2["status"] == "success"

    # Verify session reverted to RUNNING and coordinator was not notified
    sess_after_veto = storage.get_session("sess_cw_veto")
    assert sess_after_veto.status == "RUNNING"
    assert len(notifications) == 0

    veto_notes = [e for e in storage.get_events("sess_cw_veto") if "objected to closing" in e.payload.get("message", "")]
    assert len(veto_notes) >= 1


@pytest.mark.anyio
async def test_uncontested_closing_handoff(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_cw_handoff", "Handoff Test", "Deliver game MVP")

    storage.upsert_seat(SeatRecord("s1", "sess_cw_handoff", "Seat 1", "mock", "m1", "Role 1"))
    storage.upsert_seat(SeatRecord("s2", "sess_cw_handoff", "Seat 2", "mock", "m2", "Role 2"))

    handoff_notifs = []
    engine = CouncilEngine(
        workspace_dir=tmp_path,
        storage=storage,
        handoff_callback=lambda sid, p: handoff_notifs.append((sid, p)),
    )
    await engine.start_session("sess_cw_handoff")

    # 1. Seat s1 signals OBJECTIVE_COMPLETE
    await engine.signal_coordinator(
        session_id="sess_cw_handoff",
        seat_id="s1",
        signal_type="OBJECTIVE_COMPLETE",
        summary="All features done",
        artifact_paths=["/workspace/shared/main.py"],
    )

    # 2. Seat s2 confirms via pass_turn
    await engine.pass_turn(
        session_id="sess_cw_handoff",
        seat_id="s2",
        reason="Verified all tests pass. Concur with closure.",
    )

    # Verify transition to AWAITING_REVIEW
    sess_record = storage.get_session("sess_cw_handoff")
    assert sess_record.status == "AWAITING_REVIEW"

    # Verify all seats paused / PARKED
    seats = storage.list_seats("sess_cw_handoff")
    for s in seats:
        assert s.state == "PARKED"

    # Verify handoff notification was dispatched
    assert len(handoff_notifs) == 1
    assert handoff_notifs[0][0] == "sess_cw_handoff"
    assert handoff_notifs[0][1]["status"] == "AWAITING_REVIEW"
    assert handoff_notifs[0][1]["initiator_seat_id"] == "s1"


@pytest.mark.anyio
async def test_auto_close_on_handoff(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session(
        "sess_auto_close",
        "Auto Close Test",
        "Test auto close",
        auto_close_on_handoff=1,
    )

    storage.upsert_seat(SeatRecord("s1", "sess_auto_close", "Seat 1", "mock", "m1", "Role 1"))
    storage.upsert_seat(SeatRecord("s2", "sess_auto_close", "Seat 2", "mock", "m2", "Role 2"))

    handoff_notifs = []
    engine = CouncilEngine(
        workspace_dir=tmp_path,
        storage=storage,
        handoff_callback=lambda sid, p: handoff_notifs.append((sid, p)),
    )
    await engine.start_session("sess_auto_close")

    # s1 initiates closing
    await engine.signal_coordinator(
        session_id="sess_auto_close",
        seat_id="s1",
        signal_type="OBJECTIVE_COMPLETE",
        summary="Done",
    )

    # s2 passes turn
    await engine.pass_turn(
        session_id="sess_auto_close",
        seat_id="s2",
        reason="Agreed",
    )

    sess = storage.get_session("sess_auto_close")
    assert sess.status == "COMPLETED"
    assert len(handoff_notifs) == 1
    assert handoff_notifs[0][1]["status"] == "COMPLETED"


@pytest.mark.anyio
async def test_coordinator_petition_non_blocking(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_petition", "Petition Test", "Test petition")
    storage.upsert_seat(SeatRecord("s1", "sess_petition", "Seat 1", "mock", "m1", "Role 1"))

    petitions = []
    engine = CouncilEngine(
        workspace_dir=tmp_path,
        storage=storage,
        coordinator_callback=lambda sid, p: petitions.append((sid, p)),
    )
    await engine.start_session("sess_petition")

    res = await engine.signal_coordinator(
        session_id="sess_petition",
        seat_id="s1",
        signal_type="REQUEST_ASSISTANCE",
        summary="Need API key for market data",
    )
    assert res["status"] == "success"

    # Council session MUST NOT pause
    sess = storage.get_session("sess_petition")
    assert sess.status == "RUNNING"

    # Petition event recorded and notification dispatched
    assert len(petitions) == 1
    assert petitions[0][1]["summary"] == "Need API key for market data"

    events = storage.get_events("sess_petition")
    petition_events = [e for e in events if e.event_type == "COORDINATOR_PETITION"]
    assert len(petition_events) == 1


@pytest.mark.anyio
async def test_bounce_guard_for_removed_seat(tmp_path: Path):
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_bounce", "Bounce Test", "Test bounce guard")

    storage.upsert_seat(SeatRecord("active_seat", "sess_bounce", "Active", "mock", "m1", "Role A"))
    storage.upsert_seat(SeatRecord("retired_seat", "sess_bounce", "Retired", "mock", "m2", "Role B"))

    engine = CouncilEngine(workspace_dir=tmp_path, storage=storage)
    await engine.start_session("sess_bounce")

    # Remove retired_seat
    remove_res = await engine.remove_seat("sess_bounce", "retired_seat", reason="Redundant seat")
    assert remove_res["status"] == "success"
    assert engine.is_seat_removed("sess_bounce", "retired_seat") is True

    # 1. Whisper to retired_seat must bounce immediately with zero-cost error payload
    whisper_res = await engine.whisper(
        session_id="sess_bounce",
        seat_id="active_seat",
        to_seats=["retired_seat"],
        message="Confidential question",
    )
    assert whisper_res["status"] == "error"
    assert whisper_res["code"] == "SEAT_REMOVED"
    assert "retired_seat is no longer in this council" in whisper_res["message"]

    # 2. Post board mention targeting retired_seat must bounce
    post_res = await engine.post_board(
        session_id="sess_bounce",
        seat_id="active_seat",
        message="Can @retired_seat verify this?",
        mentions=["retired_seat"],
    )
    assert post_res["status"] == "error"
    assert post_res["code"] == "SEAT_REMOVED"
    assert "retired_seat is no longer in this council" in post_res["message"]

    # 3. Check bounce direct query
    bounce_payload = engine.check_bounce("sess_bounce", "retired_seat")
    assert bounce_payload is not None
    assert bounce_payload["error"] == "retired_seat is no longer in this council"

    # 4. Active seat check bounce is None
    assert engine.check_bounce("sess_bounce", "active_seat") is None


@pytest.mark.anyio
async def test_unanimous_closing_ticket_all_members_must_agree(tmp_path: Path):
    """Verify that in a multi-seat council, ALL members must agree on the closing ticket
    before the council transitions to AWAITING_REVIEW and hands off to the Coordinator."""
    storage = Storage(tmp_path / "council.db")
    storage.create_session("sess_unanimous", "Unanimous Agreement Council", "Verify invariant consensus")

    storage.upsert_seat(SeatRecord("s1", "sess_unanimous", "Architect", "mock", "m1", "Role 1"))
    storage.upsert_seat(SeatRecord("s2", "sess_unanimous", "Implementer", "mock", "m2", "Role 2"))
    storage.upsert_seat(SeatRecord("s3", "sess_unanimous", "Auditor", "mock", "m3", "Role 3"))

    handoffs = []
    engine = CouncilEngine(
        workspace_dir=tmp_path,
        storage=storage,
        handoff_callback=lambda sid, p: handoffs.append((sid, p)),
    )
    await engine.start_session("sess_unanimous")

    # Step 1: Seat s1 issues the Closing Ticket (OBJECTIVE_COMPLETE)
    res1 = await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s1",
        signal_type="OBJECTIVE_COMPLETE",
        summary="Architecture and initial code ready in /shared/lib.py",
        artifact_paths=["/workspace/shared/lib.py"],
    )
    assert res1["status"] == "success"
    sess = storage.get_session("sess_unanimous")
    assert sess.status == "CLOSING_WINDOW"
    assert len(handoffs) == 0  # Only 1/3 agreed, must NOT hand off

    # Step 2: Seat s2 explicitly agrees via AGREE_TO_CLOSE
    res2 = await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s2",
        signal_type="AGREE_TO_CLOSE",
        summary="Implementation matches specs. Concur with closure.",
    )
    assert res2["status"] == "success"
    sess = storage.get_session("sess_unanimous")
    assert sess.status == "CLOSING_WINDOW"  # 2/3 agreed, s3 still pending, must NOT hand off
    assert len(handoffs) == 0

    # Step 3: Seat s3 objects (OBJECT_TO_CLOSE)
    res3 = await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s3",
        signal_type="OBJECT_TO_CLOSE",
        summary="Edge cases in fuzz testing still failing.",
    )
    assert res3["status"] == "success"
    sess_after_obj = storage.get_session("sess_unanimous")
    assert sess_after_obj.status == "RUNNING"  # Reverted to RUNNING!
    assert len(handoffs) == 0

    # Step 4: Seat s1 issues Closing Ticket again after fixes
    await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s1",
        signal_type="OBJECTIVE_COMPLETE",
        summary="Fuzz test failures fixed.",
        artifact_paths=["/workspace/shared/lib.py"],
    )
    # Seat s2 agrees
    await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s2",
        signal_type="AGREE_TO_CLOSE",
        summary="Verified fix.",
    )
    assert len(handoffs) == 0  # 2/3 agreed, s3 pending

    # Seat s3 now also agrees (unanimous 3/3 consensus)
    await engine.signal_coordinator(
        session_id="sess_unanimous",
        seat_id="s3",
        signal_type="AGREE_TO_CLOSE",
        summary="Fuzz tests now passing cleanly. All invariants verified.",
    )

    # NOW all members have agreed: Council transitions to AWAITING_REVIEW and hands off!
    sess_final = storage.get_session("sess_unanimous")
    assert sess_final.status == "AWAITING_REVIEW"
    assert len(handoffs) == 1
    assert handoffs[0][0] == "sess_unanimous"
    assert handoffs[0][1]["status"] == "AWAITING_REVIEW"

