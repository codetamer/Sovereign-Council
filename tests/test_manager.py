"""Unit and integration tests for CouncilManager and CouncilRuntime."""

import asyncio
import os
import shutil
from pathlib import Path
import pytest

from orchestrator.manager import CouncilManager, CouncilRuntime, StorageManager, DeterministicWatchdog


import tempfile

@pytest.fixture
def manager_workspace():
    tmp = tempfile.mkdtemp(prefix="cm_")
    tmp_path = Path(tmp)
    ws_dir = tmp_path / "workspaces"
    ws_dir.mkdir(parents=True, exist_ok=True)
    yield tmp_path, ws_dir
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.mark.anyio
async def test_council_manager_create_and_isolation(manager_workspace):
    """Test creating two councils concurrently and verify complete workspace isolation."""
    base_dir, ws_dir = manager_workspace
    mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    initial_files_1 = {"README.md": "# Council 1 Project\nWelcome."}
    seats_1 = [
        {"id": "seat_arch", "display_name": "Architect", "provider": "mock", "model_id": "mock-v1", "role_brief": "Architectural Design"},
        {"id": "seat_eng", "display_name": "Engineer", "provider": "mock", "model_id": "mock-v1", "role_brief": "Code Implementation"},
    ]

    r1 = await mgr.create_council(
        lifecycle_mode="mission",
        name="Council One",
        objective="Build web canvas v1",
        budget_usd=5.0,
        seats=seats_1,
        auto_close_on_handoff=True,
        initial_files=initial_files_1,
        session_id="council_1",
        start_immediately=False,
    )

    initial_files_2 = {"data.json": '{"secret": "council2"}'}
    seats_2 = [
        {"id": "seat_critic", "display_name": "Critic", "provider": "mock", "model_id": "mock-v1", "role_brief": "Review and verification"},
    ]

    r2 = await mgr.create_council(
        lifecycle_mode="mission",
        name="Council Two",
        objective="Audit security protocols",
        budget_usd=15.0,
        seats=seats_2,
        auto_close_on_handoff=False,
        initial_files=initial_files_2,
        session_id="council_2",
        start_immediately=False,
    )

    # Verify isolation
    assert r1.workspace_dir != r2.workspace_dir
    assert r1.session_id == "council_1"
    assert r2.session_id == "council_2"
    assert (r1.shared_dir / "README.md").exists()
    assert not (r1.shared_dir / "data.json").exists()
    assert (r2.shared_dir / "data.json").exists()
    assert not (r2.shared_dir / "README.md").exists()

    # Sockets isolation
    sock1 = r1.run_dir / "seat_seat_arch.sock"
    sock2 = r2.run_dir / "seat_seat_critic.sock"
    assert sock1.exists()
    assert sock2.exists()
    assert sock1.parent != sock2.parent

    # Lookup
    assert mgr.get_council("council_1") is r1
    assert mgr.get_council("council_2") is r2
    assert mgr.get_council("non_existent") is None

    # List councils
    councils_list = await mgr.list_councils()
    assert len(councils_list) == 2
    c1_info = next(c for c in councils_list if c["id"] == "council_1")
    assert c1_info["name"] == "Council One"
    assert c1_info["active_seat_count"] == 2
    assert c1_info["budget"] == 5.0
    assert c1_info["auto_close_on_handoff"] is True

    # Cleanup
    await mgr.shutdown_all()


@pytest.mark.anyio
async def test_hot_add_and_remove_seat(manager_workspace):
    """Test dynamic hot-addition and hot-removal of seats."""
    base_dir, ws_dir = manager_workspace
    mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    r = await mgr.create_council(
        lifecycle_mode="mission",
        name="Dynamic Council",
        objective="Test dynamic membership",
        budget_usd=10.0,
        seats=[{"id": "seat_1", "display_name": "Founding Seat"}],
        session_id="dynamic_council",
        start_immediately=False,
    )

    # Hot-add seat
    add_res = await mgr.add_seat(
        session_id="dynamic_council",
        display_name="Security Auditor",
        provider="mock",
        model_id="mock-sec-v1",
        role_brief="Offensive security and invariant auditing",
        config={"seat_id": "seat_sec_auditor"},
    )

    assert add_res["status"] == "success"
    assert add_res["seat_id"] == "seat_sec_auditor"
    assert (r.private_dir / "seat_sec_auditor").exists()
    assert (r.run_dir / "seat_seat_sec_auditor.sock").exists()

    # Verify event logged
    events = await r.storage.get_events(session_id="dynamic_council")
    assert any(e.event_type == "SEAT_JOINED" and "Security Auditor" in str(e.payload) for e in events)

    # Verify seat active in storage
    st = await r.storage.get_seat("seat_sec_auditor", session_id="dynamic_council")
    assert st is not None
    assert st.status == "ACTIVE"

    # Hot-remove seat
    rem_res = await mgr.remove_seat(
        session_id="dynamic_council",
        seat_id="seat_sec_auditor",
        reason="Security assessment completed",
    )
    assert rem_res["status"] == "success"
    assert rem_res["seat_id"] == "seat_sec_auditor"

    # Verify seat status is REMOVED in storage
    st_after = await r.storage.get_seat("seat_sec_auditor", session_id="dynamic_council")
    assert st_after.status == "REMOVED"

    # Verify socket is unlinked
    assert not (r.run_dir / "seat_seat_sec_auditor.sock").exists()

    # Verify SEAT_REMOVED event logged
    events_after = await r.storage.get_events(session_id="dynamic_council")
    assert any(e.event_type == "SEAT_REMOVED" and "Security assessment completed" in str(e.payload) for e in events_after)

    await mgr.shutdown_all()


@pytest.mark.anyio
async def test_drop_data_file_and_git_commit(manager_workspace):
    """Test drop_data_file writes to /shared/ and creates Git commit authored by OBSERVER_DATA."""
    base_dir, ws_dir = manager_workspace
    mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    r = await mgr.create_council(
        lifecycle_mode="mission",
        name="Data Injection Council",
        objective="Ingest external market data",
        session_id="sess_data_drop",
        start_immediately=False,
    )

    drop_res = await mgr.drop_data_file(
        session_id="sess_data_drop",
        filename="market_feed/ticks.csv",
        content="timestamp,price,volume\n1700000000,65000,1.5\n",
    )

    assert drop_res["status"] == "success"
    assert (r.shared_dir / "market_feed" / "ticks.csv").exists()
    assert drop_res["commit_sha"]

    # Verify Git commit author is OBSERVER_DATA
    logs = r.git_ledger.log(max_count=5)
    assert any("OBSERVER_DATA" in l["author"] and "ticks.csv" in l["message"] for l in logs)

    # Verify event logged
    events = await r.storage.get_events(session_id="sess_data_drop")
    assert any(e.event_type == "OBSERVER_FILE_DROP" and "ticks.csv" in str(e.payload) for e in events)

    # Path traversal attack guard
    with pytest.raises(ValueError, match="escapes"):
        await mgr.drop_data_file(
            session_id="sess_data_drop",
            filename="../../etc/passwd",
            content="malicious",
        )

    await mgr.shutdown_all()


@pytest.mark.anyio
async def test_control_council_actions(manager_workspace):
    """Test pause, resume, reopen, update_budget, and fork actions."""
    base_dir, ws_dir = manager_workspace
    mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    r = await mgr.create_council(
        lifecycle_mode="mission",
        name="Control Council",
        objective="Test control actions",
        budget_usd=10.0,
        session_id="sess_ctrl",
        start_immediately=False,
    )

    # 1. Resume
    res_resume = await mgr.control_council("sess_ctrl", "resume")
    assert res_resume["status"] == "RUNNING"
    assert r.status == "RUNNING"

    # 2. Pause
    res_pause = await mgr.control_council("sess_ctrl", "pause")
    assert res_pause["status"] == "PAUSED"
    assert r.status == "PAUSED"

    # 3. Update budget
    res_budget = await mgr.control_council("sess_ctrl", "update_budget", value=25.0)
    assert res_budget["status"] == "success"
    assert res_budget["budget_limit_usd"] == 25.0
    assert r.budget_usd == 25.0

    # 4. Reopen with note
    res_reopen = await mgr.control_council("sess_ctrl", "reopen", value="Reviewer requested another iteration")
    assert res_reopen["status"] == "RUNNING"

    await mgr.shutdown_all()


@pytest.mark.anyio
async def test_end_council_graceful_and_immediate(manager_workspace):
    """Test graceful and immediate council termination and debrief."""
    base_dir, ws_dir = manager_workspace
    mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    r1 = await mgr.create_council(
        lifecycle_mode="mission",
        name="Council Graceful",
        objective="Graceful teardown test",
        initial_files={"output.txt": "Final deliverables."},
        session_id="sess_graceful",
        start_immediately=False,
    )

    res_graceful = await mgr.end_council("sess_graceful", mode="graceful", generate_debrief=True)
    assert res_graceful["status"] == "COMPLETED"
    assert res_graceful["mode"] == "graceful"
    debrief = res_graceful["debrief"]
    assert debrief is not None
    assert any("output.txt" in d["path"] for d in debrief["deliverables"])
    assert not any(r1.run_dir.glob("*.sock"))

    r2 = await mgr.create_council(
        lifecycle_mode="mission",
        name="Council Immediate",
        objective="Immediate teardown test",
        session_id="sess_immediate",
        start_immediately=False,
    )

    res_imm = await mgr.end_council("sess_immediate", mode="immediate", generate_debrief=False)
    assert res_imm["status"] == "TERMINATED"
    assert res_imm["mode"] == "immediate"


@pytest.mark.anyio
async def test_startup_recovery(manager_workspace):
    """Test recovering existing council workspaces from disk."""
    base_dir, ws_dir = manager_workspace
    mgr1 = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)

    await mgr1.create_council(
        lifecycle_mode="mission",
        name="Persistent Council",
        objective="Survive restart",
        seats=[{"id": "seat_pers", "display_name": "Persistent Seat"}],
        session_id="sess_pers",
        start_immediately=False,
    )

    # Simulate fresh manager boot
    mgr2 = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
    assert len(mgr2.councils) == 0

    recovered_count = await mgr2.startup_recovery()
    assert recovered_count >= 1
    assert "sess_pers" in mgr2.councils
    rec_r = mgr2.get_council("sess_pers")
    assert rec_r.name == "Persistent Council"
    assert (rec_r.run_dir / "seat_seat_pers.sock").exists()

    await mgr2.shutdown_all()
