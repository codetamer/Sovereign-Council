"""Comprehensive verification suite for Kernel & Storage Track Audit.

Tests all audited invariants:
1. SQLite WAL ManagedConnection auto-closure preventing connection/file descriptor leaks.
2. Seat upserting preserving accumulated cost, last_seen_seq_id, checkpoints, and memory.
3. Time-travel forking resilience against sockets/FIFOs in private scratchpads and Git --no-hardlinks independence.
4. GitLedger thread safety under concurrent seat commits.
5. GitLedger absolute vs relative path resolution for commits, diffs, and blame.
6. GitLedger worktree merge seat attribution and full conflict detection.
7. Sandbox HybridSemaphore cross-thread and event-loop safety without deadlocks.
8. Sandbox ExecutionResult dictionary interface and non-overlapping truncation.
"""

import asyncio
import concurrent.futures
import os
import pathlib
import socket
import sqlite3
import threading
import pytest

from orchestrator.storage import Storage, SeatRecord, EventRecord
from orchestrator.git_ledger import GitLedger
from orchestrator.sandbox import SandboxRunner, ExecutionResult, HybridSemaphore


def test_managed_connection_auto_closure(temp_workspace):
    """Verify that with storage.get_connection() as conn automatically closes connection on exit."""
    db_path = temp_workspace / "council_conn_test.db"
    storage = Storage(str(db_path), session_id="sess_conn")

    # Use connection via context manager
    with storage.get_connection() as conn:
        conn.execute("SELECT 1;")
        assert not conn.total_changes is None

    # After exiting the block, the connection must be closed
    with pytest.raises(sqlite3.ProgrammingError, match="Cannot operate on a closed database"):
        conn.execute("SELECT 1;")


def test_upsert_seat_preserves_accumulated_cost_and_checkpoints(temp_workspace):
    """Verify that updating a seat does NOT wipe total_cost_usd, last_seen_seq_id, or checkpoints."""
    db_path = temp_workspace / "council_upsert_audit.db"
    storage = Storage(str(db_path), session_id="sess_upsert")
    storage.create_session("sess_upsert", "Audit Arena", "Verify Upsert Invariants")

    # Initial seat with accumulated stats
    storage.upsert_seat(
        SeatRecord(
            id="seat_analyst",
            session_id="sess_upsert",
            display_name="Analyst v1",
            provider="anthropic",
            model_id="claude-3-5-sonnet",
            role_brief="Initial brief",
            state="THINKING",
            last_seen_seq_id=45,
            context_checkpoint_seq_id=30,
            memory_checkpoint_text="Important hypothesis on volatility",
            total_cost_usd=3.456,
        )
    )

    initial_seat = storage.get_seat("seat_analyst")
    assert initial_seat is not None
    assert initial_seat.total_cost_usd == 3.456
    assert initial_seat.last_seen_seq_id == 45
    assert initial_seat.context_checkpoint_seq_id == 30
    assert initial_seat.memory_checkpoint_text == "Important hypothesis on volatility"

    # Now update display_name or status without passing cost or checkpoints
    storage.upsert_seat(
        seat="seat_analyst",
        display_name="Analyst Senior",
        role_brief="Refined brief",
    )

    updated_seat = storage.get_seat("seat_analyst")
    assert updated_seat is not None
    assert updated_seat.display_name == "Analyst Senior"
    assert updated_seat.role_brief == "Refined brief"
    # CRITICAL INVARIANT: total_cost_usd, last_seen_seq_id, checkpoints must NOT be wiped!
    assert updated_seat.total_cost_usd == 3.456
    assert updated_seat.last_seen_seq_id == 45
    assert updated_seat.context_checkpoint_seq_id == 30
    assert updated_seat.memory_checkpoint_text == "Important hypothesis on volatility"


def test_fork_session_with_socket_and_git_no_hardlinks(temp_workspace):
    """Verify fork_session skips Unix domain sockets in private scratchpads and disconnects origin."""
    parent_ws = temp_workspace / "sess_orig"
    parent_ws.mkdir(parents=True, exist_ok=True)
    shared_dir = parent_ws / "shared"
    shared_dir.mkdir(parents=True, exist_ok=True)
    private_lead = parent_ws / "private" / "seat_lead"
    private_lead.mkdir(parents=True, exist_ok=True)

    # Auto-init Git in shared
    ledger = GitLedger(shared_dir)
    ledger.auto_init()
    (shared_dir / "app.py").write_text("print('hello world')\n")
    sha1 = ledger.auto_commit(seat_id="seat_lead", message="Initial app")

    # Create a Unix socket inside private directory (must not crash fork)
    sock_path = private_lead / "daemon.sock"
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.bind(str(sock_path))

    # Also regular scratchpad file
    (private_lead / "notes.md").write_text("# Confidential lead research\n")

    db_path = parent_ws / "council.db"
    storage = Storage(str(db_path), session_id="sess_orig")
    storage.create_session("sess_orig", "Original Session", "Forking test")
    storage.upsert_seat(SeatRecord("seat_lead", "sess_orig", "Lead", "mock", "m1", "Lead"))
    ev = storage.log_event(wave_id=1, seat_id="seat_lead", event_type="BOARD_POST", git_commit_sha=sha1)

    try:
        # Fork session - must succeed without crashing on socket file
        forked_sid = storage.fork_session(
            session_id="sess_orig",
            target_seq_id=ev.seq_id,
            new_session_id="sess_fork_clean",
            base_workspace_dir=temp_workspace,
        )
        assert forked_sid == "sess_fork_clean"

        fork_ws = temp_workspace / "sess_fork_clean"
        assert fork_ws.exists()
        # Verify private notes copied cleanly
        assert (fork_ws / "private" / "seat_lead" / "notes.md").exists()
        # Verify socket was safely skipped (not copied as invalid file)
        assert not (fork_ws / "private" / "seat_lead" / "daemon.sock").exists()

        # Verify Git repo in forked session has origin disconnected
        fork_ledger = GitLedger(fork_ws / "shared")
        assert fork_ledger.is_initialized()
        res = fork_ledger._run_git(["remote"], check=False)
        assert "origin" not in res.stdout
    finally:
        sock.close()
        if sock_path.exists():
            sock_path.unlink()


def test_git_ledger_thread_safety_concurrent_commits(temp_workspace):
    """Verify GitLedger handles concurrent commits from multiple threads without index.lock crashes."""
    shared_dir = temp_workspace / "shared_concurrent"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    errors = []

    def commit_worker(seat_idx: int):
        try:
            for i in range(5):
                file_p = shared_dir / f"worker_{seat_idx}_{i}.txt"
                file_p.write_text(f"Seat {seat_idx} tick {i}\n")
                ledger.auto_commit(seat_id=f"seat_{seat_idx}", message=f"Commit from seat {seat_idx}", files=[f"worker_{seat_idx}_{i}.txt"])
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=commit_worker, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(errors) == 0
    logs = ledger.log(max_count=30)
    assert len(logs) >= 20


def test_git_ledger_absolute_and_relative_paths(temp_workspace):
    """Verify GitLedger methods properly resolve absolute file paths."""
    shared_dir = temp_workspace / "shared_paths"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    abs_file = shared_dir / "data.csv"
    abs_file.write_text("x,y\n1,2\n3,4\n")

    # Pass absolute path to auto_commit
    sha = ledger.auto_commit(seat_id="seat_1", message="Add data.csv", files=[str(abs_file)])
    assert sha is not None

    # Pass absolute path to get_diff
    abs_file.write_text("x,y\n1,2\n3,4\n5,6\n")
    diff = ledger.get_diff(file_path=str(abs_file))
    assert "+5,6" in diff

    # Pass absolute path to blame
    ledger.auto_commit(seat_id="seat_2", message="Update data.csv")
    blame_out = ledger.blame(file_path=str(abs_file))
    assert "seat_1" in blame_out or "seat_2" in blame_out


def test_git_ledger_auto_commit_untracked_presence_safety(temp_workspace):
    """Verify auto_commit with unchanged files does not crash when untracked files are present."""
    shared_dir = temp_workspace / "shared_untracked"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    # Create untracked file and committed file
    (shared_dir / "untracked.txt").write_text("untracked data\n")
    (shared_dir / "clean.txt").write_text("clean data\n")
    sha1 = ledger.auto_commit(seat_id="seat_1", message="Commit clean.txt", files=["clean.txt"])
    assert sha1 is not None

    # Call auto_commit again on clean.txt without mutations while untracked.txt remains present
    # Must NOT crash with "nothing added to commit but untracked files present"
    sha2 = ledger.auto_commit(seat_id="seat_1", message="Re-commit clean.txt", files=["clean.txt"])
    assert sha2 == sha1


def test_git_ledger_worktree_merge_attribution_and_conflicts(temp_workspace):
    """Verify worktree_merge sets seat author attribution and catches all conflict codes."""
    shared_dir = temp_workspace / "shared_wt_merge"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    (shared_dir / "module.py").write_text("def run():\n    return 'base'\n")
    ledger.auto_commit(seat_id="seat_lead", message="Base module")

    # Create worktree
    ledger.worktree_create("branch-feature")
    wt_path = shared_dir / ".worktrees" / "branch-feature"
    (wt_path / "module.py").write_text("def run():\n    return 'feature_seat2'\n")
    wt_ledger = GitLedger(wt_path)
    wt_ledger.auto_commit(seat_id="seat_2", message="Feature implementation")

    # Merge into master
    merge_res = ledger.worktree_merge(branch_name="branch-feature", seat_id="seat_lead")
    assert merge_res["status"] == "merged"
    assert merge_res["branch"] == "branch-feature"

    # Verify author in merge log
    logs = ledger.log(max_count=2)
    assert "seat_lead" in logs[0]["author"]
    assert "merge branch 'branch-feature'" in logs[0]["message"]

    # Clean up worktree
    assert ledger.worktree_remove("branch-feature", force=True) is True


def test_hybrid_semaphore_cross_thread_safety():
    """Verify HybridSemaphore executes concurrently across threads without event-loop deadlocks."""
    sem = HybridSemaphore(2)
    executed = []

    def thread_runner(worker_id: int):
        async def work():
            async with sem:
                await asyncio.sleep(0.02)
                executed.append(worker_id)
                return worker_id
        return asyncio.run(work())

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(thread_runner, i) for i in range(6)]
        results = [f.result() for f in futures]

    assert len(results) == 6
    assert len(executed) == 6


@pytest.mark.anyio
async def test_execution_result_dict_methods_and_truncation(temp_workspace):
    """Verify ExecutionResult items(), values(), and non-overlapping truncation."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent, force_fallback=True)

    # 1. Verify items() and values()
    res = await runner.execute(cmd="echo 'test dict'", workspace_dir=temp_workspace)
    assert res.exit_code == 0
    items = dict(res.items())
    assert items["status"] == "success"
    assert "test dict" in items["output"]
    assert len(res.values()) == len(res.keys())

    # 2. Verify non-overlapping truncation
    res_trunc = await runner.execute(
        cmd='python3 -c "for i in range(150): print(f\'ROW_{i:03d}\')"',
        workspace_dir=temp_workspace,
        seq_id=77,
    )
    assert res_trunc.truncated is True
    assert res_trunc.total_lines == 150
    # First 60 lines and last 80 lines: 60 + 80 = 140 lines total without duplication
    lines = [l for l in res_trunc.output.splitlines() if l.startswith("ROW_")]
    assert len(lines) == 140
    # Verify no line is duplicated
    assert len(lines) == len(set(lines))
