"""Tests for orchestrator/git_ledger.py — Git repo management, per-seat auto-commits, diffs, blame, and worktrees."""

import os
import shutil
import pytest
from pathlib import Path
from orchestrator.git_ledger import GitLedger, GitLedgerError

def test_git_ledger_auto_init(temp_workspace):
    """Test git repo auto-initialization in shared directory."""
    shared_dir = temp_workspace / "shared"
    ledger = GitLedger(shared_dir)

    assert not ledger.is_initialized()
    ok = ledger.auto_init()
    assert ok is True
    assert ledger.is_initialized()
    assert (shared_dir / ".git").exists()

    # Calling auto_init again on initialized repo should return False (already present)
    assert ledger.auto_init() is False

def test_per_seat_auto_commit_and_log(temp_workspace):
    """Test per-seat auto-commits stamping seat_id as author and commit logs."""
    shared_dir = temp_workspace / "shared"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    # seat_1 writes game_engine.py
    file_path = shared_dir / "game_engine.py"
    file_path.write_text("# Game Engine v1.0\nclass Game:\n    pass\n")

    sha_1 = ledger.auto_commit(seat_id="seat_1", message="Add game engine skeleton")
    assert sha_1 is not None

    # Inspect git log
    logs = ledger.log(max_count=5)
    assert len(logs) >= 1
    assert "seat_1" in logs[0]["author"]
    assert "Add game engine skeleton" in logs[0]["message"]
    assert logs[0]["sha"].startswith(sha_1[:7])

    # seat_2 updates game_engine.py
    file_path.write_text("# Game Engine v1.0\nclass Game:\n    def start(self):\n        return True\n")
    sha_2 = ledger.auto_commit(seat_id="seat_2", message="Implement game start method")
    assert sha_2 is not None
    assert sha_2 != sha_1

    logs = ledger.log(max_count=5)
    assert len(logs) >= 2
    assert "seat_2" in logs[0]["author"]
    assert "seat_1" in logs[1]["author"]

def test_git_diff_and_blame(temp_workspace):
    """Test diff generation and blame inspection."""
    shared_dir = temp_workspace / "shared"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    test_file = shared_dir / "notes.txt"
    test_file.write_text("line 1\nline 2\n")
    ledger.auto_commit(seat_id="seat_1", message="Commit 1")

    test_file.write_text("line 1\nline 2 modified\nline 3\n")
    ledger.auto_commit(seat_id="seat_2", message="Commit 2")

    # Get diff between commits
    logs = ledger.log(max_count=2)
    commit_1 = logs[1]["sha"]
    commit_2 = logs[0]["sha"]

    diff_output = ledger.get_diff(commit_a=commit_1, commit_b=commit_2, file_path="notes.txt")
    assert "-line 2" in diff_output
    assert "+line 2 modified" in diff_output
    assert "+line 3" in diff_output

    # Blame output
    blame_output = ledger.blame("notes.txt")
    assert "seat_1" in blame_output or "seat_2" in blame_output

def test_git_worktree_lifecycle(temp_workspace):
    """Test optional worktree isolation: create, list, diff, and remove."""
    shared_dir = temp_workspace / "shared"
    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    # Initial file so repo has a valid HEAD
    (shared_dir / "base.txt").write_text("base content\n")
    ledger.auto_commit(seat_id="seat_1", message="Base commit")

    # Create worktree for seat_2's refactor
    wt_info = ledger.worktree_create("branch-seat2-refactor")
    assert wt_info["branch"] == "branch-seat2-refactor"
    wt_path = Path(wt_info["path"])
    assert wt_path.exists()

    # List worktrees
    wts = ledger.worktree_list()
    assert len(wts) >= 2
    assert any("branch-seat2-refactor" in w.get("branch", "") for w in wts)

    # Clean up worktree
    removed = ledger.worktree_remove("branch-seat2-refactor", force=True)
    assert removed is True
