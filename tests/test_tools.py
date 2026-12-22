"""Unit tests for Tier 1 Core Kernel tools (orchestrator/tools.py)."""

import os
import tempfile
from pathlib import Path
import pytest

from orchestrator.tools import (
    dispatch_tool,
    get_tool_schemas,
    resolve_scope_path,
    SecurityError,
)


@pytest.fixture
def workspace(tmp_path: Path):
    shared = tmp_path / "shared"
    shared.mkdir(parents=True)
    private_s1 = tmp_path / "private" / "seat_1"
    private_s1.mkdir(parents=True)
    private_s2 = tmp_path / "private" / "seat_2"
    private_s2.mkdir(parents=True)
    return tmp_path


def test_tool_schemas_and_toggles():
    detailed = get_tool_schemas(format="detailed")
    concise = get_tool_schemas(format="concise")

    assert len(detailed) == 13
    assert len(concise) == 13

    # Check detailed has examples in description
    post_board_detailed = next(t for t in detailed if t["function"]["name"] == "post_board")
    assert "Examples:" in post_board_detailed["function"]["description"]

    # Check concise does not have bulky examples
    post_board_concise = next(t for t in concise if t["function"]["name"] == "post_board")
    assert "Examples:" not in post_board_concise["function"]["description"]

    # Check signal_coordinator primitive (v2.4 signals; retired legacy names removed)
    sig_detailed = next(t for t in detailed if t["function"]["name"] == "signal_coordinator")
    sig_desc = sig_detailed["function"]["description"]
    assert "MILESTONE_READY" in sig_desc
    assert "READY_FOR_REVIEW" in sig_desc
    assert "REQUEST_ASSISTANCE" in sig_desc
    assert "OBJECTIVE_COMPLETE" not in sig_desc
    assert "AGREE_TO_CLOSE" not in sig_desc
    assert "Examples:" in sig_desc
    sig_concise = next(t for t in concise if t["function"]["name"] == "signal_coordinator")
    assert "MILESTONE_READY" in sig_concise["function"]["description"]
    assert "OBJECTIVE_COMPLETE" not in sig_concise["function"]["description"]
    assert "AGREE_TO_CLOSE" not in sig_concise["function"]["description"]
    assert "Examples:" not in sig_concise["function"]["description"]


def test_path_traversal_prevention(workspace: Path):
    # Attempting to access another seat's private folder via relative path traversal
    with pytest.raises(SecurityError):
        resolve_scope_path(workspace, "seat_1", "private", "../seat_2/secret.txt")

    with pytest.raises(SecurityError):
        resolve_scope_path(workspace, "seat_1", "shared", "../../etc/passwd")


def test_write_read_and_conflict_detection(workspace: Path):
    # 1. Write file
    res = dispatch_tool(
        workspace,
        "seat_1",
        "write_file",
        {"scope": "shared", "path": "test.txt", "content": "Line 1\nLine 2\nLine 3"},
    )
    assert res["status"] == "success"
    initial_sha = res["sha256"]

    # 2. Read file slice
    read_res = dispatch_tool(
        workspace,
        "seat_1",
        "read_file",
        {"scope": "shared", "path": "test.txt", "start_line": 2, "end_line": 2},
    )
    assert read_res["status"] == "success"
    assert "Line 2" in read_res["content"]
    assert "Line 1" not in read_res["content"]
    assert read_res["total_lines"] == 3

    # 3. Conflict detection on mismatch base_sha256
    conflict_res = dispatch_tool(
        workspace,
        "seat_2",
        "write_file",
        {"scope": "shared", "path": "test.txt", "content": "Overwritten", "base_sha256": "wronghash123"},
    )
    assert conflict_res["status"] == "error"
    assert conflict_res["code"] == "CONFLICT"
    assert "diff" in conflict_res

    # 4. Patch file with search and replace
    patch_res = dispatch_tool(
        workspace,
        "seat_1",
        "patch_file",
        {
            "scope": "shared",
            "path": "test.txt",
            "search": "Line 2",
            "replace": "Modified Line 2",
            "base_sha256": initial_sha,
        },
    )
    assert patch_res["status"] == "success"
    assert patch_res["occurrences_matched"] == 1

    # Verify content was patched
    verify_res = dispatch_tool(workspace, "seat_1", "read_file", {"scope": "shared", "path": "test.txt"})
    assert "Modified Line 2" in verify_res["content"]


def test_list_files(workspace: Path):
    dispatch_tool(workspace, "seat_1", "write_file", {"scope": "shared", "path": "a.txt", "content": "aaa\nbbb"})
    dispatch_tool(workspace, "seat_1", "write_file", {"scope": "shared", "path": "sub/b.txt", "content": "ccc"})

    list_res = dispatch_tool(workspace, "seat_1", "list_files", {"scope": "shared", "path": "."})
    assert list_res["status"] == "success"
    assert list_res["file_count"] == 2
    paths = [f["path"] for f in list_res["files"]]
    assert "a.txt" in paths
    assert "sub/b.txt" in paths


def test_discover_tools(workspace: Path):
    res = dispatch_tool(workspace, "seat_1", "discover_tools", {"query": "search"})
    assert res["status"] == "success"
    names = [r["name"] for r in res["results"]]
    assert "bridge.search" in names


def test_signal_coordinator_dispatch(workspace: Path):
    res = dispatch_tool(
        workspace,
        "seat_1",
        "signal_coordinator",
        {
            "signal_type": "OBJECTIVE_COMPLETE",
            "summary": "Completed deliverables",
            "artifact_paths": ["/workspace/shared/main.py"],
        },
    )
    assert res["status"] == "success"
    assert res["signal_type"] == "OBJECTIVE_COMPLETE"
    assert res["summary"] == "Completed deliverables"
    assert res["artifact_paths"] == ["/workspace/shared/main.py"]
