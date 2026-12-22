"""Tests for Observer board file uploads (/shared/uploads/), Git cutoff, and context projection."""

from __future__ import annotations

import hashlib
from pathlib import Path
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from orchestrator.context_builder import Event, format_event_for_context
import orchestrator.main as main_mod
from orchestrator.manager import (
    GIT_AUTO_COMMIT_MAX_BYTES,
    MAX_UPLOAD_FILE_BYTES,
    CouncilManager,
    _append_git_info_exclude,
    sanitize_upload_filename,
)


def test_sanitize_upload_filename():
    assert sanitize_upload_filename("report.csv") == "report.csv"
    assert sanitize_upload_filename("../../etc/passwd") == "passwd"
    assert sanitize_upload_filename("C:\\Users\\me\\my data[1].json") == "my_data_1_.json"
    assert sanitize_upload_filename("  notes final.md  ") == "notes_final.md"
    for bad in ("", ".", "..", ".git", "foo\x00bar.txt"):
        with pytest.raises(ValueError):
            sanitize_upload_filename(bad)


def test_format_event_for_context_observer_file_drop():
    ev = Event(
        seq_id=12,
        session_id="s1",
        wave_id=2,
        seat_id="OBSERVER_DATA",
        event_type="OBSERVER_FILE_DROP",
        visibility="PUBLIC",
        target_seats=[],
        payload={
            "filename": "uploads/data.csv",
            "sandbox_path": "/workspace/shared/uploads/data.csv",
            "size_bytes": 4096,
            "sha256": "abcdef1234567890",
            "git_committed": True,
            "message": "[OBSERVER] Uploaded file: `/workspace/shared/uploads/data.csv`",
        },
        git_commit_sha="deadbeef11223344",
    )
    txt = format_event_for_context(ev, seat_id="seat_1", seat_display_map={"seat_1": "Analyst"})
    assert txt is not None
    assert "/workspace/shared/uploads/data.csv" in txt
    assert "4096 bytes" in txt
    assert "sha256:abcdef123456" in txt
    assert "commit:deadbeef" in txt


def test_format_event_for_context_large_upload_note():
    ev = Event(
        seq_id=13,
        session_id="s1",
        wave_id=2,
        seat_id="OBSERVER_DATA",
        event_type="OBSERVER_FILE_DROP",
        visibility="PUBLIC",
        target_seats=[],
        payload={
            "filename": "uploads/big.bin",
            "sandbox_path": "/workspace/shared/uploads/big.bin",
            "size_bytes": 6_000_000,
            "sha256": "112233445566",
            "git_committed": False,
        },
    )
    txt = format_event_for_context(ev, seat_id="seat_1", seat_display_map={"seat_1": "Analyst"})
    assert txt is not None
    assert ">5 MB Git cutoff" in txt


def test_upload_endpoint_end_to_end_and_collision_suffix(tmp_path: Path):
    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    mgr = CouncilManager(workspaces_dir=workspaces)

    with patch.object(main_mod, "WORKSPACES_DIR", workspaces), \
         patch.object(main_mod, "get_council_manager", return_value=mgr):
        client = TestClient(main_mod.app)
        resp = client.post("/api/sessions", json={
            "title": "Upload Test",
            "objective": "Test board uploads",
            "lifecycle_mode": "mission",
            "seats": [{"id": "s1", "display_name": "Analyst", "provider": "mock", "model_id": "m1", "role_brief": "Analyze data."}],
        })
        assert resp.status_code in (200, 201), resp.text
        sid = resp.json()["session_id"]

        # 1. Small upload -> /shared/uploads/report.csv + committed to Git
        data1 = b"col1,col2\n1,2\n"
        u1 = client.post(
            f"/api/sessions/{sid}/uploads",
            params={"filename": "../evil/path/report.csv"},
            content=data1,
            headers={"Content-Type": "text/csv"},
        )
        assert u1.status_code == 200, u1.text
        j1 = u1.json()
        assert j1["filename"] == "uploads/report.csv"
        assert j1["sandbox_path"] == "/workspace/shared/uploads/report.csv"
        assert j1["size_bytes"] == len(data1)
        assert j1["sha256"] == hashlib.sha256(data1).hexdigest()
        assert j1["git_committed"] is True
        assert j1["commit_sha"]
        assert (workspaces / sid / "shared" / "uploads" / "report.csv").read_bytes() == data1

        # 2. Duplicate name -> auto-suffixed report-2.csv (never silently overwrites)
        data2 = b"col1,col2\n3,4\n"
        u2 = client.post(
            f"/api/sessions/{sid}/uploads",
            params={"filename": "report.csv"},
            content=data2,
        )
        assert u2.status_code == 200, u2.text
        j2 = u2.json()
        assert j2["filename"] == "uploads/report-2.csv"
        assert (workspaces / sid / "shared" / "uploads" / "report.csv").read_bytes() == data1
        assert (workspaces / sid / "shared" / "uploads" / "report-2.csv").read_bytes() == data2

        # 3. Shared tree lists both uploads and preview reads them
        tree = client.get(f"/api/sessions/{sid}/shared/tree").json()
        paths = [item["path"] for item in tree]
        assert "uploads/report.csv" in paths
        assert "uploads/report-2.csv" in paths
        preview = client.get(f"/api/sessions/{sid}/shared/file", params={"path": "uploads/report.csv"})
        assert preview.status_code == 200
        assert preview.content == data1

        # 4. Large upload (>5 MB) -> stored on disk, skipped from Git, added to .git/info/exclude
        big_data = b"X" * (GIT_AUTO_COMMIT_MAX_BYTES + 1024)
        u_big = client.post(
            f"/api/sessions/{sid}/uploads",
            params={"filename": "dataset.bin"},
            content=big_data,
        )
        assert u_big.status_code == 200, u_big.text
        jb = u_big.json()
        assert jb["filename"] == "uploads/dataset.bin"
        assert jb["git_committed"] is False
        assert jb["commit_sha"] is None
        exclude_text = (workspaces / sid / "shared" / ".git" / "info" / "exclude").read_text(encoding="utf-8")
        assert "/uploads/dataset.bin" in exclude_text

        # 5. Oversize (>25 MB) -> 413 rejected
        too_big_resp = client.post(
            f"/api/sessions/{sid}/uploads",
            params={"filename": "huge.bin"},
            content=b"a",
            headers={"Content-Length": str(MAX_UPLOAD_FILE_BYTES + 1)},
        )
        assert too_big_resp.status_code == 413

        # 6. Bad filename & symlinked uploads dir rejected
        bad_fn = client.post(f"/api/sessions/{sid}/uploads", params={"filename": ".git"}, content=b"x")
        assert bad_fn.status_code == 400
        # Test _escape_gitignore_literal handles glob chars
        from orchestrator.manager import _escape_gitignore_literal
        assert _escape_gitignore_literal("uploads/data[1]*.csv") == "/uploads/data\\[1\\]\\*.csv"
        events = client.get(f"/api/sessions/{sid}/events").json()
        drop_events = [e for e in events if e.get("event_type") == "OBSERVER_FILE_DROP"]
        assert len(drop_events) == 3

        # 7. Symlinked uploads/ dir refused cleanly (HTTP 400)
        import shutil
        uploads_dir = workspaces / sid / "shared" / "uploads"
        shutil.rmtree(uploads_dir)
        outside = tmp_path / "outside"
        outside.mkdir()
        uploads_dir.symlink_to(outside)
        sym_resp = client.post(f"/api/sessions/{sid}/uploads", params={"filename": "sneaky.txt"}, content=b"nope")
        assert sym_resp.status_code == 400
        assert not (outside / "sneaky.txt").exists()

        # Clean up session runtime sockets
        import asyncio
        asyncio.run(mgr.shutdown_all())
