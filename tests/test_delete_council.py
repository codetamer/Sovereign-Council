"""Tests for permanent council deletion (CouncilManager.delete_council & DELETE /api/sessions/{id})."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

import orchestrator.main as main_mod
from orchestrator.manager import CouncilManager


def test_delete_council_api_terminated_and_live_and_guards(tmp_path: Path):
    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    mgr = CouncilManager(workspaces_dir=workspaces)

    with patch.object(main_mod, "WORKSPACES_DIR", workspaces), \
         patch.object(main_mod, "get_council_manager", return_value=mgr):
        client = TestClient(main_mod.app)

        # 1. Invalid ID -> 400
        assert client.delete("/api/sessions/bad..id").status_code == 400
        # 2. Missing ID -> 404
        assert client.delete("/api/sessions/does_not_exist").status_code == 404

        # 3. Create & terminate a council, then delete it
        r1 = client.post("/api/sessions", json={
            "title": "To Terminate",
            "objective": "Will be terminated then deleted",
            "lifecycle_mode": "mission",
            "seats": [{"id": "s1", "display_name": "S1", "provider": "mock", "model_id": "m1", "role_brief": "Lens."}],
        })
        assert r1.status_code in (200, 201), r1.text
        sid1 = r1.json()["session_id"]
        assert (workspaces / sid1).exists()
        asyncio.run(mgr.end_council(sid1, mode="immediate", generate_debrief=False))

        d1 = client.delete(f"/api/sessions/{sid1}")
        assert d1.status_code == 200, d1.text
        assert d1.json() == {"status": "deleted", "session_id": sid1}
        assert not (workspaces / sid1).exists()
        assert mgr.get_council(sid1) is None

        # Deleting again -> 404
        assert client.delete(f"/api/sessions/{sid1}").status_code == 404

        # 4. Delete a live/non-terminal council (must stop tasks/sockets and remove dir)
        r2 = client.post("/api/sessions", json={
            "title": "Live Delete",
            "objective": "Delete while active",
            "lifecycle_mode": "mission",
            "seats": [{"id": "s1", "display_name": "S1", "provider": "mock", "model_id": "m1", "role_brief": "Lens."}],
        })
        assert r2.status_code in (200, 201), r2.text
        sid2 = r2.json()["session_id"]
        d2 = client.delete(f"/api/sessions/{sid2}")
        assert d2.status_code == 200, d2.text
        assert not (workspaces / sid2).exists()
        assert mgr.get_council(sid2) is None

        # 5. Symlinked workspace refused
        outside = tmp_path / "outside_keep"
        outside.mkdir()
        (outside / "sentinel.txt").write_text("safe", encoding="utf-8")
        sym_dir = workspaces / "sym_council"
        sym_dir.symlink_to(outside)
        d_sym = client.delete("/api/sessions/sym_council")
        assert d_sym.status_code == 400
        assert (outside / "sentinel.txt").exists()

        asyncio.run(mgr.shutdown_all())
