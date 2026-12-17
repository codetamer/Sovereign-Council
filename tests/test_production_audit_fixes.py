"""Integration regression tests covering Wave-1 and Wave-2 production audit invariants.

Verifies:
1. Zero 2x LLM cost billing (`_record_cost` + `log_event(charge_cost=False)`) & unlimited `budget_limit_usd=0.0` consistency.
2. Private `<memory_checkpoint>` stripped from public board posts while persisted privately.
3. `git_commit_sha` logged on edits + `fork_session` restoring historical commit (`git checkout -B master <sha>`) & excluding future seats' `private/` dirs.
4. `import bridge_sdk` working inside `run_command` / `SandboxRunner` & `.git` writes blocked by `resolve_scope_path`.
5. FastAPI `GET /api/sessions/{sid}/events?tail=true`, `WS Origin` check, `/stage/` `sandbox` CSP + `no-cache`, and coordinator `ORDER BY id DESC` pagination across restarts.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any, Dict, List
from unittest.mock import patch

import httpx
import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from orchestrator.coordinator import ControlPlaneCoordinator
from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger
from orchestrator.main import app, init_session_db, init_workspace_dirs
from orchestrator.providers import LLMResponse, ToolCall
from orchestrator.sandbox import SandboxConfig, SandboxRunner
from orchestrator.storage import AsyncStorage, SeatRecord, Storage
from orchestrator.tools import SecurityError, dispatch_tool, resolve_scope_path
from orchestrator.watchdog import Watchdog


# ---------------------------------------------------------------------------
# 1. Zero 2x LLM Cost Billing & Unlimited budget_limit_usd=0.0 Consistency
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_no_double_cost_billing_and_unlimited_budget_consistency(tmp_path: Path):
    """Verify turns with thoughts/tools bill exactly 1x and budget_limit_usd=0.0 is unlimited."""
    db_path = tmp_path / "council.db"
    ws_dir = tmp_path / "ws"
    (ws_dir / "shared").mkdir(parents=True)
    (ws_dir / "private" / "seat_1").mkdir(parents=True)

    storage = AsyncStorage(str(db_path), session_id="sess_cost")
    await storage.init_db()
    await storage.create_session(
        id="sess_cost",
        title="Cost Billing Test",
        objective="Verify exact 1x billing",
        budget_limit_usd=1.0,
    )
    await storage.upsert_seat(
        SeatRecord("seat_1", "sess_cost", "Auditor", "mock", "mock-cost", "Audits costs")
    )

    turn_idx = 0

    class _FakeAdapter:
        async def generate(self, model_id, system_prompt, messages, tools, config):
            nonlocal turn_idx
            turn_idx += 1
            if turn_idx == 1:
                return LLMResponse(
                    content="Turn 1 public update.",
                    thought="Internal reasoning step 1",
                    tool_calls=[],
                    input_tokens=1000,
                    cached_tokens=0,
                    output_tokens=500,
                    cost_usd=0.75,
                )
            return LLMResponse(
                content="Turn 2 pushes past budget.",
                thought="Internal reasoning step 2",
                tool_calls=[],
                input_tokens=1000,
                cached_tokens=0,
                output_tokens=500,
                cost_usd=0.50,
            )

    engine = CouncilEngine(workspace_dir=ws_dir, storage=storage)

    with patch("orchestrator.engine.get_provider_adapter", return_value=_FakeAdapter()):
        await engine.start_session("sess_cost")
        # Step 1 (Tick 0): cost = 0.75 (< 1.0 limit); must NOT be billed 2x (1.50)!
        await asyncio.sleep(0.15)

        sess_after_1 = await storage.get_session("sess_cost")
        seat_after_1 = await storage.get_seat("seat_1", "sess_cost")
        assert sess_after_1 is not None and seat_after_1 is not None
        assert sess_after_1.total_cost_usd == pytest.approx(0.75, abs=1e-6)
        assert seat_after_1.total_cost_usd == pytest.approx(0.75, abs=1e-6)
        assert sess_after_1.status != "BUDGET_PAUSED"

        events_1 = await storage.get_events("sess_cost")
        thought_evs = [e for e in events_1 if e.event_type == "THOUGHT"]
        assert len(thought_evs) == 1
        assert thought_evs[0].cost_usd == pytest.approx(0.75, abs=1e-6)

        # Step 2: +0.50 -> 1.25 >= 1.0 -> transitions to BUDGET_PAUSED
        await engine.step_session("sess_cost")
        await asyncio.sleep(0.15)

        sess_after_2 = await storage.get_session("sess_cost")
        assert sess_after_2 is not None
        assert sess_after_2.total_cost_usd == pytest.approx(1.25, abs=1e-6)
        assert sess_after_2.status == "BUDGET_PAUSED"

    await engine.shutdown()

    # Unlimited budget_limit_usd=0.0 consistency across Storage, Watchdog, and Engine
    unlim_db = tmp_path / "unlim.db"
    unlim_storage = AsyncStorage(str(unlim_db), session_id="sess_unlim")
    await unlim_storage.init_db()
    await unlim_storage.create_session(
        id="sess_unlim",
        title="Unlimited Budget Test",
        objective="Ensure 0.0 never trips budget pause",
        budget_limit_usd=0.0,
    )
    await unlim_storage.upsert_seat(
        SeatRecord("seat_1", "sess_unlim", "Worker", "mock", "mock-unlim", "Work")
    )

    cost_res = await unlim_storage.record_cost("sess_unlim", "seat_1", cost_usd=250.0)
    assert cost_res["is_budget_exceeded"] is False
    assert cost_res["budget_limit_usd"] == 0.0

    await unlim_storage.log_event(
        session_id="sess_unlim",
        wave_id=1,
        seat_id="seat_1",
        event_type="BOARD_POST",
        visibility="PUBLIC",
        payload={"content": "Heavy spend ok"},
        cost_usd=250.0,
        charge_cost=True,
    )
    unlim_sess = await unlim_storage.get_session("sess_unlim")
    assert unlim_sess is not None
    assert unlim_sess.total_cost_usd == pytest.approx(500.0, abs=1e-6)
    assert unlim_sess.is_budget_exceeded is False
    assert unlim_sess.status != "BUDGET_PAUSED"

    wd = Watchdog()
    wd_status = await wd.evaluate("sess_unlim", unlim_storage)
    assert wd_status.is_budget_exceeded is False
    assert wd_status.budget_limit_usd == 0.0


# ---------------------------------------------------------------------------
# 2. Private <memory_checkpoint> Stripped from Public Board
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_private_memory_checkpoint_stripped_from_public_board(tmp_path: Path):
    """Verify <memory_checkpoint> blocks are stripped from BOARD_POSTs and stored privately."""
    db_path = tmp_path / "council.db"
    ws_dir = tmp_path / "ws"
    (ws_dir / "shared").mkdir(parents=True)
    (ws_dir / "private" / "seat_1").mkdir(parents=True)

    storage = AsyncStorage(str(db_path), session_id="sess_ckpt")
    await storage.init_db()
    await storage.create_session("sess_ckpt", "Checkpoint Privacy", "Verify no leak")
    await storage.upsert_seat(
        SeatRecord("seat_1", "sess_ckpt", "Analyst", "mock", "mock-ckpt", "Analyzes privately")
    )

    responses = [
        LLMResponse(
            content=(
                "Public architecture conclusion.\n"
                "<memory_checkpoint>Private suspicion: seat_2 is drifting.</memory_checkpoint>"
            ),
            tool_calls=[],
        ),
        LLMResponse(
            content="<memory_checkpoint>Purely private checkpoint only.</memory_checkpoint>",
            tool_calls=[],
        ),
    ]
    call_idx = 0

    class _FakeAdapter:
        async def generate(self, model_id, system_prompt, messages, tools, config):
            nonlocal call_idx
            resp = responses[min(call_idx, len(responses) - 1)]
            call_idx += 1
            return resp

    engine = CouncilEngine(workspace_dir=ws_dir, storage=storage)
    with patch("orchestrator.engine.get_provider_adapter", return_value=_FakeAdapter()):
        await engine.start_session("sess_ckpt")
        await asyncio.sleep(0.15)

        events_1 = await storage.get_events("sess_ckpt")
        board_posts_1 = [e for e in events_1 if e.event_type == "BOARD_POST"]
        private_thoughts_1 = [
            e for e in events_1 if e.event_type == "THOUGHT" and e.visibility == "PRIVATE"
        ]

        assert len(board_posts_1) == 1
        pub_text = board_posts_1[0].payload.get("message") or board_posts_1[0].payload.get("content", "")
        assert "Public architecture conclusion." in pub_text
        assert "<memory_checkpoint>" not in pub_text
        assert "Private suspicion" not in pub_text

        assert any("Private suspicion: seat_2 is drifting." in str(t.payload) for t in private_thoughts_1)
        seat = await storage.get_seat("seat_1", "sess_ckpt")
        assert seat is not None
        assert "Private suspicion: seat_2 is drifting." in (seat.memory_checkpoint_text or "")

        # Turn 2: response has ONLY a <memory_checkpoint> block -> zero new BOARD_POSTs
        await engine.step_session("sess_ckpt")
        await asyncio.sleep(0.15)

        events_2 = await storage.get_events("sess_ckpt")
        board_posts_2 = [e for e in events_2 if e.event_type == "BOARD_POST"]
        assert len(board_posts_2) == 1  # No second public post emitted!

        seat_2 = await storage.get_seat("seat_1", "sess_ckpt")
        assert seat_2 is not None
        assert "Purely private checkpoint only." in (seat_2.memory_checkpoint_text or "")

    await engine.shutdown()


# ---------------------------------------------------------------------------
# 3. git_commit_sha Logged on Edits + fork_session Checkout & Private Exclusion
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_git_commit_sha_logged_and_fork_restores_commit_and_excludes_future_private():
    """Verify write_file commits log git_commit_sha and fork_session restores master@sha
    while excluding future seats' private/ directories.
    """
    tmp = tempfile.mkdtemp(prefix="audit_fork_")
    try:
        ws_root = Path(tmp) / "workspaces"
        src_sid = "sess_src_git"
        fork_sid = "sess_fork_git"
        src_ws = ws_root / src_sid
        (src_ws / "shared").mkdir(parents=True)
        (src_ws / "private" / "seat_1").mkdir(parents=True)

        ledger = GitLedger(src_ws / "shared")
        ledger.auto_init()

        storage = AsyncStorage(str(src_ws / "council.db"), session_id=src_sid)
        await storage.init_db()
        await storage.create_session(src_sid, "Git Fork Audit", "Verify historical git fork")
        await storage.upsert_seat(
            SeatRecord("seat_1", src_sid, "Builder", "mock", "mock-git", "Writes files", joined_at_seq_id=0)
        )

        turn_num = 0

        class _FakeGitAdapter:
            async def generate(self, model_id, system_prompt, messages, tools, config):
                nonlocal turn_num
                turn_num += 1
                # Determine whether this is inside a tool-calling loop by inspecting last message
                last_role = messages[-1].get("role") if messages else ""
                if turn_num == 1:
                    return LLMResponse(
                        content="",
                        tool_calls=[
                            ToolCall(
                                id="tc_v1",
                                name="write_file",
                                arguments={"scope": "shared", "path": "app.py", "content": "VERSION = 1\n"},
                            )
                        ],
                    )
                if turn_num == 2 and last_role == "tool":
                    return LLMResponse(content="Committed v1.", tool_calls=[])
                if turn_num == 3:
                    import hashlib
                    v1_sha = hashlib.sha256(b"VERSION = 1\n").hexdigest()
                    return LLMResponse(
                        content="",
                        tool_calls=[
                            ToolCall(
                                id="tc_v2",
                                name="write_file",
                                arguments={
                                    "scope": "shared",
                                    "path": "app.py",
                                    "content": "VERSION = 2\n",
                                    "base_sha256": v1_sha,
                                },
                            ),
                            ToolCall(
                                id="tc_future",
                                name="write_file",
                                arguments={"scope": "shared", "path": "future_only.py", "content": "FUTURE = True\n"},
                            ),
                        ],
                    )
                return LLMResponse(content="Committed v2.", tool_calls=[])

        engine = CouncilEngine(workspace_dir=src_ws, storage=storage, git_ledger=ledger)
        with patch("orchestrator.engine.get_provider_adapter", return_value=_FakeGitAdapter()):
            await engine.start_session(src_sid)
            await asyncio.sleep(0.2)

            events_v1 = await storage.get_events(src_sid)
            git_commits_1 = [e for e in events_v1 if e.event_type == "GIT_COMMIT"]
            tool_results_1 = [e for e in events_v1 if e.event_type == "TOOL_RESULT"]
            assert len(git_commits_1) == 1
            sha_v1 = git_commits_1[0].git_commit_sha
            assert sha_v1 and len(sha_v1) >= 7
            assert tool_results_1[0].git_commit_sha == sha_v1
            fork_seq = max(e.seq_id for e in events_v1)

            # Hot-add future seat AFTER fork_seq and give it private files
            await storage.upsert_seat(
                SeatRecord(
                    "seat_2",
                    src_sid,
                    "Future Seat",
                    "mock",
                    "mock-future",
                    "Joined later",
                    joined_at_seq_id=fork_seq + 1,
                )
            )
            (src_ws / "private" / "seat_2").mkdir(parents=True, exist_ok=True)
            (src_ws / "private" / "seat_2" / "secret_notes.txt").write_text("future secret", encoding="utf-8")

            # Advance parent timeline to v2
            await engine.step_session(src_sid)
            await asyncio.sleep(0.2)

        await engine.shutdown()

        # Confirm parent HEAD has v2 + future_only.py
        assert "VERSION = 2" in (src_ws / "shared" / "app.py").read_text(encoding="utf-8")
        assert (src_ws / "shared" / "future_only.py").exists()

        # Fork back to fork_seq (v1)
        fork_rec = await storage.fork_session(
            session_id=src_sid,
            target_seq_id=fork_seq,
            new_session_id=fork_sid,
            base_workspace_dir=ws_root,
        )
        assert fork_rec == fork_sid

        fork_ws = ws_root / fork_sid
        fork_shared = fork_ws / "shared"

        # 1) master branch checked out (not detached HEAD) at sha_v1
        branch_res = subprocess.run(
            ["git", "branch", "--show-current"],
            cwd=str(fork_shared),
            capture_output=True,
            text=True,
            check=True,
        )
        assert branch_res.stdout.strip() == "master"

        head_res = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(fork_shared),
            capture_output=True,
            text=True,
            check=True,
        )
        assert head_res.stdout.strip() == sha_v1

        # 2) Shared files match v1 and exclude future_only.py
        assert (fork_shared / "app.py").read_text(encoding="utf-8") == "VERSION = 1\n"
        assert not (fork_shared / "future_only.py").exists()

        # 3) Future seat_2 excluded from both DB and private/ directory
        assert not (fork_ws / "private" / "seat_2").exists()
        assert (fork_ws / "private" / "seat_1").is_dir()
        fork_storage = AsyncStorage(str(fork_ws / "council.db"), session_id=fork_sid)
        fork_seats = await fork_storage.get_seats(fork_sid)
        assert [s.id for s in fork_seats] == ["seat_1"]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------------------
# 4. import bridge_sdk in Sandbox run_command & .git Writes Blocked
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_sandbox_import_bridge_sdk_and_git_write_blocked(temp_workspace: Path):
    """Verify `import bridge_sdk` works in sandbox run_command and `.git` paths are blocked."""
    # 4a. SandboxRunner (both real/auto and fallback mode) can import bridge_sdk
    cmd = (
        "python3 -c \"import bridge_sdk; "
        "from bridge_sdk.council_bridge import CouncilBridge; "
        "print('BRIDGE_SDK_OK')\""
    )

    runner_auto = SandboxRunner()
    res_auto = await runner_auto.execute(
        cmd=cmd,
        session_id="sess_sbx",
        seat_id="seat_1",
        cwd_scope="shared",
        workspace_dir=temp_workspace,
        seq_id=1,
    )
    assert res_auto.exit_code == 0, f"Sandbox auto failed: {res_auto.output}"
    assert "BRIDGE_SDK_OK" in res_auto.output

    runner_fb = SandboxRunner(force_fallback=True)
    res_fb = await runner_fb.execute(
        cmd=cmd,
        session_id="sess_sbx_fb",
        seat_id="seat_1",
        cwd_scope="shared",
        workspace_dir=temp_workspace,
        seq_id=2,
    )
    assert res_fb.exit_code == 0, f"Sandbox fallback failed: {res_fb.output}"
    assert "BRIDGE_SDK_OK" in res_fb.output

    # Also verify dispatch_tool(..., "run_command", ...)
    tool_res = dispatch_tool(
        temp_workspace,
        "seat_1",
        "run_command",
        {"cmd": cmd, "cwd_scope": "shared"},
        seq_id=3,
    )
    assert tool_res["exit_code"] == 0
    assert "BRIDGE_SDK_OK" in tool_res["output"]

    # 4b. .git writes blocked by resolve_scope_path and write_file/patch_file
    for bad_rel in (".git", ".git/config", ".git/hooks/pre-commit", "/workspace/shared/.git/HEAD"):
        with pytest.raises(SecurityError, match=r"\.git"):
            resolve_scope_path(temp_workspace, "seat_1", "shared", bad_rel)

    git_write_res = dispatch_tool(
        temp_workspace,
        "seat_1",
        "write_file",
        {"scope": "shared", "path": ".git/HEAD", "content": "ref: refs/heads/pwn\n"},
    )
    assert git_write_res["status"] == "error"
    assert ".git" in git_write_res["message"]


# ---------------------------------------------------------------------------
# 5. FastAPI tail=true, WS Origin Check, /stage/ Sandbox CSP & Coordinator Pagination
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_fastapi_tail_ws_origin_stage_csp_and_coordinator_pagination(temp_workspace: Path, monkeypatch):
    """Verify HTTP/WS hardening and coordinator ORDER BY id DESC pagination across restarts."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_http_audit"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = test_workspaces / sid / "council.db"

    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="HTTP Audit", objective="Audit endpoints")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Seat 1", "mock", "m1", "Role 1"))

    # Insert 6 events (seq_id 1..6)
    for i in range(1, 7):
        storage.log_event(
            session_id=sid,
            wave_id=1,
            seat_id="seat_1",
            event_type="BOARD_POST",
            visibility="PUBLIC",
            payload={"content": f"Message {i}"},
        )

    # Create a real /shared/web/index.html for /stage/ check
    stage_index = test_workspaces / sid / "shared" / "web" / "index.html"
    stage_index.parent.mkdir(parents=True, exist_ok=True)
    stage_index.write_text("<html><body><h1>Live Stage</h1></body></html>", encoding="utf-8")

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 5a. GET /api/sessions/{sid}/events?tail=true returns newest N in ascending order
        res_tail = await client.get(f"/api/sessions/{sid}/events?tail=true&limit=3")
        assert res_tail.status_code == 200
        tail_events = res_tail.json()
        assert [e["seq_id"] for e in tail_events] == [4, 5, 6]
        assert [e["payload"]["content"] for e in tail_events] == ["Message 4", "Message 5", "Message 6"]

        # 5b. /stage/{sid}/ returns sandbox CSP and no-cache headers
        res_stage = await client.get(f"/stage/{sid}/")
        assert res_stage.status_code == 200
        csp = res_stage.headers.get("content-security-policy", "")
        assert "sandbox" in csp
        assert "allow-scripts" in csp
        assert "frame-ancestors 'self'" in csp
        assert "no-cache" in res_stage.headers.get("cache-control", "")
        assert "no-store" in res_stage.headers.get("cache-control", "")
        assert res_stage.headers.get("pragma") == "no-cache"

    # 5c. WebSocket Origin check (reject external origin, allow localhost/127.0.0.1)
    with TestClient(app) as ws_client:
        with pytest.raises(WebSocketDisconnect):
            with ws_client.websocket_connect(
                f"/ws/{sid}",
                headers={"Origin": "https://evil.attacker.example"},
            ):
                pass

        with pytest.raises(WebSocketDisconnect):
            with ws_client.websocket_connect(
                "/ws/coordinator",
                headers={"Origin": "https://evil.attacker.example"},
            ):
                pass

        with ws_client.websocket_connect(
            f"/ws/{sid}",
            headers={"Origin": "http://127.0.0.1:8000"},
        ) as ws:
            ack = json.loads(ws.receive_text())
            assert ack["type"] == "CONNECTED"
            assert ack["session_id"] == sid

    # 5d. Coordinator ORDER BY id DESC pagination across simulated restart
    coord_db = test_workspaces / "coordinator.db"
    coord_1 = ControlPlaneCoordinator(db_path=coord_db)
    for i in range(1, 9):
        role = "user" if i % 2 == 1 else "assistant"
        await coord_1.record_message(role=role, content=f"coord_msg_{i}", active_session_id=sid)

    # Simulate process restart with a fresh coordinator instance (empty in-memory state)
    coord_2 = ControlPlaneCoordinator(db_path=coord_db)
    assert coord_2._memory_messages == []

    recent = await coord_2.get_history(active_session_id=sid, limit=3)
    assert [m["content"] for m in recent] == ["coord_msg_6", "coord_msg_7", "coord_msg_8"]
    assert recent[0]["id"] < recent[1]["id"] < recent[2]["id"]
