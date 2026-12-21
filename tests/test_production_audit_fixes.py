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


# ---------------------------------------------------------------------------
# 6. Unified Thinking Level Forwarding, 400 Fallback & Session/Seat API
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_thinking_level_forwarding_and_fallback(monkeypatch):
    """Verify Anthropic/OpenAI-compatible thinking_level translation, 400 fallback, and REST endpoint."""
    from orchestrator.main import get_council_manager
    from orchestrator.providers import (
        AnthropicAdapter,
        OpenAICompatibleAdapter,
        normalize_thinking_level,
    )

    assert normalize_thinking_level("HIGH") == "high"
    assert normalize_thinking_level("XHIGH") == "xhigh"
    assert normalize_thinking_level("unknown-mode", default="auto") == "auto"

    anthropic_payloads: List[Dict[str, Any]] = []

    def anthropic_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        anthropic_payloads.append(body)
        return httpx.Response(
            200,
            json={
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": "OK"}],
                "usage": {"input_tokens": 10, "output_tokens": 2},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(anthropic_handler)) as client:
        ant = AnthropicAdapter(api_key="test-ant", client=client)
        await ant.generate(
            "claude-sonnet-4-6",
            "sys",
            [{"role": "user", "content": "hi"}],
            [],
            {"thinking_level": "high"},
        )
        await ant.generate(
            "claude-sonnet-4-6",
            "sys",
            [{"role": "user", "content": "hi"}],
            [],
            {"thinking_level": "off"},
        )

    assert anthropic_payloads[0]["thinking"]["type"] == "enabled"
    assert anthropic_payloads[0]["thinking"]["budget_tokens"] >= 8000
    assert anthropic_payloads[0]["temperature"] == 1.0
    assert anthropic_payloads[0]["max_tokens"] >= 16384
    assert anthropic_payloads[1]["thinking"] == {"type": "disabled"}

    openai_payloads: List[Dict[str, Any]] = []
    call_count = 0

    def openai_handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        body = json.loads(request.content.decode("utf-8"))
        openai_payloads.append(body)
        if call_count == 1:
            return httpx.Response(
                400,
                json={"error": {"message": "Unsupported reasoning_effort 'xhigh'"}},
            )
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "Recovered"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 8, "completion_tokens": 4},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(openai_handler)) as client:
        oai = OpenAICompatibleAdapter(
            base_url="https://api.example.test/v1",
            api_key="test-oai",
            client=client,
            provider_name="openai",
        )
        resp = await oai.generate(
            "o3-mini",
            "sys",
            [{"role": "user", "content": "hi"}],
            [],
            {"thinking_level": "xhigh"},
        )

    assert resp.content == "Recovered"
    assert resp.finish_reason == "stop"
    assert openai_payloads[0]["reasoning_effort"] == "xhigh"
    # Automatic step-down or strip fallback succeeds cleanly without raising
    assert len(openai_payloads) >= 2
    assert openai_payloads[-1].get("reasoning_effort") != "xhigh"

    # REST endpoint + CouncilManager persistence check (short tmp dir for AF_UNIX path limit)
    mgr = get_council_manager()
    with tempfile.TemporaryDirectory(prefix="tk_") as td:
        test_ws = Path(td) / "ws"
        test_ws.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_ws)
        old_mgr_ws = mgr.workspaces_dir
        mgr.workspaces_dir = test_ws
        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="Thinking API Test",
                objective="Verify thinking persistence",
                budget_usd=1.0,
                seats=[
                    {
                        "id": "seat_1",
                        "display_name": "Architect",
                        "provider": "mock",
                        "model_id": "mock-v1",
                        "role_brief": "Builds systems.",
                    }
                ],
                start_immediately=False,
            )
            sid = rt.session_id
            st = rt.storage

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                res_sess = await client.post(
                    f"/api/sessions/{sid}/thinking",
                    json={"thinking_level": "high"},
                )
                assert res_sess.status_code == 200
                assert res_sess.json()["thinking_level"] == "high"

                res_seat = await client.post(
                    f"/api/sessions/{sid}/thinking",
                    json={"thinking_level": "off", "seat_id": "seat_1"},
                )
                assert res_seat.status_code == 200
                assert res_seat.json()["thinking_level"] == "off"

            reloaded_sess = await st.get_session(sid)
            reloaded_seat = await st.get_seat("seat_1", sid)
            assert reloaded_sess is not None and reloaded_seat is not None
            assert reloaded_sess.config.get("thinking_level") == "high"
            assert reloaded_seat.config.get("thinking_level") == "off"
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_mgr_ws


# ---------------------------------------------------------------------------
# 7. Premature Parked Regression: Thinking Truncation Retry & Step Wrap-Up
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_engine_thinking_truncation_retry_and_step_wrapup(tmp_path: Path):
    """Verify thinking-only length truncation retries cleanly and tool-bursts get a wrap-up post."""
    # Case A: Model exhausts tokens inside thought with empty content/tools -> must retry with boosted max_tokens
    ws_a = tmp_path / "ws_a"
    (ws_a / "shared").mkdir(parents=True)
    (ws_a / "private" / "seat_a").mkdir(parents=True)
    st_a = AsyncStorage(str(ws_a / "council.db"), session_id="sess_trunc")
    await st_a.init_db()
    await st_a.create_session(
        id="sess_trunc",
        title="Truncation Retry",
        objective="Never park silently on reasoning length exhaustion",
        budget_limit_usd=5.0,
        config={"thinking_level": "high"},
    )
    await st_a.upsert_seat(
        SeatRecord("seat_a", "sess_trunc", "Thinker", "mock", "mock-think", "Deep thinker")
    )

    seen_configs: List[Dict[str, Any]] = []
    attempt = 0

    class _TruncatingAdapter:
        async def generate(self, model_id, system_prompt, messages, tools, config):
            nonlocal attempt
            attempt += 1
            seen_configs.append(dict(config or {}))
            if attempt == 1:
                return LLMResponse(
                    content="",
                    thought="Very long reasoning trace cut off before tool call...",
                    tool_calls=[],
                    finish_reason="length",
                    input_tokens=100,
                    output_tokens=4096,
                    cost_usd=0.01,
                )
            return LLMResponse(
                content="Published after boosted retry.",
                thought="Short summary.",
                tool_calls=[],
                finish_reason="stop",
                input_tokens=120,
                output_tokens=40,
                cost_usd=0.01,
            )

    engine_a = CouncilEngine(workspace_dir=ws_a, storage=st_a)
    with patch("orchestrator.engine.get_provider_adapter", return_value=_TruncatingAdapter()):
        await engine_a.start_session("sess_trunc")
        await asyncio.sleep(0.25)

    events_a = await st_a.get_events("sess_trunc")
    public_posts_a = [e for e in events_a if e.event_type == "BOARD_POST"]
    assert attempt >= 2
    assert any("Published after boosted retry." in str(e.payload.get("message", "")) for e in public_posts_a)
    assert seen_configs[1].get("max_tokens", 0) >= 32768

    # Case B: Seat hits max_tool_steps_per_turn=2 doing reads without posting -> gets wrap-up turn
    ws_b = tmp_path / "ws_b"
    (ws_b / "shared").mkdir(parents=True)
    (ws_b / "private" / "seat_b").mkdir(parents=True)
    (ws_b / "shared" / "spec.txt").write_text("Important spec", encoding="utf-8")
    st_b = AsyncStorage(str(ws_b / "council.db"), session_id="sess_wrapup")
    await st_b.init_db()
    await st_b.create_session(
        id="sess_wrapup",
        title="Step Wrap-Up",
        objective="Wrap up cleanly after reading files",
        budget_limit_usd=5.0,
        config={"max_tool_steps_per_turn": 2},
    )
    await st_b.upsert_seat(
        SeatRecord("seat_b", "sess_wrapup", "Builder", "mock", "mock-build", "Builds from spec")
    )

    tool_lists_seen: List[List[str]] = []
    call_b = 0

    class _ToolBurstAdapter:
        async def generate(self, model_id, system_prompt, messages, tools, config):
            nonlocal call_b
            call_b += 1
            tool_lists_seen.append([t.get("function", t)["name"] for t in tools])
            if call_b <= 2:
                return LLMResponse(
                    content="",
                    thought="Reading spec...",
                    tool_calls=[
                        ToolCall(
                            id=f"tc_{call_b}",
                            name="read_file",
                            arguments={"scope": "shared", "path": "spec.txt"},
                        )
                    ],
                    finish_reason="tool_calls",
                )
            return LLMResponse(
                content="",
                thought="Now publishing findings.",
                tool_calls=[
                    ToolCall(
                        id="tc_wrap",
                        name="post_board",
                        arguments={"message": "Wrap-up report published cleanly."},
                    )
                ],
                finish_reason="tool_calls",
            )

    engine_b = CouncilEngine(workspace_dir=ws_b, storage=st_b, max_tool_steps_per_turn=2)
    with patch("orchestrator.engine.get_provider_adapter", return_value=_ToolBurstAdapter()):
        await engine_b.start_session("sess_wrapup")
        await asyncio.sleep(0.25)

    events_b = await st_b.get_events("sess_wrapup")
    public_posts_b = [e for e in events_b if e.event_type == "BOARD_POST"]
    assert call_b == 3
    # Wrap-up turn restricts tools strictly to communication tools (no read_file/write_file)
    assert "read_file" not in tool_lists_seen[2]
    assert "post_board" in tool_lists_seen[2]
    assert any("Wrap-up report published cleanly." in str(e.payload.get("message", "")) for e in public_posts_b)


# ---------------------------------------------------------------------------
# 8. Coordinator Full Management, DM/Broadcast Parity & Private Diagnostics
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_coordinator_full_management_dm_broadcast_and_diagnostics():
    """Verify Coordinator retains 10 tools while gaining full management, diagnostics, thinking, and Observer broadcast."""
    from orchestrator.coordinator import CONTROL_PLANE_TOOLS, ControlPlaneCoordinator
    from orchestrator.manager import CouncilManager

    assert len(CONTROL_PLANE_TOOLS) == 10

    with tempfile.TemporaryDirectory(prefix="cd_") as td:
        base_dir = Path(td)
        ws_dir = base_dir / "ws"
        arenas_dir = base_dir / "ar"
        ws_dir.mkdir(parents=True, exist_ok=True)
        arenas_dir.mkdir(parents=True, exist_ok=True)

        mgr = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
        coord = ControlPlaneCoordinator(
            manager=mgr,
            provider_name="mock",
            model_id="mock-v1",
            arenas_dir=arenas_dir,
            db_path=ws_dir / "coordinator.db",
        )
        mgr.set_coordinator(coord)

        try:
            created = await coord.create_council(
                lifecycle_mode="mission",
                name="Full Management Test",
                objective="Verify full coordinator parity, diagnostics, thinking levels, and room broadcast.",
                budget_usd=12.0,
                thinking_level="high",
                seats=[
                    {
                        "display_name": "Architect",
                        "provider": "mock",
                        "model_id": "mock-v1",
                        "role_brief": "Inspect system invariants empirically. Verify every runtime claim against stored logs. Your private thoughts and /private/ workspace belong strictly to you.",
                    },
                    {
                        "display_name": "Auditor",
                        "provider": "mock",
                        "model_id": "mock-v1",
                        "role_brief": "Challenge weak assumptions with reproducible checks. Demand concrete evidence. Your private thoughts and /private/ workspace belong strictly to you.",
                    },
                ],
            )
            assert created["status"] == "created"
            sid = created["session_id"]
            await asyncio.sleep(0.1)

            rt = mgr.get_council(sid)
            assert rt is not None
            sess_rec = await rt.storage.get_session(sid)
            assert sess_rec is not None
            assert sess_rec.config.get("thinking_level") == "high"
            seats = await rt.storage.get_seats(sid)
            seat_id = seats[0].id

            # Seed a private diagnostic file + thought + tool error
            priv_file = rt.workspace_dir / "private" / seat_id / "scratch.txt"
            priv_file.parent.mkdir(parents=True, exist_ok=True)
            priv_file.write_text("private scratch note v1", encoding="utf-8")
            await rt.storage.log_event(
                session_id=sid,
                wave_id=1,
                seat_id=seat_id,
                event_type="THOUGHT",
                visibility="PRIVATE",
                target_seats=[seat_id],
                payload={"content": "Private diagnostic reasoning trace"},
            )

            # Diagnostic inspect + read_file
            diag = await coord.inspect_council(
                session_id=sid,
                detail_level="diagnostic",
                seat_id=seat_id,
                include_private_diagnostics=True,
                read_file={"scope": "private", "seat_id": seat_id, "path": "scratch.txt"},
            )
            assert diag["status"] in ("RUNNING", "PAUSED")
            assert diag["thinking_level"] == "high"
            assert "scratch.txt" in (diag.get("seat_private_files", {}).get(seat_id, []))
            assert "private scratch note v1" in (diag.get("file_preview", {}).get("content", ""))
            assert any("Private diagnostic reasoning trace" in str(ev) for ev in diag.get("private_diagnostics", []))

            # Traversal protection
            trav = await coord.inspect_council(
                session_id=sid,
                read_file={"scope": "shared", "path": "../../etc/passwd"},
            )
            assert "error" in (trav.get("file_preview") or {})

            # Control actions: set_thinking_level, set_seat_model, step
            res_think = await coord.control_council(
                sid, "set_thinking_level", {"thinking_level": "xhigh", "seat_id": seat_id}
            )
            assert res_think["status"] == "success"
            seat_after_think = await rt.storage.get_seat(seat_id, sid)
            assert seat_after_think.config.get("thinking_level") == "xhigh"

            res_model = await coord.control_council(
                sid, "set_seat_model", {"seat_id": seat_id, "provider": "mock", "model_id": "mock-v2"}
            )
            assert res_model["status"] == "success"
            seat_after_model = await rt.storage.get_seat(seat_id, sid)
            assert seat_after_model.model_id == "mock-v2"

            res_step = await coord.control_council(sid, "step", 1)
            assert res_step["status"] == "success"

            # Observer broadcast via relay_user_dm('all')
            res_bcast = await coord.relay_user_dm(
                session_id=sid,
                target_seat_id="all",
                message="Observer directive via coordinator",
                visibility="public",
            )
            assert res_bcast["status"] == "broadcasted"
            assert res_bcast["visibility"] == "public"

            board_evs = await rt.storage.get_events(sid)
            assert any(
                "Observer directive via coordinator" in str(e.payload.get("message", e.payload.get("content", "")))
                for e in board_evs
            )
        finally:
            await mgr.shutdown_all()


# ---------------------------------------------------------------------------
# 9. Cold-Restart Recovery of RUNNING Councils with Parked Seats
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_startup_recovery_pauses_stalled_running_with_no_interrupted_seats():
    """Verify RUNNING sessions with wave > 0 and all seats PARKED recover as PAUSED (not phantom RUNNING) and wake cleanly on resume."""
    from orchestrator.manager import CouncilManager

    with tempfile.TemporaryDirectory(prefix="rec_") as td:
        base_dir = Path(td)
        ws_dir = base_dir / "ws"
        ws_dir.mkdir(parents=True, exist_ok=True)

        mgr1 = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
        rt = await mgr1.create_council(
            lifecycle_mode="mission",
            name="Stalled Running Recovery",
            objective="Recover stalled running council honestly as PAUSED and resume on Play.",
            seats=[{"id": "seat_1", "display_name": "Alpha", "provider": "mock", "model_id": "mock-v1"}],
            start_immediately=False,
        )
        sid = rt.session_id
        # Simulate Wave 1 completed and all seats PARKED while DB session status remained RUNNING at shutdown
        await rt.storage.log_event(
            session_id=sid,
            wave_id=1,
            seat_id="seat_1",
            event_type="BOARD_POST",
            visibility="PUBLIC",
            payload={"message": "Wave 1 complete."},
        )
        await rt.storage.update_seat_state("seat_1", "PARKED", session_id=sid)
        await rt.storage.update_session_status("RUNNING", session_id=sid)
        await mgr1.shutdown_all()
        # Simulate crash where SQLite row stayed RUNNING while all seats were already PARKED
        await rt.storage.update_session_status("RUNNING", session_id=sid)

        # Boot fresh manager
        mgr2 = CouncilManager(base_dir=base_dir, workspaces_dir=ws_dir)
        try:
            await mgr2.startup_recovery()
            rec_rt = mgr2.get_council(sid)
            assert rec_rt is not None
            sess_rec = await rec_rt.storage.get_session(sid)
            assert sess_rec is not None
            assert sess_rec.status == "PAUSED"
            assert rec_rt.metadata["status"] == "PAUSED"

            # Explicit resume wakes parked seats cleanly
            await mgr2.resume_council(sid)
            await asyncio.sleep(0.15)
            assert rec_rt.metadata["status"] == "RUNNING" or (await rec_rt.storage.get_session(sid)).status in ("RUNNING", "QUIET_PARKED")
        finally:
            await mgr2.shutdown_all()


# ---------------------------------------------------------------------------
# 10. Non-Waking @observer & @coordinator Mentions + Clean Stop Semantics
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_non_waking_observer_and_coordinator_mentions(tmp_path: Path):
    """Verify @observer / @coordinator board posts wake 0 peers unless peer seats or @all are tagged."""
    ws = tmp_path / "ws_obs"
    (ws / "shared").mkdir(parents=True)
    for s in ("seat_1", "seat_2", "seat_3"):
        (ws / "private" / s).mkdir(parents=True)
    st = AsyncStorage(str(ws / "council.db"), session_id="sess_obs")
    await st.init_db()
    await st.create_session(id="sess_obs", title="Mention Routing", objective="Route cleanly", budget_limit_usd=5.0)
    await st.upsert_seat(SeatRecord("seat_1", "sess_obs", "Architect", "mock", "m1", "Role 1"))
    await st.upsert_seat(SeatRecord("seat_2", "sess_obs", "Auditor", "mock", "m1", "Role 2"))
    await st.upsert_seat(SeatRecord("seat_3", "sess_obs", "Stylist", "mock", "m1", "Role 3"))

    broadcasts: List[Dict[str, Any]] = []

    async def capture_bcast(ev: Dict[str, Any]) -> None:
        broadcasts.append(ev)

    engine = CouncilEngine(workspace_dir=ws, storage=st, event_broadcaster=capture_bcast)
    seats = await st.list_seats("sess_obs")
    seat_infos = [engine._to_seat_info(s) for s in seats]

    # 1. queue_seat_wake drops non-seat control mentions while keeping real seats
    engine.queue_seat_wake("sess_obs", ["@observer", "coordinator", "user", "human", "@all", "@seat_2"])
    queued = engine._coalesce_queues.get("sess_obs", set())
    assert queued == {"seat_2"}
    engine._coalesce_queues.pop("sess_obs", None)
    if "sess_obs" in engine._coalesce_timer_tasks:
        engine._coalesce_timer_tasks.pop("sess_obs").cancel()

    # 2. Explicit mentions=['@observer'] -> 0 peer wakes
    bounce_t, posted = await engine._publish_board_post(
        session_id="sess_obs",
        wave_id=1,
        seat_id="seat_1",
        message="My review section is complete.",
        raw_mentions=["@observer"],
        seat_infos=seat_infos,
        cost_kwargs={"charge_cost": False},
    )
    assert bounce_t is None and posted is True
    assert engine._coalesce_queues.get("sess_obs", set()) == set()

    # 3. Prose-only '@coordinator @observer' -> 0 peer wakes + emits COORDINATOR_MENTION badge
    bounce_t2, posted2 = await engine._publish_board_post(
        session_id="sess_obs",
        wave_id=1,
        seat_id="seat_1",
        message="Reporting done to @coordinator and @observer cleanly.",
        raw_mentions=[],
        seat_infos=seat_infos,
        cost_kwargs={"charge_cost": False},
    )
    assert bounce_t2 is None and posted2 is True
    assert engine._coalesce_queues.get("sess_obs", set()) == set()
    assert any(b.get("type") == "COORDINATOR_MENTION" for b in broadcasts)

    # 4. Mixed '@observer @seat_2' -> wakes ONLY seat_2 (not seat_3!)
    bounce_t3, posted3 = await engine._publish_board_post(
        session_id="sess_obs",
        wave_id=1,
        seat_id="seat_1",
        message="FYI @observer — please verify @seat_2.",
        raw_mentions=[],
        seat_infos=seat_infos,
        cost_kwargs={"charge_cost": False},
    )
    assert bounce_t3 is None and posted3 is True
    assert engine._coalesce_queues.get("sess_obs", set()) == {"seat_2"}
    if "sess_obs" in engine._coalesce_timer_tasks:
        engine._coalesce_timer_tasks.pop("sess_obs").cancel()


# ---------------------------------------------------------------------------
# 11. Self-Stage SSRF Guard, Preview Path Translation & Screenshot Provenance
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_self_stage_ssrf_scope_and_preview_translation_and_screenshot_provenance(monkeypatch):
    """Verify BrowserHandler self-stage SSRF normalization, PreviewHandler path translation, and screenshot provenance."""
    from orchestrator.ipc_broker import BrowserHandler, PreviewHandler, _validate_public_url
    from bridge_sdk.council_bridge import CouncilBridge, PreviewClient

    # Force production loopback behavior (override PYTEST_CURRENT_TEST permissive branch inside BrowserHandler)
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    with tempfile.TemporaryDirectory(prefix="pv_") as td:
        ws = Path(td)
        shared_web = ws / "shared" / "web"
        shared_web.mkdir(parents=True)
        (shared_web / "index.html").write_text("<h1>Live</h1>", encoding="utf-8")

        gl = GitLedger(ws / "shared")
        gl.auto_init()
        head_sha = gl.auto_commit(seat_id="seat_1", message="Init web stage")

        preview = PreviewHandler(ws, session_id="sess_stage1")
        browser = BrowserHandler(ws, preview_handler=preview, allow_local_preview=True, session_id="sess_stage1")

        # 1. Self-stage URL permitted; traversal / api / foreign stage blocked cleanly
        assert await browser._validate_browser_url_async("http://127.0.0.1:8090/stage/sess_stage1/index.html") is None
        assert await browser._validate_browser_url_async("http://127.0.0.1:8090/stage/sess_stage1/../../api/sessions") is not None
        assert await browser._validate_browser_url_async("http://127.0.0.1:8090/api/sessions") is not None
        assert await browser._validate_browser_url_async("http://127.0.0.1:8090/stage/other_sess/index.html") is not None
        # Direct _validate_public_url check with session scoping
        assert await _validate_public_url(
            "http://127.0.0.1:8090/stage/sess_stage1/game.js",
            allow_loopback=True,
            allowed_loopback_ports=set(),
            allowed_loopback_stage_session="sess_stage1",
        ) is None

        # 2. PreviewHandler blocks private escape and translates /workspace/shared/web -> host shared/web + 127.0.0.1 bind
        bad_priv = await preview.start("python3 -m http.server 8877 --directory /workspace/private/secret", port=8877, seat_id="seat_1")
        assert bad_priv["status"] == "ERROR"

        started = await preview.start("python3 -m http.server 8878 --directory /workspace/shared/web", port=8878, seat_id="seat_1")
        try:
            assert started["status"] == "RUNNING"
            assert started.get("stage_url") == "/stage/sess_stage1/"
            assert started.get("url") == "http://127.0.0.1:8878"
            st_info = preview.status(seat_id="seat_1")
            assert st_info.get("running") is True
            assert st_info.get("stage_url") == "/stage/sess_stage1/"
        finally:
            await preview.stop(seat_id="seat_1")

        # 3. Screenshot returns git_head, sha256, size_bytes, console_errors, page_errors
        shot = await browser.screenshot(path="proof.png", seat_id="seat_1")
        assert shot["git_head"] == head_sha
        assert len(shot["sha256"]) == 64
        assert shot["size_bytes"] > 0
        assert isinstance(shot["console_errors"], list)
        assert isinstance(shot["page_errors"], list)

        # 4. PreviewClient.start bumps socket timeout >= 70.0s past 60s firewall wait
        seen_timeouts: List[Any] = []
        bridge = CouncilBridge(socket_path=str(ws / "run" / "dummy.sock"), timeout=60.0)
        with patch.object(bridge, "send_request", side_effect=lambda *a, **kw: (seen_timeouts.append(kw.get("timeout")), {"status": "RUNNING"})[1]):
            PreviewClient(bridge).start("python3 -m http.server 8879", port=8879)
        assert seen_timeouts and seen_timeouts[0] >= 70.0
        await browser.close()


# ---------------------------------------------------------------------------
# 12. SHA-256 Prefix Match, Exclusive Perf Lock, Live Tool Steps & Pillow
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_sha256_prefix_and_exclusive_perf_and_live_tool_steps_config(monkeypatch):
    """Verify >=8-hex base_sha256 matching, Pillow + exclusive_perf barrier, git show --stat, and /config updates."""
    import PIL
    from orchestrator.main import get_council_manager

    assert PIL.__version__

    with tempfile.TemporaryDirectory(prefix="t12_") as td:
        base_dir = Path(td)
        ws_dir = base_dir / "ws"
        ws_dir.mkdir(parents=True)
        shared = ws_dir / "shared"
        shared.mkdir()
        (ws_dir / "private" / "seat_1").mkdir(parents=True)

        gl = GitLedger(shared)
        gl.auto_init()

        # 1. >=8-hex base_sha256 prefix matching in write_file and patch_file; <8 rejected
        w1 = dispatch_tool(
            ws_dir, "seat_1", "write_file",
            {"scope": "shared", "path": "notes.md", "content": "line 1\n", "base_sha256": ""},
            git_ledger=gl,
        )
        assert w1["status"] == "success"
        full_sha = w1["sha256"]

        # Short (<8) prefix rejected as CONFLICT
        bad_patch = dispatch_tool(
            ws_dir, "seat_1", "patch_file",
            {"scope": "shared", "path": "notes.md", "search": "line 1", "replace": "line 2", "base_sha256": full_sha[:6]},
            git_ledger=gl,
        )
        assert bad_patch["status"] == "error" and bad_patch["code"] == "CONFLICT"

        # 8-char prefix succeeds
        ok_patch = dispatch_tool(
            ws_dir, "seat_1", "patch_file",
            {"scope": "shared", "path": "notes.md", "search": "line 1", "replace": "line 2", "base_sha256": full_sha[:8]},
            git_ledger=gl,
        )
        assert ok_patch["status"] == "success"
        new_sha = ok_patch["sha256"]

        # 10-char prefix on write_file overwrite succeeds
        ok_write = dispatch_tool(
            ws_dir, "seat_1", "write_file",
            {"scope": "shared", "path": "notes.md", "content": "line 3\n", "base_sha256": new_sha[:10]},
            git_ledger=gl,
        )
        assert ok_write["status"] == "success"

        # 2. git show --stat includes insertions/deletions line
        show_out = gl.show("HEAD")
        assert "notes.md" in show_out and ("insertion" in show_out or "deletion" in show_out)

        # 3. exclusive_perf barrier executes cleanly via HybridSemaphore & tools dispatch
        sr = SandboxRunner(ws_dir, force_fallback=True)
        perf_res = dispatch_tool(
            ws_dir, "seat_1", "run_command",
            {"cmd": "python3 -c 'import PIL; print(123)'", "exclusive_perf": True},
            sandbox_runner=sr,
            session_id="sess_perf",
        )
        assert perf_res["status"] == "success"
        assert "123" in perf_res["output"]
        assert perf_res.get("exclusive_perf_lock") is True

        # 4. POST /api/sessions/{sid}/config updates max_tool_steps_per_turn live
        mgr = get_council_manager()
        monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", ws_dir)
        old_ws = mgr.workspaces_dir
        mgr.workspaces_dir = ws_dir
        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="Config Steps Council",
                objective="Test live max_tool_steps_per_turn updates.",
                seats=[{"id": "seat_1", "display_name": "Alpha", "provider": "mock", "model_id": "m1"}],
                start_immediately=False,
            )
            sid = rt.session_id
            assert rt.engine.max_tool_steps_per_turn == 32

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                r_cfg = await client.post(
                    f"/api/sessions/{sid}/config",
                    json={"max_tool_steps_per_turn": 48},
                )
                assert r_cfg.status_code == 200
                assert r_cfg.json()["config"]["max_tool_steps_per_turn"] == 48
            assert rt.engine.max_tool_steps_per_turn == 48
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_ws

@pytest.mark.anyio
async def test_coordinator_complete_control_plane_parity(monkeypatch):
    """Verify full Coordinator control-plane parity while preserving 10 tools & sovereignty."""
    from orchestrator.coordinator import CONTROL_PLANE_TOOLS, ControlPlaneCoordinator
    from orchestrator.main import get_council_manager
    from orchestrator.providers import get_provider_adapter
    from orchestrator.sandbox import check_bwrap_support

    assert len(CONTROL_PLANE_TOOLS) == 10

    with tempfile.TemporaryDirectory() as tmpdir:
        ws_dir = Path(tmpdir)
        mgr = get_council_manager()
        monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", ws_dir)
        old_ws = mgr.workspaces_dir
        mgr.workspaces_dir = ws_dir
        coord = ControlPlaneCoordinator(
            provider_name="mock",
            model_id="mock-model",
            manager=mgr,
        )
        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="Original Title",
                objective="Design and verify a clean CLI parser in /shared/.",
                seats=[
                    {"id": "seat_1", "display_name": "Architect", "provider": "mock", "model_id": "m1", "role_brief": "Focus on modular architecture and clean API contracts."},
                    {"id": "seat_2", "display_name": "Auditor", "provider": "mock", "model_id": "m2", "role_brief": "Challenge assumptions with adversarial edge-case inputs."},
                ],
                start_immediately=False,
            )
            sid = rt.session_id

            # 1. SovereigntyLinter still enforces non-scripted briefs/objectives on edits
            bad_obj = await coord.execute_tool("control_council", {
                "session_id": sid,
                "action": "update_objective",
                "value": "Step 1: discuss. Step 2: report to Seat 1.",
            })
            assert bad_obj["status"] == "error" and "sovereignty violation" in bad_obj["error"].lower()

            bad_seat = await coord.execute_tool("control_council", {
                "session_id": sid,
                "action": "update_seat",
                "value": {"seat_id": "seat_1", "role_brief": "You must take turns and report to Seat 2."},
            })
            assert bad_seat["status"] == "error" and "sovereignty violation" in bad_seat["error"].lower()

            # 2. Live rename_council, update_objective, update_config(auto_close_on_handoff)
            r_ren = await coord.execute_tool("control_council", {"session_id": sid, "action": "rename_council", "value": "Renamed Council"})
            assert r_ren["status"] == "success" and r_ren["result"]["title"] == "Renamed Council"

            r_obj = await coord.execute_tool("control_council", {"session_id": sid, "action": "update_objective", "value": "Design a fault-tolerant parser with reproducible tests in /shared/."})
            assert r_obj["status"] == "success" and "fault-tolerant parser" in r_obj["result"]["objective"]

            r_cfg = await coord.execute_tool("control_council", {"session_id": sid, "action": "update_config", "value": {"auto_close_on_handoff": True}})
            assert r_cfg["status"] == "success" and r_cfg["result"]["auto_close_on_handoff"] is True

            # 3. In-place update_seat
            r_seat = await coord.execute_tool("control_council", {
                "session_id": sid,
                "action": "update_seat",
                "value": {
                    "seat_id": "seat_1",
                    "display_name": "Systems Architect",
                    "role_brief": "Guard modular boundaries and invariants; prove contracts with reproducible tests.",
                    "temperature": 0.2,
                    "thinking_level": "high",
                    "wake": False,
                },
            })
            assert r_seat["status"] == "success"
            assert r_seat["result"]["display_name"] == "Systems Architect"
            assert r_seat["result"]["config"]["temperature"] == 0.2
            assert r_seat["result"]["thinking_level"] == "high"

            # 4. wake_seats & cancel_closing_window
            w_res = await coord.execute_tool("control_council", {"session_id": sid, "action": "wake_seats", "value": ["seat_2", "missing_seat"]})
            assert w_res["status"] == "success"
            assert w_res["result"]["woken_seats"] == ["seat_2"]
            assert w_res["result"]["skipped_seats"] == ["missing_seat"]

            await rt.storage.update_session(session_id=sid, status="CLOSING_WINDOW", closing_initiator_seat_id="seat_1")
            c_res = await coord.execute_tool("control_council", {"session_id": sid, "action": "cancel_closing_window", "value": "Observer adding extra requirement"})
            assert c_res["status"] == "success" and c_res["result"]["session_status"] == "RUNNING"
            sess_after = await rt.storage.get_session(sid)
            assert sess_after.status == "RUNNING"

            # 5. /shared/ lifecycle: drop -> rename -> git_revert -> delete & inspect_council parity
            lines_content = "\n".join(f"line_{i}" for i in range(1, 31))
            d1 = await coord.execute_tool("drop_data_file", {"session_id": sid, "filename": "specs/draft.md", "content": lines_content})
            assert d1["status"] == "file_dropped"
            drop_sha = d1["result"]["commit_sha"]

            d2 = await coord.execute_tool("drop_data_file", {"session_id": sid, "filename": "specs/temp.md", "content": "temporary file"})
            assert d2["status"] == "file_dropped"
            temp_sha = d2["result"]["commit_sha"]

            # Revert temp.md commit cleanly
            rev_res = await coord.execute_tool("control_council", {"session_id": sid, "action": "git_revert", "value": temp_sha})
            assert rev_res["status"] == "success" and rev_res["result"]["status"] == "reverted"
            assert not (rt.shared_dir / "specs" / "temp.md").exists()

            # Rename draft.md -> final.md, inspect line slice + whispers + git_sha
            ren_res = await coord.execute_tool("control_council", {"session_id": sid, "action": "rename_shared_file", "value": {"src": "specs/draft.md", "dst": "specs/final.md"}})
            assert ren_res["status"] == "success" and (rt.shared_dir / "specs" / "final.md").exists()

            await rt.storage.log_event(
                session_id=sid, wave_id=1, seat_id="seat_1", event_type="WHISPER",
                visibility="PRIVATE", target_seats=["seat_2"], payload={"content": "secret peer whisper payload"},
            )
            insp = await coord.execute_tool("inspect_council", {
                "session_id": sid,
                "detail_level": "diagnostic",
                "include_whispers": True,
                "git_sha": drop_sha,
                "read_file": {"scope": "shared", "path": "specs/final.md", "start_line": 5, "end_line": 8},
            })
            assert insp["title"] == "Renamed Council"
            assert insp["auto_close_on_handoff"] is True
            assert insp["file_preview"]["content"] == "line_5\nline_6\nline_7\nline_8"
            assert "specs/draft.md" in (insp.get("git_commit_diff") or "")
            assert any(ev.get("event_type") == "WHISPER" and "secret peer whisper" in ev.get("excerpt", "") for ev in insp["recent_events"])

            # Delete file
            del_res = await coord.execute_tool("control_council", {"session_id": sid, "action": "delete_shared_file", "value": "specs/final.md"})
            assert del_res["status"] == "success" and not (rt.shared_dir / "specs" / "final.md").exists()

            # 6. Isolated read-only workspace check
            chk_ok = await coord.execute_tool("control_council", {
                "session_id": sid,
                "action": "run_check",
                "value": {"cmd": "python3 -c \"print('check_ok')\""},
            })
            assert chk_ok["status"] == "success" and chk_ok["result"]["read_only_shared"] is True
            assert "check_ok" in chk_ok["result"]["output"]

            if check_bwrap_support():
                chk_ro = await coord.execute_tool("control_council", {
                    "session_id": sid,
                    "action": "run_check",
                    "value": "python3 -c \"open('/workspace/shared/ro_test.txt','w').write('x')\"",
                })
                assert chk_ro["result"]["exit_code"] != 0
                assert not (rt.shared_dir / "ro_test.txt").exists()
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_ws


def test_math_doc_stack_and_live_market_handler_provenance():
    """Verify scientific/doc packages, headless matplotlib, and MarketHandler live/fallback provenance."""
    from orchestrator.ipc_broker import MarketHandler
    from orchestrator.sandbox import SandboxRunner

    with tempfile.TemporaryDirectory() as tmpdir:
        ws_dir = Path(tmpdir)
        sr = SandboxRunner(ws_dir)
        res = sr.run(
            cmd=(
                "python3 -c \"import numpy, scipy, sympy, pandas, matplotlib, pypdf, docx, openpyxl, z3; "
                "import matplotlib.pyplot as plt; plt.plot([1,2],[3,4]); plt.savefig('/workspace/private/test.png'); "
                "print('STACK_OK')\""
            ),
            session_id="sess_stack",
            seat_id="seat_1",
            cwd_scope="shared",
            workspace_dir=ws_dir,
        )
        assert res.exit_code == 0, res.output + "\n" + res.stderr
        assert "STACK_OK" in res.output
        assert (ws_dir / "private" / "seat_1" / "test.png").exists()

    # Live MarketHandler parsing via mocked httpx.Client
    class _FakeResp:
        def __init__(self, status_code: int, payload: dict | list):
            self.status_code = status_code
            self._payload = payload

        def json(self):
            return self._payload

    class _FakeClient:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def get(self, url: str, params=None):
            if "api.exchange.coinbase.com/products/BTC-USD/ticker" in url:
                return _FakeResp(200, {"price": "91234.50", "volume": "100.0"})
            if "api.exchange.coinbase.com/products/BTC-USD/candles" in url:
                return _FakeResp(200, [[1700003600, 90000, 92000, 90500, 91200, 12.5]])
            if "api.exchange.coinbase.com/products/BTC-USD/book" in url:
                return _FakeResp(200, {"bids": [["91200.0", "1.2", 1]], "asks": [["91250.0", "0.8", 1]]})
            if "query1.finance.yahoo.com/v8/finance/chart/AAPL" in url:
                return _FakeResp(200, {
                    "chart": {
                        "result": [{
                            "meta": {"regularMarketPrice": 245.5, "chartPreviousClose": 240.0, "regularMarketVolume": 1000},
                            "timestamp": [1700000000],
                            "indicators": {"quote": [{"open": [241.0], "high": [246.0], "low": [240.5], "close": [245.5], "volume": [1000]}]},
                        }]
                    }
                })
            return _FakeResp(404, {})

    mh_live = MarketHandler(client_factory=lambda: _FakeClient(), enable_live=True)
    candles_btc = mh_live.get_ohlcv("BTC/USD", timeframe="1h", limit=5)
    assert candles_btc[0]["source"] == "live:coinbase" and candles_btc[0]["is_simulated"] is False
    assert candles_btc[0]["close"] == 91200.0

    book_btc = mh_live.get_orderbook("BTC/USD", depth=5)
    assert book_btc["source"] == "live:coinbase" and book_btc["is_simulated"] is False
    assert book_btc["bids"][0][0] == 91200.0

    candles_aapl = mh_live.get_ohlcv("AAPL", timeframe="1d", limit=5)
    assert candles_aapl[0]["source"] == "live:yahoo" and candles_aapl[0]["close"] == 245.5

    ord_live = mh_live.place_order("BTC/USD", "buy", 0.1, mode="paper")
    assert ord_live["price"] == 91234.50 and ord_live["price_source"] == "live:coinbase" and ord_live["is_simulated_price"] is False

    cal = mh_live.get_macro_calendar()
    assert cal and all(ev["is_simulated"] is True and ev["source"] == "synthetic:calendar_template" for ev in cal)

    mh_offline = MarketHandler(enable_live=False)
    fb_candles = mh_offline.get_ohlcv("BTC/USD", timeframe="1h", limit=3)
    assert len(fb_candles) == 3 and fb_candles[0]["source"] == "fallback:simulated" and fb_candles[0]["is_simulated"] is True


@pytest.mark.anyio
async def test_session_py_packages_coordinator_thinking_and_config_endpoint(monkeypatch):
    """Verify session py_packages ro-bind, unsafe spec rejection, and Coordinator thinking_level API."""
    from orchestrator.coordinator import ControlPlaneCoordinator
    from orchestrator.main import app, get_council_manager
    from orchestrator.sandbox import SandboxRunner, check_bwrap_support

    with tempfile.TemporaryDirectory() as tmpdir:
        ws_dir = Path(tmpdir)
        mgr = get_council_manager()
        monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", ws_dir)
        old_ws = mgr.workspaces_dir
        mgr.workspaces_dir = ws_dir

        coord = ControlPlaneCoordinator(manager=mgr, provider_name="mock", model_id="mock-model")
        assert coord.thinking_level == "high"
        coord.set_thinking_level("medium")
        assert coord.thinking_level == "medium"

        # Confirm generation passes Coordinator's thinking_level
        captured_cfgs = []
        orig_gen = coord.provider_adapter.generate

        async def _capture_gen(*args, **kwargs):
            captured_cfgs.append(dict(kwargs.get("config") or {}))
            return await orig_gen(*args, **kwargs)

        coord.provider_adapter.generate = _capture_gen  # type: ignore[method-assign]
        await coord.process_user_message("Say hello.")
        assert captured_cfgs and captured_cfgs[-1]["thinking_level"] == "medium"

        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="Pkg Council",
                objective="Verify session-isolated packages.",
                seats=[{"id": "seat_1", "display_name": "Alpha", "provider": "mock", "model_id": "m1"}],
                start_immediately=False,
            )
            sid = rt.session_id

            # Unsafe package spec rejected before pip invocation
            bad_pkg = await coord.execute_tool("control_council", {
                "session_id": sid,
                "action": "install_package",
                "value": "../evil; rm -rf /",
            })
            assert bad_pkg["status"] == "error" and "unsafe" in bad_pkg["error"].lower()

            # Session py_packages mounted cleanly onto PYTHONPATH & read-only in bwrap
            py_dir = rt.workspace_dir / "py_packages"
            py_dir.mkdir(parents=True, exist_ok=True)
            (py_dir / "custom_v23_mod.py").write_text("MAGIC = 'V23_OK'\n", encoding="utf-8")

            sr = SandboxRunner(ws_dir)
            imp_res = await sr.execute(
                cmd="python3 -c \"import custom_v23_mod; print(custom_v23_mod.MAGIC)\"",
                session_id=sid,
                seat_id="seat_1",
                cwd_scope="shared",
                workspace_dir=rt.workspace_dir,
            )
            assert imp_res.exit_code == 0 and "V23_OK" in imp_res.output

            if check_bwrap_support():
                ro_res = await sr.execute(
                    cmd="python3 -c \"open('/workspace/py_packages/pwn.py','w').write('x')\"",
                    session_id=sid,
                    seat_id="seat_1",
                    cwd_scope="shared",
                    workspace_dir=rt.workspace_dir,
                )
                assert ro_res.exit_code != 0
                assert not (py_dir / "pwn.py").exists()

            # POST /api/coordinator/config & GET /api/models expose thinking_level
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                r_set = await client.post("/api/coordinator/config", json={"thinking_level": "xhigh"})
                assert r_set.status_code == 200 and r_set.json()["thinking_level"] == "xhigh"
                r_mod = await client.get("/api/models")
                assert r_mod.status_code == 200 and r_mod.json()["coordinator"]["thinking_level"] == "xhigh"
                await client.post("/api/coordinator/config", json={"thinking_level": "high"})
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_ws


@pytest.mark.anyio
async def test_context_hygiene_append_mode_and_verification_freeze(monkeypatch):
    """Verify range-safe read folding, old thought compaction, concurrent append, and verification_freeze."""
    import concurrent.futures
    from orchestrator.context_builder import ContextBuilder, Event, SeatInfo
    from orchestrator.git_ledger import GitLedger
    from orchestrator.main import get_council_manager
    from orchestrator.sandbox import SandboxRunner, check_bwrap_support
    from orchestrator.tools import dispatch_tool

    with tempfile.TemporaryDirectory() as tmpdir:
        ws_dir = Path(tmpdir)
        (ws_dir / "shared").mkdir()
        (ws_dir / "private" / "seat_1").mkdir(parents=True)

        # 1. ContextBuilder: range-safe read_file folding & stale wave THOUGHT compaction
        cb = ContextBuilder(ws_dir)
        s1 = SeatInfo(id="seat_1", display_name="Alpha", provider="mock", model_id="m1", role_brief="Systems checks.")
        long_read_a = "A" * 5000
        long_read_b = "B" * 5000
        long_thought = "T" * 2000

        events = [
            Event(seq_id=1, session_id="s1", wave_id=1, seat_id="seat_1", event_type="THOUGHT", visibility="PRIVATE", payload={"content": long_thought}),
            Event(seq_id=2, session_id="s1", wave_id=1, seat_id="seat_1", event_type="TOOL_RESULT", visibility="PRIVATE", payload={
                "tool_name": "read_file",
                "result": {"status": "success", "scope": "shared", "path": "ai.js", "start_line": 1, "end_line": 200, "content": long_read_a},
            }),
            Event(seq_id=3, session_id="s1", wave_id=2, seat_id="seat_1", event_type="TOOL_RESULT", visibility="PRIVATE", payload={
                "tool_name": "read_file",
                "result": {"status": "success", "scope": "shared", "path": "partial.js", "start_line": 1, "end_line": 50, "content": long_read_a},
            }),
            Event(seq_id=4, session_id="s1", wave_id=2, seat_id="seat_1", event_type="TOOL_RESULT", visibility="PRIVATE", payload={
                "tool_name": "read_file",
                "result": {"status": "success", "scope": "shared", "path": "partial.js", "start_line": 10, "end_line": 20, "content": "SUB_SLICE"},
            }),
            Event(seq_id=5, session_id="s1", wave_id=3, seat_id="seat_1", event_type="THOUGHT", visibility="PRIVATE", payload={"content": long_thought}),
            Event(seq_id=6, session_id="s1", wave_id=3, seat_id="seat_1", event_type="TOOL_RESULT", visibility="PRIVATE", payload={
                "tool_name": "read_file",
                "result": {"status": "success", "scope": "shared", "path": "ai.js", "start_line": 1, "end_line": 250, "content": long_read_b},
            }),
        ]
        pkg = cb.build_prompt_package(s1, [s1], "Verify context hygiene.", events, wave_id=4)
        hist = pkg["messages"][0]["content"]
        assert "Superseded 'ai.js' lines 1-200 — re-read at seq_6" in hist
        assert long_read_b in hist  # Latest read preserved verbatim
        assert long_read_a in hist  # partial.js lines 1-50 NOT superseded by narrow 10-20 read!
        assert "compacted 1100 chars from wave 1" in hist  # Wave 1 compacted at wave 4
        assert hist.count("T" * 2000) == 1  # Wave 3 kept verbatim

        # 2. Concurrent write_file(append=True) succeeds without CONFLICT & keeps newline separators
        gl = GitLedger(ws_dir / "shared")
        gl.auto_init()

        def _append_worker(idx: int):
            return dispatch_tool(
                ws_dir, f"seat_{idx}", "write_file",
                {"scope": "shared", "path": "STATUS.md", "content": f"## Entry {idx}\nline {idx}", "append": True},
                git_ledger=gl,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(_append_worker, range(1, 5)))
        assert all(r["status"] == "success" and r.get("appended") is True for r in results)
        status_txt = (ws_dir / "shared" / "STATUS.md").read_text(encoding="utf-8")
        for i in range(1, 5):
            assert f"## Entry {i}\nline {i}" in status_txt

        # 3. verification_freeze enforces read-only /shared/ in tools AND bwrap while allowing allowlisted paths/seats
        mgr = get_council_manager()
        monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", ws_dir)
        old_ws = mgr.workspaces_dir
        mgr.workspaces_dir = ws_dir
        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="Freeze Council",
                objective="Verify write freeze.",
                seats=[
                    {"id": "seat_1", "display_name": "Coder", "provider": "mock", "model_id": "m1"},
                    {"id": "seat_qa", "display_name": "QA", "provider": "mock", "model_id": "m2"},
                ],
                start_immediately=False,
            )
            sid = rt.session_id
            sr = SandboxRunner(ws_dir)

            frz = await mgr.control_council(sid, "verification_freeze", {
                "enabled": True,
                "allowed_paths": ["qa_log.md"],
                "allowed_seats": ["seat_qa"],
                "reason": "QA matrix freeze",
            })
            assert frz["verification_freeze"]["enabled"] is True

            # Non-exempt seat blocked on src/ but allowed on qa_log.md
            blocked = dispatch_tool(
                rt.workspace_dir, "seat_1", "write_file",
                {"scope": "shared", "path": "src/ai.js", "content": "// blocked\n"},
                git_ledger=rt.git_ledger,
            )
            assert blocked["status"] == "error" and blocked["code"] == "FROZEN"

            allowed_log = dispatch_tool(
                rt.workspace_dir, "seat_1", "write_file",
                {"scope": "shared", "path": "qa_log.md", "content": "Matrix row\n", "append": True},
                git_ledger=rt.git_ledger,
            )
            assert allowed_log["status"] == "success"

            # Exempt seat_qa can write src/
            qa_ok = dispatch_tool(
                rt.workspace_dir, "seat_qa", "write_file",
                {"scope": "shared", "path": "src/qa_fix.js", "content": "// ok\n"},
                git_ledger=rt.git_ledger,
            )
            assert qa_ok["status"] == "success"

            if check_bwrap_support():
                sh_block = await sr.execute(
                    cmd="python3 -c \"open('/workspace/shared/sh_bypass.txt','w').write('x')\"",
                    session_id=sid,
                    seat_id="seat_1",
                    cwd_scope="shared",
                    workspace_dir=rt.workspace_dir,
                )
                assert sh_block.exit_code != 0
                assert not (rt.shared_dir / "sh_bypass.txt").exists()

            # Lift freeze and confirm writes resume
            unfrz = await mgr.control_council(sid, "verification_freeze", False)
            assert unfrz["verification_freeze"]["enabled"] is False
            resumed = dispatch_tool(
                rt.workspace_dir, "seat_1", "write_file",
                {"scope": "shared", "path": "src/ai.js", "content": "// resumed\n"},
                git_ledger=rt.git_ledger,
            )
            assert resumed["status"] == "success"
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_ws


@pytest.mark.anyio
async def test_audit_security_and_edge_case_fixes():
    """Regression suite for post-v2.3 audit findings."""
    from orchestrator.ipc_broker import _validate_public_url
    from orchestrator.tools import _check_verification_freeze
    from orchestrator.context_builder import Event, _find_superseded_read_seqs
    from orchestrator.coordinator import ControlPlaneCoordinator
    from orchestrator.manager import CouncilManager

    # 1. Self-stage SSRF guard: port pinning, double-encoding, and backslash traversal
    assert await _validate_public_url(
        "http://127.0.0.1:8090/stage/sess_sec/index.html",
        allow_loopback=True,
        allowed_loopback_ports=set(),
        allowed_loopback_stage_session="sess_sec",
    ) is None
    assert await _validate_public_url(
        "http://127.0.0.1:9999/stage/sess_sec/index.html",
        allow_loopback=True,
        allowed_loopback_ports=set(),
        allowed_loopback_stage_session="sess_sec",
    ) is not None
    assert await _validate_public_url(
        "http://127.0.0.1:8090/stage/sess_sec/%252e%252e/%252e%252e/api/sessions",
        allow_loopback=True,
        allowed_loopback_ports=set(),
        allowed_loopback_stage_session="sess_sec",
    ) is not None
    assert await _validate_public_url(
        "http://127.0.0.1:8090/stage/sess_sec/..\\api\\sessions",
        allow_loopback=True,
        allowed_loopback_ports=set(),
        allowed_loopback_stage_session="sess_sec",
    ) is not None

    # 2. _check_verification_freeze: ./ normalization, glob match, fail-closed on corrupt JSON
    with tempfile.TemporaryDirectory() as tmp:
        ws = Path(tmp)
        frz_file = ws / ".verification_freeze.json"
        frz_file.write_text(json.dumps({
            "enabled": True,
            "allowed_paths": ["./docs/*.md"],
            "allowed_seats": [],
            "reason": "QA lock",
        }), encoding="utf-8")
        assert _check_verification_freeze(ws, "seat_1", "shared", "./docs/notes.md") is None
        blocked = _check_verification_freeze(ws, "seat_1", "shared", "src/main.js")
        assert blocked is not None and blocked.get("code") == "FROZEN"

        frz_file.write_text("{not valid json", encoding="utf-8")
        corrupt_blocked = _check_verification_freeze(ws, "seat_1", "shared", "docs/notes.md")
        assert corrupt_blocked is not None and corrupt_blocked.get("code") == "FROZEN"

    # 3. _find_superseded_read_seqs preserves end_line=0 (empty file) rather than widening to 200
    evs = [
        Event(
            seq_id=1, session_id="s1", wave_id=0, seat_id="seat_1",
            event_type="TOOL_RESULT", visibility="PRIVATE", target_seats=[],
            payload={"tool_name": "read_file", "result": {"status": "success", "scope": "shared", "path": "a.txt", "start_line": 1, "end_line": 50}},
        ),
        Event(
            seq_id=2, session_id="s1", wave_id=0, seat_id="seat_1",
            event_type="TOOL_RESULT", visibility="PRIVATE", target_seats=[],
            payload={"tool_name": "read_file", "result": {"status": "success", "scope": "shared", "path": "a.txt", "start_line": 1, "end_line": 0}},
        ),
    ]
    assert 1 not in _find_superseded_read_seqs(evs, "seat_1")

    # 4. Coordinator inspect_council blocks private-dir traversal & handles end_line=0 cleanly
    with tempfile.TemporaryDirectory() as tmp:
        ws_root = Path(tmp)
        mgr = CouncilManager()
        old_ws = mgr.workspaces_dir
        mgr.workspaces_dir = ws_root
        try:
            rt = await mgr.create_council(
                lifecycle_mode="mission",
                name="SecTest",
                objective="Verify coordinator inspect_council path boundaries.",
                seats=[{"id": "seat_1", "display_name": "S1", "provider": "mock", "model_id": "mock-fast", "role_brief": "Audit security boundaries."}],
                budget_usd=1.0,
            )
            sid = rt.session_id
            (rt.shared_dir / "sample.txt").write_text("line1\nline2\nline3\n", encoding="utf-8")
            coord = ControlPlaneCoordinator(manager=mgr, provider_name="mock", model_id="mock-fast")

            trav = await coord.inspect_council(
                session_id=sid,
                read_file={"scope": "private", "seat_id": "../../etc", "path": "passwd"},
            )
            assert "error" in (trav.get("file_preview") or {})

            trav_filter = await coord.inspect_council(
                session_id=sid,
                seat_id="../shared",
            )
            assert "../shared" not in (trav_filter.get("seat_private_files") or {})

            zero_end = await coord.inspect_council(
                session_id=sid,
                read_file={"scope": "shared", "path": "sample.txt", "start_line": 1, "end_line": 0},
            )
            assert zero_end["file_preview"]["content"] == ""
            assert zero_end["file_preview"]["end_line"] == 0
        finally:
            await mgr.shutdown_all()
            mgr.workspaces_dir = old_ws




