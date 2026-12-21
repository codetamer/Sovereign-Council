"""Regression tests for the E2E audit fixes across core, control plane, sandbox, IPC, and git ledger."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest.mock import patch

import httpx
import pytest
from starlette.testclient import TestClient

import orchestrator.main as main_mod
from orchestrator.coordinator import SovereigntyLinter
from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger, GitLedgerError
from orchestrator.ipc_broker import (
    ExecutionRiskFirewall,
    FirewallDecision,
    IPCBroker,
    PapersHandler,
    PreviewHandler,
    _check_ip_ssrf,
)
from orchestrator.manager import CouncilManager
from orchestrator.providers import LLMResponse
from orchestrator.sandbox import SandboxConfig, SandboxRunner
from orchestrator.storage import AsyncStorage, SeatRecord
from orchestrator.tools import (
    SecurityError,
    _parse_bool,
    dispatch_tool_async,
    execute_patch_file,
    execute_read_file,
    execute_write_file,
)


# ---------------------------------------------------------------------------
# 1. Quiet-room watchdog deadlock (empty & non-empty wave flush -> QUIET_PARKED)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_quiet_room_watchdog_empty_and_nonempty_flush(tmp_path: Path):
    ws_dir = tmp_path / "ws_quiet"
    (ws_dir / "shared").mkdir(parents=True)
    (ws_dir / "private" / "seat_a").mkdir(parents=True)
    (ws_dir / "private" / "seat_b").mkdir(parents=True)

    storage = AsyncStorage(str(ws_dir / "council.db"), session_id="sess_quiet_empty")
    await storage.init_db()
    await storage.create_session(
        id="sess_quiet_empty",
        title="Quiet Empty Flush",
        objective="Verify empty wave flush runs watchdog and parks.",
        budget_limit_usd=5.0,
        status="RUNNING",
    )
    await storage.upsert_seat(
        SeatRecord("seat_a", "sess_quiet_empty", "Seat A", "mock", "m", "Peer A", state="PARKED")
    )
    await storage.upsert_seat(
        SeatRecord("seat_b", "sess_quiet_empty", "Seat B", "mock", "m", "Peer B", state="PARKED")
    )

    engine = CouncilEngine(workspace_dir=ws_dir, storage=storage)
    engine._coalesce_queues["sess_quiet_empty"] = set()
    await engine._flush_coalesced_wave("sess_quiet_empty")
    sess_after_empty = await storage.get_session("sess_quiet_empty")
    assert sess_after_empty is not None
    assert sess_after_empty.status == "QUIET_PARKED"
    assert engine._pending_wave_flushes.get("sess_quiet_empty", 0) == 0

    # Non-empty flush: seat returns plain pass/content without waking peers -> QUIET_PARKED
    storage2 = AsyncStorage(str(ws_dir / "council2.db"), session_id="sess_quiet_nonempty")
    await storage2.init_db()
    await storage2.create_session(
        id="sess_quiet_nonempty",
        title="Quiet Non-Empty Flush",
        objective="Verify non-empty wave flush runs watchdog after decrementing pending counter.",
        budget_limit_usd=5.0,
        status="RUNNING",
    )
    await storage2.upsert_seat(
        SeatRecord("seat_a", "sess_quiet_nonempty", "Seat A", "mock", "m", "Peer A", state="QUEUED")
    )
    await storage2.upsert_seat(
        SeatRecord("seat_b", "sess_quiet_nonempty", "Seat B", "mock", "m", "Peer B", state="PARKED")
    )

    class _SilentAdapter:
        async def generate(self, model_id, system_prompt, messages, tools, config):
            return LLMResponse(
                content="",
                thought="Nothing more to add.",
                tool_calls=[],
                input_tokens=10,
                cached_tokens=0,
                output_tokens=5,
                cost_usd=0.0,
            )

    engine2 = CouncilEngine(workspace_dir=ws_dir, storage=storage2)
    engine2._coalesce_queues["sess_quiet_nonempty"] = {"seat_a"}
    with patch("orchestrator.engine.get_provider_adapter", return_value=_SilentAdapter()):
        await engine2._flush_coalesced_wave("sess_quiet_nonempty")
    sess_after_nonempty = await storage2.get_session("sess_quiet_nonempty")
    assert sess_after_nonempty is not None
    assert sess_after_nonempty.status == "QUIET_PARKED"
    assert engine2._pending_wave_flushes.get("sess_quiet_nonempty", 0) == 0


# ---------------------------------------------------------------------------
# 2. install_session_package firewall signature & allow_source_build gating
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_install_session_package_firewall_signature_and_source_build_gate(tmp_path: Path):
    ws_root = tmp_path / "workspaces"
    sid = "sess_pkg_fw"
    ws_dir = ws_root / sid
    (ws_dir / "shared").mkdir(parents=True)

    broker = IPCBroker(sid, ws_dir)
    events: List[Dict[str, Any]] = []
    mgr = CouncilManager(
        base_dir=tmp_path,
        workspaces_dir=ws_root,
        event_broadcaster=lambda ev: events.append(ev),
    )
    mgr.councils[sid] = SimpleNamespace(
        session_id=sid,
        workspace_dir=ws_dir,
        ipc_broker=broker,
    )

    async def reject_pending():
        for _ in range(100):
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.reject_action(pending[0]["request_id"], reason="Blocked by Observer")
                return
            await asyncio.sleep(0.01)

    try:
        # require_firewall=True calls register_pending with valid signature (no TypeError)
        t1 = asyncio.create_task(reject_pending())
        res1 = await mgr.install_session_package(sid, ["numpy"], require_firewall=True)
        await t1
        assert res1["status"] == "rejected"
        assert "Blocked by Observer" in res1["reason"]
        assert any(e.get("type") == "FIREWALL_PENDING" for e in events)

        # allow_source_build=True forces firewall approval even when require_firewall=False
        events.clear()
        t2 = asyncio.create_task(reject_pending())
        res2 = await mgr.install_session_package(
            sid, ["scipy"], require_firewall=False, allow_source_build=True
        )
        await t2
        assert res2["status"] == "rejected"
        assert any(e.get("type") == "FIREWALL_PENDING" for e in events)

        # Verify DB audit log transitioned from PENDING_OBSERVER -> REJECTED
        conn = sqlite3.connect(str(ws_dir / "council.db"))
        rows = conn.execute(
            "SELECT bridge_module, action, firewall_decision FROM ipc_audit_log ORDER BY id"
        ).fetchall()
        conn.close()
        assert len(rows) == 2
        assert all(r == ("control_plane", "install_package", FirewallDecision.REJECTED) for r in rows)
    finally:
        await broker.close()


# ---------------------------------------------------------------------------
# 3. control_council(action="resolve_firewall") persists DB audit decision
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_control_council_resolve_firewall_persists_db(tmp_path: Path):
    ws_root = tmp_path / "workspaces"
    sid = "sess_ctrl_fw"
    ws_dir = ws_root / sid
    (ws_dir / "shared").mkdir(parents=True)

    broker = IPCBroker(sid, ws_dir)
    mgr = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_root)
    mgr.councils[sid] = SimpleNamespace(
        session_id=sid,
        workspace_dir=ws_dir,
        ipc_broker=broker,
    )

    try:
        call_id = broker.log_audit(
            "seat_1",
            "market",
            "place_order",
            {"symbol": "BTC/USD", "mode": "live"},
            FirewallDecision.PENDING_OBSERVER,
            0,
        )
        pending_task = asyncio.create_task(
            broker.firewall.register_pending(
                request_id="req_ctrl_1",
                request_data={"audit_id": call_id, "module": "market", "action": "place_order"},
                seat_id="seat_1",
            )
        )
        await asyncio.sleep(0.02)

        res = await mgr.control_council(
            sid,
            action="resolve_firewall",
            value={
                "request_id": "req_ctrl_1",
                "call_id": call_id,
                "decision": "APPROVED",
                "note": "Verified by coordinator",
            },
        )
        approved, note = await pending_task
        assert approved is True
        assert note == "Verified by coordinator"
        assert res["status"] == "success"
        assert res["resolved_in_memory"] is True

        conn = sqlite3.connect(str(ws_dir / "council.db"))
        row = conn.execute(
            "SELECT firewall_decision FROM ipc_audit_log WHERE id = ?", (call_id,)
        ).fetchone()
        conn.close()
        assert row is not None and row[0] == FirewallDecision.APPROVED
    finally:
        await broker.close()


# ---------------------------------------------------------------------------
# 4. POST /api/sessions init SYSTEM_NOTE uses wave_id=0
# ---------------------------------------------------------------------------


def test_post_api_sessions_init_system_note_uses_wave_0(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(main_mod, "WORKSPACES_DIR", tmp_path / "workspaces")
    monkeypatch.setattr(main_mod, "BASE_DIR", tmp_path)
    (tmp_path / "workspaces").mkdir(parents=True, exist_ok=True)

    client = TestClient(main_mod.app)
    resp = client.post(
        "/api/sessions",
        json={
            "title": "Wave 0 Check",
            "objective": "Verify initial system note uses wave zero.",
            "lifecycle_mode": "mission",
            "seats": [
                {
                    "id": "alpha",
                    "display_name": "Alpha",
                    "provider": "mock",
                    "model_id": "mock-1",
                    "role_brief": "Analyzes hypotheses.",
                }
            ],
        },
    )
    assert resp.status_code == 200, resp.text
    sid = resp.json()["session_id"]

    conn = sqlite3.connect(str(tmp_path / "workspaces" / sid / "council.db"))
    rows = conn.execute(
        "SELECT wave_id, event_type FROM events WHERE session_id = ? AND event_type = 'SYSTEM_NOTE'",
        (sid,),
    ).fetchall()
    conn.close()
    assert len(rows) >= 1
    assert rows[0][0] == 0


# ---------------------------------------------------------------------------
# 5. drop_data_file / _write_files_to_shared block .git/ paths
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_drop_data_file_and_write_files_block_git_paths(tmp_path: Path):
    ws_root = tmp_path / "workspaces"
    sid = "sess_git_block"
    ws_dir = ws_root / sid
    shared_dir = ws_dir / "shared"
    (shared_dir / ".git").mkdir(parents=True)

    # _write_files_to_shared skips .git/ paths while writing legitimate files
    CouncilManager._write_files_to_shared(
        shared_dir,
        {
            ".git/config": "pwned",
            ".git/hooks/pre-commit": "#!/bin/sh\necho bad",
            "shared/.git/HEAD": "ref: refs/heads/evil",
            "notes.txt": "safe",
        },
    )
    assert not (shared_dir / ".git" / "config").exists()
    assert not (shared_dir / ".git" / "hooks" / "pre-commit").exists()
    assert not (shared_dir / ".git" / "HEAD").exists()
    assert (shared_dir / "notes.txt").read_text(encoding="utf-8") == "safe"

    mgr = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_root)
    mgr.councils[sid] = SimpleNamespace(
        session_id=sid,
        workspace_dir=ws_dir,
        shared_dir=shared_dir,
    )

    for bad_path in (".git/config", ".git/hooks/pre-commit", "sub/.git/HEAD", "../escape.txt"):
        with pytest.raises(ValueError):
            await mgr.drop_data_file(sid, bad_path, "blocked")


# ---------------------------------------------------------------------------
# 6. _run_coordinator_turn does not emit LAUNCH_CARD on failed create_council
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_run_coordinator_turn_skips_launch_card_on_failed_create_council():
    broadcasts: List[Dict[str, Any]] = []

    class _FakeCoord:
        async def process_user_message(self, message, active_session_id):
            return {
                "response": "Council creation failed.",
                "tool_calls": [
                    {
                        "name": "create_council",
                        "arguments": {"title": "Broken Council"},
                        "result": {"status": "error", "error": "Sovereignty violation"},
                    }
                ],
                "cost_usd": 0.01,
                "created_session_id": None,
            }

    class _FakeMgr:
        councils: Dict[str, Any] = {}

    async def _fake_broadcast(payload: Dict[str, Any]):
        broadcasts.append(payload)

    with patch.object(main_mod, "get_coordinator", return_value=_FakeCoord()), \
         patch.object(main_mod, "get_council_manager", return_value=_FakeMgr()), \
         patch.object(main_mod.hub, "broadcast_coordinator", side_effect=_fake_broadcast):
        result = await main_mod._run_coordinator_turn("Create a bad council", None)

    assert result["launch_cards"] == []
    assert result["created_session_id"] is None
    assert not any(b.get("type") == "LAUNCH_CARD" for b in broadcasts)
    assert any(b.get("type") == "COORDINATOR_MESSAGE" for b in broadcasts)


# ---------------------------------------------------------------------------
# 7. SandboxRunner fallback fails closed on read_only_shared & verification_freeze
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_sandbox_fallback_fails_closed_on_ro_and_freeze(tmp_path: Path):
    ws_dir = tmp_path / "ws_sb"
    (ws_dir / "shared").mkdir(parents=True)
    (ws_dir / "private" / "seat_1").mkdir(parents=True)

    runner = SandboxRunner(workspace_root=tmp_path)

    # Case A: read_only_shared=True
    res_ro = await runner._execute_fallback(
        cmd="echo should_not_run",
        session_id="sess_sb",
        seat_id="seat_1",
        cwd_scope="shared",
        timeout_sec=5.0,
        seq_id=1,
        workspace_dir=ws_dir,
        read_only_shared=True,
    )
    assert res_ro.exit_code == 1
    assert res_ro.is_sandboxed is False
    assert "fail-closed" in res_ro.stderr.lower()
    assert "read_only_shared" in res_ro.stderr

    # Case B: active verification_freeze for seat_1
    (ws_dir / ".verification_freeze.json").write_text(
        json.dumps({"enabled": True, "allowed_seats": ["verifier"]}),
        encoding="utf-8",
    )
    res_freeze = await runner._execute_fallback(
        cmd="echo should_not_run",
        session_id="sess_sb",
        seat_id="seat_1",
        cwd_scope="shared",
        timeout_sec=5.0,
        seq_id=2,
        workspace_dir=ws_dir,
        read_only_shared=False,
    )
    assert res_freeze.exit_code == 1
    assert res_freeze.is_sandboxed is False
    assert "verification_freeze" in res_freeze.stderr


# ---------------------------------------------------------------------------
# 8. PreviewHandler.start rejects bash -c / abs host path & binds 127.0.0.1 w/o workspace_dir
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_preview_handler_allowlist_paths_and_loopback_bind_without_workspace():
    preview = PreviewHandler(workspace_dir=None)

    res_bash = await preview.start("bash -c 'echo hi'", port=8996, seat_id="seat_1")
    assert res_bash["status"] == "ERROR"

    res_abs = await preview.start("python3 -m http.server 8996 --directory /etc", port=8996, seat_id="seat_1")
    assert res_abs["status"] == "ERROR"
    assert "not permitted without a workspace" in res_abs["error"].lower()

    captured_cmds: List[tuple] = []

    class _FakeProc:
        pid = 12345
        returncode = None

        async def wait(self):
            return 0

    async def _fake_exec(*args, **kwargs):
        captured_cmds.append(args)
        return _FakeProc()

    with patch("orchestrator.ipc_broker.asyncio.create_subprocess_exec", side_effect=_fake_exec), \
         patch.object(preview, "_terminate_proc"):
        res_ok = await preview.start("python3 -m http.server 8997", port=8997, seat_id="seat_1")
        assert res_ok["status"] == "RUNNING"
        assert captured_cmds, "Expected subprocess exec to be called"
        cmd_tokens = list(captured_cmds[0])
        assert "--bind" in cmd_tokens
        bind_idx = cmd_tokens.index("--bind")
        assert cmd_tokens[bind_idx + 1] == "127.0.0.1"
        await preview.stop(seat_id="seat_1")


# ---------------------------------------------------------------------------
# 9. _check_ip_ssrf blocks 100.64.0.1 and ::ffff:127.0.0.1 (allow_loopback=False)
# ---------------------------------------------------------------------------


def test_check_ip_ssrf_blocks_cgnat_and_v4_mapped_loopback():
    cgnat_ip = ipaddress.ip_address("100.64.0.1")
    mapped_loopback = ipaddress.ip_address("::ffff:127.0.0.1")
    public_ip = ipaddress.ip_address("93.184.216.34")

    assert _check_ip_ssrf(cgnat_ip, allow_loopback=False) is not None
    assert _check_ip_ssrf(cgnat_ip, allow_loopback=True) is not None
    assert _check_ip_ssrf(mapped_loopback, allow_loopback=False) is not None
    assert _check_ip_ssrf(mapped_loopback, allow_loopback=True) is None
    assert _check_ip_ssrf(public_ip, allow_loopback=False) is None


# ---------------------------------------------------------------------------
# 10. PapersHandler.get_metadata never returns fabricated "Council Research" stub
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_papers_get_metadata_no_fabricated_stub_in_production_mode(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _fail_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": "not found"})

    transport = httpx.MockTransport(_fail_handler)
    papers_h = PapersHandler(
        tmp_path / "papers",
        client_factory=lambda: httpx.AsyncClient(transport=transport),
    )

    meta = await papers_h.get_metadata("10.9999/nonexistent-paper", force_live=True)
    serialized = json.dumps(meta)
    assert "Council Research" not in serialized
    assert meta.get("is_simulated") is not True
    assert meta.get("status") in ("not_found", "error")


# ---------------------------------------------------------------------------
# 11. post_board explicit mentions=["@observer"] does not wake peers in prose
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_post_board_explicit_observer_mention_does_not_wake_prose_peers(tmp_path: Path):
    ws_dir = tmp_path / "ws_mentions"
    (ws_dir / "shared").mkdir(parents=True)
    storage = AsyncStorage(str(ws_dir / "council.db"), session_id="sess_mentions")
    await storage.init_db()
    await storage.create_session(
        id="sess_mentions",
        title="Mention Privacy",
        objective="Explicit mentions limit wake targets.",
    )
    seats = [
        SeatRecord("seat_a", "sess_mentions", "Seat A", "mock", "m", "A"),
        SeatRecord("seat_b", "sess_mentions", "Seat B", "mock", "m", "B"),
        SeatRecord("seat_c", "sess_mentions", "Seat C", "mock", "m", "C"),
    ]
    for s in seats:
        await storage.upsert_seat(s)

    engine = CouncilEngine(workspace_dir=ws_dir, storage=storage)
    seat_infos = [engine._to_seat_info(s) for s in seats]

    routing = engine._resolve_post_routing(
        session_id="sess_mentions",
        sender_id="seat_a",
        msg="FYI @seat_b and @seat_c are mentioned only in body prose.",
        raw_mentions=["@observer"],
        seat_infos=seat_infos,
    )
    assert routing["wake_targets"] == []
    assert "@observer" in routing["control_targets"]
    assert routing["bounce_target"] is None
    assert "seat_b" not in routing["stored_mentions"]
    assert "seat_c" not in routing["stored_mentions"]


# ---------------------------------------------------------------------------
# 12. _parse_bool("false") for exclusive_perf/force & CRLF patch_file raw-byte SHA
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_tools_parse_bool_and_crlf_patch_file_sha_match(tmp_path: Path):
    assert _parse_bool("false", default=True) is False
    assert _parse_bool("FALSE", default=True) is False
    assert _parse_bool("0", default=True) is False
    assert _parse_bool("true", default=False) is True

    ws_dir = tmp_path / "ws_tools"
    shared_dir = ws_dir / "shared"
    shared_dir.mkdir(parents=True)
    (ws_dir / "private" / "seat_1").mkdir(parents=True)

    # force="false" must NOT overwrite an existing file without base_sha256
    w1 = execute_write_file(ws_dir, "seat_1", "shared", "guard.txt", "initial\n")
    assert w1["status"] == "success"

    w2 = await dispatch_tool_async(
        workspace_dir=ws_dir,
        seat_id="seat_1",
        tool_name="write_file",
        arguments={
            "scope": "shared",
            "path": "guard.txt",
            "content": "clobbered\n",
            "force": "false",
        },
    )
    assert w2["status"] == "error"
    assert (shared_dir / "guard.txt").read_text(encoding="utf-8") == "initial\n"

    # exclusive_perf="false" must NOT forward exclusive_perf=True to sandbox runner
    seen_kwargs: Dict[str, Any] = {}

    class _FakeRunner:
        async def execute(self, **kwargs):
            seen_kwargs.update(kwargs)
            return SimpleNamespace(
                status="success",
                exit_code=0,
                stdout="ok",
                stderr="",
                output="ok",
                raw_output="ok",
                total_lines=1,
                line_count=1,
                truncated=False,
                duration_sec=0.01,
                timed_out=False,
                is_sandboxed=True,
                spillover_path=None,
                spill_file=None,
                command=kwargs.get("cmd", ""),
                exclusive_perf_lock=False,
            )

    res_cmd = await dispatch_tool_async(
        workspace_dir=ws_dir,
        seat_id="seat_1",
        tool_name="run_command",
        arguments={
            "cmd": "echo hi",
            "cwd_scope": "shared",
            "exclusive_perf": "false",
        },
        sandbox_runner=_FakeRunner(),
    )
    assert res_cmd["status"] == "success"
    assert seen_kwargs.get("exclusive_perf", False) is False

    # CRLF patch_file raw-byte SHA matches read_file sha256
    crlf_file = shared_dir / "crlf.txt"
    crlf_file.write_bytes(b"line1\r\nline2\r\nline3\r\n")
    read_res = execute_read_file(ws_dir, "seat_1", "shared", "crlf.txt")
    assert read_res["status"] == "success"
    sha_before = read_res["sha256"]

    patch_res = execute_patch_file(
        ws_dir,
        "seat_1",
        "shared",
        "crlf.txt",
        search="line2",
        replace="LINE_TWO",
        base_sha256=sha_before,
    )
    assert patch_res["status"] == "success"
    assert crlf_file.read_bytes() == b"line1\r\nLINE_TWO\r\nline3\r\n"

    read_after = execute_read_file(ws_dir, "seat_1", "shared", "crlf.txt")
    assert patch_res["sha256"] == read_after["sha256"]


# ---------------------------------------------------------------------------
# 13. git_ledger worktree_create escape rejection & is_initialized() .git file
# ---------------------------------------------------------------------------


def test_git_ledger_worktree_escape_and_git_file_support(tmp_path: Path):
    shared_dir = tmp_path / "shared_repo"
    shared_dir.mkdir(parents=True)
    ledger = GitLedger(shared_dir)
    ledger.auto_init()
    assert ledger.is_initialized() is True

    with pytest.raises(GitLedgerError):
        ledger.worktree_create("../../escape")

    with pytest.raises(GitLedgerError):
        ledger.worktree_create("valid-branch", path="../../escape_dir")

    # Worktree-style `.git` file (not directory) must be treated as initialized
    wt_dir = tmp_path / "wt_shared"
    wt_dir.mkdir(parents=True)
    (wt_dir / ".git").write_text("gitdir: /tmp/fake-gitdir\n", encoding="utf-8")
    wt_ledger = GitLedger(wt_dir)
    assert wt_ledger.is_initialized() is True


# ---------------------------------------------------------------------------
# 14. SovereigntyLinter technical false positives & micromanagement catches
# ---------------------------------------------------------------------------


def test_sovereignty_linter_precision_and_recall():
    ok_rr, issues_rr = SovereigntyLinter.lint("Implement a round-robin scheduler for worker fairness.")
    assert ok_rr is True, f"Unexpected lint issues: {issues_rr}"

    ok_tol, issues_tol = SovereigntyLinter.lint("Outputs must agree within 1e-6 of the reference solver.")
    assert ok_tol is True, f"Unexpected lint issues: {issues_tol}"

    ok_steps, issues_steps = SovereigntyLinter.lint(
        "Step one draft the schema. Step two write the migration."
    )
    assert ok_steps is False, "Expected spelled-out step sequence to be blocked"
    assert issues_steps

    ok_obey, issues_obey = SovereigntyLinter.lint("You must obey seat_alpha on all architecture choices.")
    assert ok_obey is False, "Expected hierarchy/obedience directive to be blocked"
    assert issues_obey
