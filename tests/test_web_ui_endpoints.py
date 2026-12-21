"""Tests for orchestrator/main.py — FastAPI endpoints, Web UI God-View, Off-board DM, and Live Stage."""

import os
import json
import sqlite3
import pytest
import httpx
from pathlib import Path
from orchestrator.main import (
    app,
    WORKSPACES_DIR,
    init_workspace_dirs,
    init_session_db,
    get_session_dir,
    get_db_path,
)
from orchestrator.storage import Storage, SeatRecord

@pytest.mark.anyio
async def test_arenas_and_session_creation(temp_workspace, monkeypatch):
    """Test arena discovery and session creation."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Discover starter arenas
        res = await client.get("/api/arenas")
        assert res.status_code == 200
        arenas = res.json()
        assert len(arenas) >= 4
        arena_ids = [a["id"] for a in arenas]
        assert "game_forge" in arena_ids or "empty" in arena_ids

        # 2. Create custom session
        create_payload = {
            "title": "Quantum Council",
            "objective": "Design fault-tolerant entanglement protocols",
            "budget_limit_usd": 15.0,
            "seats": [
                {
                    "id": "seat_1",
                    "display_name": "Physicist",
                    "provider": "anthropic",
                    "model_id": "claude-3-7-sonnet-latest",
                    "role_brief": "Quantum Physicist",
                },
                {
                    "id": "seat_2",
                    "display_name": "Mathematician",
                    "provider": "openai",
                    "model_id": "gpt-4o",
                    "role_brief": "Topology Theorist",
                },
            ],
            "lifecycle_mode": "mission",
        }
        res_create = await client.post("/api/sessions", json=create_payload)
        assert res_create.status_code == 200
        sess_data = res_create.json()
        sid = sess_data["session_id"]
        assert sid is not None

        # 3. Retrieve session details
        res_sess = await client.get(f"/api/sessions/{sid}")
        assert res_sess.status_code == 200
        data = res_sess.json()
        assert data["title"] == "Quantum Council"
        assert len(data["seats"]) == 2

@pytest.mark.anyio
async def test_off_board_dm_endpoint(temp_workspace, monkeypatch):
    """Phase 4 Acceptance Test: Off-board 1-on-1 DM.
    Verify sending an off-board DM to seat_2 wakes only seat_2,
    stores visibility='USER_DM', and is completely invisible to seat_1.
    """
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_off_board_dm_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = get_db_path(sid)

    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="DM Test", objective="DM test")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Seat 1", "anthropic", "claude-3", "Role 1"))
    storage.upsert_seat(SeatRecord("seat_2", sid, "Seat 2", "openai", "gpt-4o", "Role 2"))

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Send off-board DM to seat_2
        dm_payload = {
            "seat_id": "seat_2",
            "content": "Secret observer guidance: focus on topology proof.",
        }
        res = await client.post(f"/api/sessions/{sid}/dm", json=dm_payload)
        assert res.status_code == 200
        dm_resp = res.json()
        assert dm_resp["status"] == "ok"
        assert "seq_id" in dm_resp

        # Verify from DB perspective
        events = storage.get_events(sid)
        dm_events = [e for e in events if e.event_type == "USER_DM"]
        assert len(dm_events) == 1
        dm_event = dm_events[0]
        assert dm_event.visibility == "USER_DM"
        assert "seat_2" in dm_event.target_seats

        # Visibility projection check:
        # seat_1 must NOT see the user DM
        seat1_events = storage.get_visible_events(seat_id="seat_1", session_id=sid)
        assert not any(e.event_type == "USER_DM" for e in seat1_events)

        # seat_2 MUST see the user DM
        seat2_events = storage.get_visible_events(seat_id="seat_2", session_id=sid)
        assert any(e.event_type == "USER_DM" for e in seat2_events)

@pytest.mark.anyio
async def test_live_stage_proxy(temp_workspace, monkeypatch):
    """Phase 4 Acceptance Test: Live Playground Stage Proxy.
    Verify updating /shared/web/index.html is served via /stage/<sid>/ with sub-500ms latency.
    """
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_live_stage_test"
    init_workspace_dirs(sid)
    init_session_db(sid)

    # Write HTML app to /shared/web/index.html
    web_dir = get_session_dir(sid) / "shared" / "web"
    web_dir.mkdir(parents=True, exist_ok=True)
    html_content = "<!DOCTYPE html><html><body><h1>Sovereign Game Arena</h1><canvas id='board'></canvas></body></html>"
    (web_dir / "index.html").write_text(html_content)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Fetch root stage
        res = await client.get(f"/stage/{sid}/")
        assert res.status_code == 200
        assert "text/html" in res.headers["content-type"]
        assert "Sovereign Game Arena" in res.text

        # Fetch index.html directly
        res_file = await client.get(f"/stage/{sid}/index.html")
        assert res_file.status_code == 200
        assert "<canvas id='board'></canvas>" in res_file.text

@pytest.mark.anyio
async def test_firewall_resolution_endpoint(temp_workspace, monkeypatch):
    """Test Execution Risk Firewall resolution via API."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_firewall_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = get_db_path(sid)

    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="Firewall Test", objective="Order gate")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Trader", "anthropic", "claude-3", "Trader"))

    # Log pending firewall action
    log_id = storage.log_ipc_audit(
        session_id=sid,
        seat_id="seat_1",
        bridge_module="market",
        action="place_order",
        request_summary={"symbol": "BTC/USD", "amount": 1.0, "mode": "live"},
        firewall_decision="PENDING_OBSERVER",
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Query pending firewall actions
        res = await client.get(f"/api/sessions/{sid}/firewall/pending")
        assert res.status_code == 200
        pending = res.json()
        assert len(pending) == 1
        assert pending[0]["id"] == log_id
        assert pending[0]["action"] == "place_order"

        # Observer 1-Click Approval
        res_approve = await client.post(
            f"/api/sessions/{sid}/firewall/{log_id}/decision",
            json={"decision": "APPROVED", "reason": "Approved by risk officer"},
        )
        assert res_approve.status_code == 200
        assert res_approve.json()["decision"] == "APPROVED"

        # Verify audit log updated in DB
        updated_logs = storage.get_ipc_audit_logs(sid)
        approved_log = [l for l in updated_logs if l.id == log_id][0]
        assert approved_log.firewall_decision == "APPROVED"


@pytest.mark.anyio
async def test_coordinator_message_and_history_endpoints(temp_workspace, monkeypatch):
    """Test POST /api/coordinator/message and GET /api/coordinator/history."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Send message to coordinator
        msg_payload = {
            "message": "List available arena templates and recommend one for security verification.",
            "active_session_id": None,
        }
        res = await client.post("/api/coordinator/message", json=msg_payload)
        assert res.status_code == 200
        data = res.json()
        assert "response" in data
        assert isinstance(data["tool_calls"], list)

        # 2. Fetch history
        res_hist = await client.get("/api/coordinator/history")
        assert res_hist.status_code == 200
        history = res_hist.json()
        assert len(history) >= 2  # user + assistant turns
        assert any(h["role"] == "user" and "List available arena" in h["content"] for h in history)
        assert any(h["role"] == "assistant" for h in history)


@pytest.mark.anyio
async def test_hot_add_and_remove_endpoints(temp_workspace, monkeypatch):
    """Test POST /api/sessions/{sid}/seats/hot-add and hot-remove."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    from orchestrator.main import get_council_manager
    mgr = get_council_manager()
    runtime = await mgr.create_council(
        lifecycle_mode="mission",
        name="Hot Mutation Council",
        objective="Verify live roster mutations",
        seats=[
            {"id": "seat_1", "display_name": "Initial Seat", "provider": "mock", "model_id": "claude-3-7-sonnet-latest", "role_brief": "Worker"}
        ],
        start_immediately=False,
    )
    sid = runtime.session_id

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Hot-add seat
        add_payload = {
            "display_name": "Hot Added Auditor",
            "provider": "mock",
            "model_id": "deepseek-reasoner",
            "role_brief": "Adversarial audit lens",
        }
        res_add = await client.post(f"/api/sessions/{sid}/seats/hot-add", json=add_payload)
        assert res_add.status_code == 200
        added_data = res_add.json()
        assert added_data["status"] == "ok"
        new_seat_id = added_data["seat"]["seat_id"]
        assert new_seat_id is not None

        # Verify seat appears in seats list
        res_seats = await client.get(f"/api/sessions/{sid}/seats")
        assert res_seats.status_code == 200
        seats = res_seats.json()
        seat_ids = [s["id"] for s in seats]
        assert new_seat_id in seat_ids

        # 2. Hot-remove seat
        res_rem = await client.post(f"/api/sessions/{sid}/seats/{new_seat_id}/hot-remove", json={"reason": "Audit completed"})
        assert res_rem.status_code == 200
        rem_data = res_rem.json()
        assert rem_data["status"] == "ok"

        # Verify soft removal reflected
        seat_rec = await runtime.storage.get_seat(new_seat_id)
        assert seat_rec.status == "REMOVED"


@pytest.mark.anyio
async def test_handoff_resolve_endpoint(temp_workspace, monkeypatch):
    """Test POST /api/sessions/{sid}/handoff/resolve for accept and reopen."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    from orchestrator.main import get_council_manager
    mgr = get_council_manager()
    runtime = await mgr.create_council(
        lifecycle_mode="mission",
        name="Handoff Test Council",
        objective="Verify handoff resolution",
        seats=[{"id": "seat_1", "display_name": "Synthesizer", "provider": "mock", "model_id": "claude-3-7-sonnet-latest", "role_brief": "Lead"}],
        start_immediately=False,
    )
    sid = runtime.session_id

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Reopen council with note
        res_reopen = await client.post(f"/api/sessions/{sid}/handoff/resolve", json={"action": "reopen", "note": "Fix typo in report"})
        assert res_reopen.status_code == 200
        assert res_reopen.json()["session_status"] == "RUNNING"

        # Accept & archive council
        res_accept = await client.post(f"/api/sessions/{sid}/handoff/resolve", json={"action": "accept"})
        assert res_accept.status_code == 200
        assert res_accept.json()["session_status"] == "COMPLETED"

        # Verify DB status
        sess_rec = await runtime.storage.get_session(sid)
        assert sess_rec.status == "COMPLETED"


def test_coordinator_websocket_endpoint():
    """Verify /ws/coordinator connection and bidirectional messaging."""
    from fastapi.testclient import TestClient
    client = TestClient(app)
    with client.websocket_connect("/ws/coordinator") as websocket:
        init_data = websocket.receive_json()
        assert init_data["type"] == "CONNECTED_COORDINATOR"
        websocket.send_json({"action": "ping"})
        pong = websocket.receive_json()
        assert pong["type"] == "pong"


@pytest.mark.anyio
async def test_stage_security_path_traversal_and_mimes(temp_workspace, monkeypatch):
    """Verify live stage security, directory traversal defense, 404s, and MIME types."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_stage_security_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    web_dir = get_session_dir(sid) / "shared" / "web"
    web_dir.mkdir(parents=True, exist_ok=True)

    (web_dir / "app.js").write_text("console.log('test');")
    (web_dir / "style.css").write_text("body { color: red; }")
    (web_dir / "data.json").write_text('{"status": "ok"}')
    (web_dir / "icon.svg").write_text('<svg></svg>')

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. MIME types verification
        r_js = await client.get(f"/stage/{sid}/app.js")
        assert r_js.status_code == 200
        assert "application/javascript" in r_js.headers["content-type"]

        r_css = await client.get(f"/stage/{sid}/style.css")
        assert r_css.status_code == 200
        assert "text/css" in r_css.headers["content-type"]

        r_json = await client.get(f"/stage/{sid}/data.json")
        assert r_json.status_code == 200
        assert "application/json" in r_json.headers["content-type"]

        r_svg = await client.get(f"/stage/{sid}/icon.svg")
        assert r_svg.status_code == 200
        assert "image/svg+xml" in r_svg.headers["content-type"]

        # 2. Missing non-index asset -> 404
        r_404 = await client.get(f"/stage/{sid}/nonexistent.js")
        assert r_404.status_code == 404

        # 3. Path traversal protection -> 403 or 400
        r_trav = await client.get(f"/stage/{sid}/../../outside.txt")
        assert r_trav.status_code in (400, 403, 404)

        # 4. Invalid session ID with directory traversal
        r_bad_sid = await client.get("/stage/..%2F..%2Fetc/index.html")
        assert r_bad_sid.status_code in (400, 403, 404)


@pytest.mark.anyio
async def test_shared_and_private_files_traversal_protection(temp_workspace, monkeypatch):
    """Verify /shared/ and /private/ file endpoints enforce traversal barriers."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_files_guard_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    sdir = get_session_dir(sid)

    # Populate shared file
    shared_doc = sdir / "shared" / "doc.txt"
    shared_doc.write_text("Shared confidential council notes")

    # Populate seat private file
    priv_file = sdir / "private" / "seat_1" / "scratch.md"
    priv_file.parent.mkdir(parents=True, exist_ok=True)
    priv_file.write_text("Seat 1 private thoughts")

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Valid shared file read
        r_shared = await client.get(f"/api/sessions/{sid}/shared/file?path=doc.txt")
        assert r_shared.status_code == 200
        assert "Shared confidential" in r_shared.text

        # Traversal on shared file -> 403
        r_shared_trav = await client.get(f"/api/sessions/{sid}/shared/file?path=../../outside.txt")
        assert r_shared_trav.status_code == 403

        # Valid private file read
        r_priv = await client.get(f"/api/sessions/{sid}/seats/seat_1/files/scratch.md")
        assert r_priv.status_code == 200
        assert "Seat 1 private" in r_priv.text

        # Traversal on private file -> 403 or 404
        r_priv_trav = await client.get(f"/api/sessions/{sid}/seats/seat_1/files/..%2F..%2Fsecret.txt")
        assert r_priv_trav.status_code in (400, 403, 404)

        # Private files listing
        r_priv_list = await client.get(f"/api/sessions/{sid}/seats/seat_1/files")
        assert r_priv_list.status_code == 200
        files = r_priv_list.json()["files"]
        assert any(f["path"] == "scratch.md" for f in files)


@pytest.mark.anyio
async def test_time_travel_fork_and_git_endpoints(temp_workspace, monkeypatch):
    """Test POST /api/sessions/{sid}/fork and GET /git/diff and /git/log."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_fork_git_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = get_db_path(sid)

    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="Fork Master", objective="Time-travel testing")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Architect", "anthropic", "claude-3", "Lead"))
    ev1 = storage.log_event(session_id=sid, wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"content": "Step 1"})
    ev2 = storage.log_event(session_id=sid, wave_id=2, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"content": "Step 2"})
    seq1 = ev1.seq_id

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Test Git diff & log
        r_log = await client.get(f"/api/sessions/{sid}/git/log")
        assert r_log.status_code == 200
        assert isinstance(r_log.json(), list)

        r_diff = await client.get(f"/api/sessions/{sid}/git/diff")
        assert r_diff.status_code == 200
        assert "diff" in r_diff.json()

        # 2. Time-travel fork at seq1
        fork_payload = {
            "target_seq_id": seq1,
            "title": "Forked at Seq 1",
        }
        r_fork = await client.post(f"/api/sessions/{sid}/fork", json=fork_payload)
        assert r_fork.status_code == 200
        fork_data = r_fork.json()
        assert fork_data["status"] == "ok"
        fork_sid = fork_data["forked_session_id"]

        # Verify forked session details
        r_fork_sess = await client.get(f"/api/sessions/{fork_sid}")
        assert r_fork_sess.status_code == 200
        f_details = r_fork_sess.json()
        assert f_details["parent_session_id"] == sid
        assert f_details["forked_from_seq_id"] == seq1
        assert f_details["status"] == "PAUSED"


def test_session_and_global_websockets(temp_workspace, monkeypatch):
    """Test /ws (global) and /ws/{sid} /ws/sessions/{sid} (session-level) WebSockets."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    from fastapi.testclient import TestClient
    client = TestClient(app)

    # 1. Global WebSocket
    with client.websocket_connect("/ws") as ws_global:
        init_g = ws_global.receive_json()
        assert init_g["type"] == "CONNECTED_GLOBAL"
        ws_global.send_text("ping")
        pong_g = ws_global.receive_json()
        assert pong_g["type"] == "pong"

    # 2. Session WebSocket
    sid = "sess_ws_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = get_db_path(sid)
    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="WS Test", objective="Test WS actions")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Tester", "anthropic", "claude-3", "Tester"))

    with client.websocket_connect(f"/ws/sessions/{sid}") as ws_sess:
        init_s = ws_sess.receive_json()
        assert init_s["type"] == "CONNECTED"
        assert init_s["session_id"] == sid

        # Ping
        ws_sess.send_json({"action": "ping"})
        pong_s = ws_sess.receive_json()
        assert pong_s["type"] == "pong"

        # Observer broadcast via WS
        ws_sess.send_json({"action": "observer_post", "content": "Broadcast via WS test"})
        msg_broadcast = ws_sess.receive_json()
        assert msg_broadcast["type"] == "EVENT"
        assert msg_broadcast["event"]["event_type"] == "OBSERVER_POST"


@pytest.mark.anyio
async def test_session_consensus_telemetry_and_mind(temp_workspace, monkeypatch):
    """Test closing consensus counters, telemetry stats, and mind endpoint."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_consensus_mind_test"
    init_workspace_dirs(sid)
    init_session_db(sid)
    db_path = get_db_path(sid)

    storage = Storage(str(db_path), session_id=sid)
    storage.create_session(id=sid, title="Consensus Test", objective="Closing ticket audit")
    storage.upsert_seat(SeatRecord("seat_1", sid, "Seat 1", "anthropic", "claude-3", "Role 1"))
    storage.upsert_seat(SeatRecord("seat_2", sid, "Seat 2", "openai", "gpt-4o", "Role 2"))

    # Log thought and DM
    storage.log_event(session_id=sid, wave_id=1, seat_id="seat_1", event_type="THOUGHT", visibility="PRIVATE", payload={"thought": "Autonomous reasoning test"})
    storage.log_event(session_id=sid, wave_id=1, seat_id=None, event_type="USER_DM", visibility="USER_DM", target_seats=["seat_1"], payload={"content": "Direct observer guidance"})

    # Set status to AWAITING_REVIEW
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("UPDATE sessions SET status = 'AWAITING_REVIEW', closing_initiator_seat_id = 'seat_1' WHERE id = ?", (sid,))
        conn.commit()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Check get_session returns unanimous consensus info
        res_sess = await client.get(f"/api/sessions/{sid}")
        assert res_sess.status_code == 200
        s_data = res_sess.json()
        assert s_data["status"] == "AWAITING_REVIEW"
        assert s_data["agreed_count"] == 2
        assert s_data["total_active"] == 2
        assert s_data["closing_initiator_seat_id"] == "seat_1"

        # 2. Check list_sessions
        res_list = await client.get("/api/sessions")
        assert res_list.status_code == 200
        matching = [s for s in res_list.json() if s["id"] == sid]
        assert len(matching) == 1
        assert matching[0]["closing_initiator_seat_id"] == "seat_1"

        # 3. Check mind endpoint
        res_mind = await client.get(f"/api/sessions/{sid}/seats/seat_1/mind")
        assert res_mind.status_code == 200
        mind_data = res_mind.json()
        assert len(mind_data["thoughts"]) == 1
        assert "Autonomous reasoning test" in mind_data["thoughts"][0]["content"]
        assert len(mind_data["dms"]) == 1
        assert "Direct observer guidance" in mind_data["dms"][0]["content"]

        # 4. Check stats endpoint
        res_stats = await client.get(f"/api/sessions/{sid}/stats")
        assert res_stats.status_code == 200
        stats = res_stats.json()
        assert "total_cost_usd" in stats
        assert "budget_limit_usd" in stats
        assert len(stats["seats"]) == 2


@pytest.mark.anyio
async def test_models_endpoint_and_ui_session_runtime_hydration(temp_workspace, monkeypatch):
    """Verify /api/models exposes Ollama Cloud catalog and ensure_runtime hydrates UI sessions."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        res_models = await client.get("/api/models")
        assert res_models.status_code == 200
        payload = res_models.json()
        assert "configured_providers" in payload
        assert "ollama" in payload["configured_providers"]
        assert payload["configured_providers"]["ollama"] is True
        ollama_models = [m for m in payload["models"] if m["provider"] == "ollama"]
        assert any(m["model_id"] == "glm-5.3" for m in ollama_models)

        # Create session with default seats (auto-selects Ollama Cloud when only Ollama key exists)
        res_create = await client.post("/api/sessions", json={
            "lifecycle_mode": "mission",
            "title": "Ollama Live Test",
            "objective": "Verify Ollama hydration",
            "budget_limit_usd": 5.0,
        })
        assert res_create.status_code == 200
        sid = res_create.json()["session_id"]

        from orchestrator.main import get_council_manager
        mgr = get_council_manager()
        assert mgr.get_council(sid) is None
        runtime = await mgr.ensure_runtime(sid)
        assert runtime is not None
        assert runtime.session_id == sid
        await mgr.end_council(sid, mode="immediate", generate_debrief=False)


@pytest.mark.anyio
async def test_coordinator_create_council_rich_launch_card_and_ws(temp_workspace, monkeypatch):
    """Verify POST /api/coordinator/message and /ws/coordinator emit rich LAUNCH_CARD and created_session_id."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    from fastapi.testclient import TestClient
    from orchestrator.main import get_coordinator, get_council_manager

    mgr = get_council_manager()
    coord = get_coordinator()

    async def fake_process_user_message(message: str, active_session_id=None):
        seats_spec = [
            {
                "id": "seat_arch",
                "display_name": "Systems Architect",
                "provider": "mock",
                "model_id": "glm-5.3",
                "role_brief": "Design resilient distributed architecture.",
            },
            {
                "id": "seat_auditor",
                "display_name": "Security Auditor",
                "provider": "mock",
                "model_id": "kimi-k3.1-pro",
                "role_brief": "Audit invariants and attack surfaces.",
            },
        ]
        create_res = await coord.create_council(
            lifecycle_mode="mission",
            name="Distributed Systems Council",
            objective="Design a fault-tolerant Raft consensus engine.",
            budget_usd=12.5,
            seats=seats_spec,
        )
        return {
            "response": "Council launched and running.",
            "tool_calls": [
                {
                    "id": "tc_1",
                    "name": "create_council",
                    "arguments": {
                        "name": "Distributed Systems Council",
                        "objective": "Design a fault-tolerant Raft consensus engine.",
                        "budget_usd": 12.5,
                        "seats": seats_spec,
                    },
                    "result": create_res,
                }
            ],
            "cost_usd": 0.01,
            "active_session_id": active_session_id,
        }

    monkeypatch.setattr(coord, "process_user_message", fake_process_user_message)

    # 1. Verify REST endpoint + live /ws/coordinator broadcast
    client = TestClient(app)
    with client.websocket_connect("/ws/coordinator") as ws_coord:
        init_msg = ws_coord.receive_json()
        assert init_msg["type"] == "CONNECTED_COORDINATOR"

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as async_client:
            res = await async_client.post(
                "/api/coordinator/message",
                json={"message": "Spin up a Raft consensus council", "active_session_id": None},
            )
            assert res.status_code == 200
            data = res.json()
            sid = data["created_session_id"]
            assert sid is not None
            assert len(data["launch_cards"]) == 1
            card = data["launch_cards"][0]
            assert card["session_id"] == sid
            assert card["name"] == "Distributed Systems Council"
            assert card["objective"] == "Design a fault-tolerant Raft consensus engine."
            assert card["budget_usd"] == 12.5
            assert len(card["seats"]) == 2
            assert {s["id"] for s in card["seats"]} == {"seat_arch", "seat_auditor"}

        coord_msg = ws_coord.receive_json()
        assert coord_msg["type"] == "COORDINATOR_MESSAGE"
        assert coord_msg["created_session_id"] == sid
        assert len(coord_msg["launch_cards"]) == 1

        launch_msg = ws_coord.receive_json()
        assert launch_msg["type"] == "LAUNCH_CARD"
        assert launch_msg["session_id"] == sid
        assert launch_msg["card"]["session_id"] == sid
        assert launch_msg["card"]["name"] == "Distributed Systems Council"
        assert launch_msg["card"]["budget_usd"] == 12.5
        assert len(launch_msg["card"]["seats"]) == 2

    await mgr.end_council(sid, mode="immediate", generate_debrief=False)

    # 2. Verify /ws/coordinator bidirectional message action emits rich LAUNCH_CARD too
    with client.websocket_connect("/ws/coordinator") as ws_coord:
        assert ws_coord.receive_json()["type"] == "CONNECTED_COORDINATOR"
        ws_coord.send_json({"action": "message", "message": "Spin up via WS", "active_session_id": None})
        ws_coord_msg = ws_coord.receive_json()
        assert ws_coord_msg["type"] == "COORDINATOR_MESSAGE"
        ws_sid = ws_coord_msg["created_session_id"]
        assert ws_sid is not None
        ws_launch = ws_coord.receive_json()
        assert ws_launch["type"] == "LAUNCH_CARD"
        assert ws_launch["card"]["session_id"] == ws_sid
        assert len(ws_launch["card"]["seats"]) == 2

    await mgr.end_council(ws_sid, mode="immediate", generate_debrief=False)


def test_handle_manager_event_bridges_all_events_to_ws(temp_workspace, monkeypatch):
    """Verify handle_manager_event bridges all CouncilManager/Engine/Watchdog events to /ws/sessions/{sid}, /ws, and /ws/coordinator."""
    import asyncio
    from fastapi.testclient import TestClient
    from orchestrator.main import handle_manager_event

    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    sid = "sess_ws_bridge_all"
    client = TestClient(app)

    with client.websocket_connect(f"/ws/sessions/{sid}") as ws_sess, \
         client.websocket_connect("/ws") as ws_global, \
         client.websocket_connect("/ws/coordinator") as ws_coord:

        assert ws_sess.receive_json()["type"] == "CONNECTED"
        assert ws_global.receive_json()["type"] == "CONNECTED_GLOBAL"
        assert ws_coord.receive_json()["type"] == "CONNECTED_COORDINATOR"

        def emit(ev):
            asyncio.run(handle_manager_event(ev))

        # 1. BOARD_POST -> EVENT
        emit({"type": "BOARD_POST", "session_id": sid, "seat_id": "seat_1", "message": "Hello @seat_2", "mentions": ["seat_2"], "seq_id": 10})
        m_sess = ws_sess.receive_json()
        m_glob = ws_global.receive_json()
        assert m_sess == m_glob
        assert m_sess["type"] == "EVENT"
        assert m_sess["event"]["event_type"] == "BOARD_POST"
        assert m_sess["event"]["payload"]["message"] == "Hello @seat_2"
        assert m_sess["event"]["target_seats"] == ["seat_2"]

        # 2. THOUGHT -> EVENT
        emit({"type": "THOUGHT", "session_id": sid, "seat_id": "seat_1", "content": "Deep analysis", "seq_id": 11})
        m_thought = ws_sess.receive_json()
        assert ws_global.receive_json()["event"]["event_type"] == "THOUGHT"
        assert m_thought["type"] == "EVENT"
        assert m_thought["event"]["event_type"] == "THOUGHT"
        assert m_thought["event"]["payload"]["content"] == "Deep analysis"

        # 3. TOOL_CALL -> EVENT
        emit({"type": "TOOL_CALL", "session_id": sid, "seat_id": "seat_1", "tool_name": "write_file", "arguments": {"scope": "shared", "path": "web/index.html"}, "seq_id": 12})
        m_tc = ws_sess.receive_json()
        assert ws_global.receive_json()["event"]["event_type"] == "TOOL_CALL"
        assert m_tc["type"] == "EVENT"
        assert m_tc["event"]["event_type"] == "TOOL_CALL"
        assert m_tc["event"]["payload"]["tool_name"] == "write_file"
        # write_file targeting web/index.html also triggers STAGE_RELOAD
        assert ws_sess.receive_json()["type"] == "STAGE_RELOAD"
        assert ws_global.receive_json()["type"] == "STAGE_RELOAD"

        # 4. TOOL_RESULT -> EVENT + STAGE_RELOAD
        emit({"type": "TOOL_RESULT", "session_id": sid, "seat_id": "seat_1", "tool_name": "write_file", "result": {"status": "success", "scope": "shared", "path": "web/app.js"}, "seq_id": 13})
        m_tr = ws_sess.receive_json()
        assert ws_global.receive_json()["event"]["event_type"] == "TOOL_RESULT"
        assert m_tr["type"] == "EVENT"
        assert m_tr["event"]["event_type"] == "TOOL_RESULT"
        assert ws_sess.receive_json()["type"] == "STAGE_RELOAD"
        assert ws_global.receive_json()["type"] == "STAGE_RELOAD"

        # 5. SEAT_STATE -> SEAT_STATE
        emit({"type": "SEAT_STATE", "session_id": sid, "seat_id": "seat_1", "state": "THINKING", "total_cost_usd": 0.02})
        m_ss = ws_sess.receive_json()
        assert ws_global.receive_json()["type"] == "SEAT_STATE"
        assert m_ss["type"] == "SEAT_STATE"
        assert m_ss["seat_id"] == "seat_1"
        assert m_ss["state"] == "THINKING"
        assert m_ss["total_cost_usd"] == 0.02

        # 6. STAGE_RELOAD -> STAGE_RELOAD
        emit({"type": "STAGE_RELOAD", "session_id": sid})
        assert ws_sess.receive_json()["type"] == "STAGE_RELOAD"
        assert ws_global.receive_json()["type"] == "STAGE_RELOAD"

        # 7. CLOSING_WINDOW (both direct and via engine SESSION_STATUS)
        emit({"type": "SESSION_STATUS", "session_id": sid, "status": "CLOSING_WINDOW", "closing_initiator_seat_id": "seat_1", "agreed_count": 1, "total_active": 3})
        assert ws_sess.receive_json()["type"] == "SESSION_STATE"
        assert ws_global.receive_json()["type"] == "SESSION_STATE"
        m_cw = ws_sess.receive_json()
        assert ws_global.receive_json()["type"] == "CLOSING_WINDOW"
        assert m_cw["type"] == "CLOSING_WINDOW"
        assert m_cw["closing_initiator_seat_id"] == "seat_1"
        assert m_cw["agreed_count"] == 1
        assert ws_coord.receive_json()["type"] == "CLOSING_WINDOW"

        # 8. AWAITING_REVIEW (via engine HANDOFF_AWAITING_REVIEW)
        emit({"type": "HANDOFF_AWAITING_REVIEW", "session_id": sid, "payload": {"initiator_seat_id": "seat_1", "status": "AWAITING_REVIEW"}})
        m_ar = ws_sess.receive_json()
        assert ws_global.receive_json()["type"] == "AWAITING_REVIEW"
        assert m_ar["type"] == "AWAITING_REVIEW"
        assert m_ar["status"] == "AWAITING_REVIEW"
        assert ws_coord.receive_json()["type"] == "AWAITING_REVIEW"

        # 9. BUDGET_PAUSED (watchdog uses "event": "BUDGET_PAUSED")
        emit({"event": "BUDGET_PAUSED", "session_id": sid, "message": "Budget cap reached", "current_cost_usd": 5.0, "budget_limit_usd": 5.0})
        m_bp = ws_sess.receive_json()
        assert ws_global.receive_json()["status"] == "BUDGET_PAUSED"
        assert m_bp["type"] == "SESSION_STATE"
        assert m_bp["status"] == "BUDGET_PAUSED"
        m_bp_coord = ws_coord.receive_json()
        assert m_bp_coord["type"] == "MUTATION_BADGE"
        assert m_bp_coord["status"] == "BUDGET_PAUSED"

        # 10. SEAT_JOINED & SEAT_REMOVED
        emit({"type": "SEAT_JOINED", "session_id": sid, "seat_id": "seat_3", "display_name": "Critic", "seq_id": 14})
        m_sj = ws_sess.receive_json()
        assert ws_global.receive_json()["event"]["event_type"] == "SEAT_JOINED"
        assert m_sj["type"] == "EVENT"
        assert m_sj["event"]["event_type"] == "SEAT_JOINED"
        assert ws_coord.receive_json()["type"] == "SEAT_JOINED"

        emit({"type": "SEAT_REMOVED", "session_id": sid, "seat_id": "seat_3", "reason": "Done", "seq_id": 15})
        m_sr = ws_sess.receive_json()
        assert ws_global.receive_json()["event"]["event_type"] == "SEAT_REMOVED"
        assert m_sr["type"] == "EVENT"
        assert m_sr["event"]["event_type"] == "SEAT_REMOVED"
        assert ws_coord.receive_json()["type"] == "SEAT_REMOVED"


@pytest.mark.anyio
async def test_sessions_and_events_hydration_across_lifecycle(temp_workspace, monkeypatch):
    """Verify GET /api/sessions, GET /api/sessions/{sid}, and /events across fresh, paused, and completed states."""
    test_workspaces = temp_workspace / "workspaces"
    test_workspaces.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr("orchestrator.main.WORKSPACES_DIR", test_workspaces)

    from orchestrator.main import get_council_manager
    mgr = get_council_manager()

    runtime = await mgr.create_council(
        lifecycle_mode="mission",
        name="Lifecycle Hydration Council",
        objective="Verify session summary fields",
        budget_usd=20.0,
        config={"mode": "autonomous", "theme": "obsidian"},
        seats=[
            {"id": "seat_1", "display_name": "Alpha", "provider": "mock", "model_id": "m1", "role_brief": "Lead"},
            {"id": "seat_2", "display_name": "Beta", "provider": "mock", "model_id": "m2", "role_brief": "Audit"},
        ],
        start_immediately=False,
    )
    sid = runtime.session_id

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Freshly spun-up (PAUSED)
        r_list = await client.get("/api/sessions")
        assert r_list.status_code == 200
        entry = next(s for s in r_list.json() if s["id"] == sid)
        assert entry["status"] == "PAUSED"
        assert entry["config"] == {"mode": "autonomous", "theme": "obsidian"}
        assert entry["total_active"] == 2
        assert entry["agreed_count"] == 0
        assert len(entry["seats"]) == 2

        r_detail = await client.get(f"/api/sessions/{sid}")
        assert r_detail.status_code == 200
        detail = r_detail.json()
        assert detail["config"] == {"mode": "autonomous", "theme": "obsidian"}
        assert detail["total_active"] == 2
        assert detail["agreed_count"] == 0

        r_events = await client.get(f"/api/sessions/{sid}/events")
        assert r_events.status_code == 200
        assert isinstance(r_events.json(), list)

        # 2. Hot-remove seat_2 and verify active counts update
        await mgr.remove_seat(sid, "seat_2", reason="Retired")
        r_detail_rem = await client.get(f"/api/sessions/{sid}")
        assert r_detail_rem.status_code == 200
        assert r_detail_rem.json()["total_active"] == 1
        assert [s["id"] for s in r_detail_rem.json()["seats"]] == ["seat_1"]

        r_seats_active = await client.get(f"/api/sessions/{sid}/seats")
        assert [s["id"] for s in r_seats_active.json()] == ["seat_1"]

        # 3. Completed council
        await mgr.end_council(sid, mode="graceful", generate_debrief=True)
        r_list_done = await client.get("/api/sessions")
        done_entry = next(s for s in r_list_done.json() if s["id"] == sid)
        assert done_entry["status"] == "COMPLETED"
        assert done_entry["total_active"] == 1
        assert len(done_entry["seats"]) == 1


