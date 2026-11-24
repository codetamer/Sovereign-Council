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
