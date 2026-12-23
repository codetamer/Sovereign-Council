"""Tests for upgraded BrowserHandler: persistent auth profile, visible handoff guards, per-seat isolation, multi-tab & native helpers."""

from __future__ import annotations

import asyncio
import http.server
import json
import os
import stat
import threading
from pathlib import Path
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from bridge_sdk.council_bridge import BrowserClient
from orchestrator.ipc_broker import BrowserHandler
import orchestrator.main as main_mod
from orchestrator.manager import CouncilManager


class _TestPageHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.path == "/page2":
            body = b"<html><head><title>Page Two</title></head><body><h1>Second Page</h1><p>Arrived</p></body></html>"
        else:
            body = (
                b"<html><head><title>Test Lab</title></head>"
                b"<body style='height:3000px'>"
                b"<h1>Browser Lab</h1>"
                b"<input id='q' type='text' />"
                b"<select id='sel'><option value='a'>Alpha</option><option value='b'>Beta</option></select>"
                b"<button id='btn' onclick=\"document.getElementById('out').textContent='clicked:' + document.getElementById('sel').value\">Go</button>"
                b"<div id='out'>idle</div>"
                b"<a id='next' href='/page2'>Next</a>"
                b"<script>localStorage.setItem('k','from-page');</script>"
                b"</body></html>"
            )
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _start_local_server():
    srv = http.server.HTTPServer(("127.0.0.1", 0), _TestPageHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port


@pytest.mark.anyio
async def test_browser_profile_atomic_0600_and_handoff_no_display(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    events = []
    bh = BrowserHandler(ws, session_id="sess_b1", handoff_callback=lambda e: events.append(e))

    # Empty initial status
    st0 = bh.profile_status()
    assert st0["has_profile"] is False
    assert st0["handoff_open"] is False

    # Write profile atomically with 0600 permissions inside .auth/
    bh._write_profile_atomic({"cookies": [{"name": "sid", "value": "secret", "domain": "example.com", "path": "/"}], "origins": []})
    st1 = bh.profile_status()
    assert st1["has_profile"] is True
    assert st1["size_bytes"] > 0
    mode = stat.S_IMODE(bh.profile_path.stat().st_mode)
    assert mode == 0o600

    # No display -> clear error on open_human_handoff
    with patch.dict(os.environ, {"DISPLAY": "", "WAYLAND_DISPLAY": ""}, clear=False):
        res = await bh.open_human_handoff(url="https://example.com/login")
        assert res["status"] == "error"
        assert "display" in res["error"].lower()

    # request_human emits non-blocking event cleanly
    req = await bh.request_human(reason="Sign in to dashboard", url="https://example.com/login", seat_id="seat_1")
    assert req["status"] == "requested"
    assert len(events) == 1
    assert events[0]["type"] == "BROWSER_HANDOFF_REQUESTED"
    assert events[0]["seat_id"] == "seat_1"
    assert events[0]["url"] == "https://example.com/login"

    # clear_profile removes saved file
    cleared = await bh.clear_profile()
    assert cleared["has_profile"] is False
    assert not bh.profile_path.exists()

    # Refuse symlinked .auth dir
    auth_dir = ws / ".auth"
    outside = tmp_path / "outside"
    outside.mkdir()
    auth_dir.rmdir()
    auth_dir.symlink_to(outside)
    with pytest.raises(ValueError):
        bh._write_profile_atomic({"cookies": [], "origins": []})
    assert not (outside / "browser_state.json").exists()
    await bh.close()


@pytest.mark.anyio
async def test_browser_real_native_helpers_tabs_and_seat_isolation(tmp_path: Path):
    srv, port = _start_local_server()
    url = f"http://127.0.0.1:{port}/"
    ws = tmp_path / "ws"
    ws.mkdir()
    bh = BrowserHandler(ws, allow_local_preview=True, session_id="sess_live")
    try:
        nav_a = await bh.navigate(url, seat_id="seat_a")
        assert nav_a["status"] == 200
        assert nav_a["title"] == "Test Lab"

        # Seat B has its own isolated context & tab (not Seat A's URL)
        tabs_b0 = await bh.list_tabs(seat_id="seat_b")
        assert len(tabs_b0["tabs"]) == 1
        assert tabs_b0["tabs"][0]["url"] in ("about:blank", "")

        # Native helpers on Seat A: select_option, hover, click, wait_for, scroll, press_key
        sel_res = await bh.select_option("#sel", value="b", seat_id="seat_a")
        assert sel_res["status"] == "selected"
        assert sel_res["selected"] == ["b"]

        hov_res = await bh.hover("#btn", seat_id="seat_a")
        assert hov_res["status"] == "hovered"

        await bh.click("#btn", seat_id="seat_a")
        w_res = await bh.wait_for(text="clicked:b", timeout_ms=4000, seat_id="seat_a")
        assert w_res["status"] == "ready"

        sc_res = await bh.scroll(direction="down", amount=500, seat_id="seat_a")
        assert sc_res["status"] == "scrolled"
        assert sc_res["scrollTop"] > 0

        await bh.type("#q", "hello", seat_id="seat_a")
        pk_res = await bh.press_key("Enter", selector="#q", seat_id="seat_a")
        assert pk_res["status"] == "pressed"

        # History navigation: click link -> go_back -> go_forward -> reload
        await bh.click("#next", seat_id="seat_a")
        await bh.wait_for(text="Second Page", timeout_ms=4000, seat_id="seat_a")
        back_res = await bh.go_back(seat_id="seat_a")
        assert back_res["title"] == "Test Lab"
        fwd_res = await bh.go_forward(seat_id="seat_a")
        assert fwd_res["title"] == "Page Two"
        rel_res = await bh.reload(seat_id="seat_a")
        assert rel_res["title"] == "Page Two"

        # Multi-tab on Seat A
        nt = await bh.new_tab(url=url, seat_id="seat_a")
        assert nt["status"] == "opened"
        assert nt["title"] == "Test Lab"
        tab2 = nt["tab_id"]
        lt = await bh.list_tabs(seat_id="seat_a")
        assert len(lt["tabs"]) == 2
        assert lt["active_tab_id"] == tab2

        sw = await bh.switch_tab("tab_1", seat_id="seat_a")
        assert sw["status"] == "switched"
        assert sw["title"] == "Page Two"

        cl = await bh.close_tab(tab2, seat_id="seat_a")
        assert cl["status"] == "closed"
        lt_after = await bh.list_tabs(seat_id="seat_a")
        assert len(lt_after["tabs"]) == 1

        # Verify Seat B context is still clean (localStorage empty / untouched)
        ls_b = await bh.evaluate("localStorage.getItem('k')", seat_id="seat_b")
        assert ls_b.get("result") is None
    finally:
        await bh.close()
        srv.shutdown()


def test_browser_client_sdk_methods_registered():
    for method in (
        "scroll", "press_key", "select_option", "hover", "wait_for",
        "go_back", "go_forward", "reload",
        "new_tab", "list_tabs", "switch_tab", "close_tab",
        "request_human",
    ):
        assert callable(getattr(BrowserClient, method, None)), f"Missing BrowserClient.{method}"


def test_browser_profile_rest_endpoints(tmp_path: Path):
    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    mgr = CouncilManager(workspaces_dir=workspaces)
    with patch.object(main_mod, "WORKSPACES_DIR", workspaces), \
         patch.object(main_mod, "get_council_manager", return_value=mgr):
        client = TestClient(main_mod.app)
        r = client.post("/api/sessions", json={
            "title": "Browser API Test",
            "objective": "Verify browser profile endpoints",
            "lifecycle_mode": "mission",
            "seats": [{"id": "s1", "display_name": "S1", "provider": "mock", "model_id": "m1", "role_brief": "Browse."}],
        })
        assert r.status_code in (200, 201), r.text
        sid = r.json()["session_id"]

        st = client.get(f"/api/sessions/{sid}/browser/status")
        assert st.status_code == 200, st.text
        assert st.json()["has_profile"] is False

        # Cancel is idempotent when no window is open
        cancel = client.post(f"/api/sessions/{sid}/browser/handoff/cancel")
        assert cancel.status_code == 200
        # Save errors cleanly when no handoff browser is open
        save = client.post(f"/api/sessions/{sid}/browser/handoff/save")
        assert save.status_code == 400
        # Clear profile is idempotent
        clr = client.delete(f"/api/sessions/{sid}/browser/profile")
        assert clr.status_code == 200
        assert clr.json()["status"] == "cleared"
        # Invalid session ID rejected
        assert client.get("/api/sessions/bad..id/browser/status").status_code == 400

        asyncio.run(mgr.shutdown_all())
