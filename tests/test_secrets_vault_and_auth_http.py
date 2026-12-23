"""Tests for Host-Side Secrets Vault, Firewall-gated authenticated HTTP, honest Search errors, and Browser PDF/viewport extras."""

from __future__ import annotations

import asyncio
import http.server
import json
import stat
import threading
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from starlette.testclient import TestClient

from bridge_sdk.council_bridge import BrowserClient, FetchClient
from orchestrator.ipc_broker import (
    BrowserHandler,
    ExecutionRiskFirewall,
    FetchHandler,
    FirewallDecision,
    SearchHandler,
)
import orchestrator.main as main_mod
from orchestrator.manager import CouncilManager
from orchestrator.secrets_vault import SecretsVault, domain_matches


def test_secrets_vault_scoping_0600_and_redaction(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    vault = SecretsVault(ws)

    meta = vault.set_secret(
        name="GUMROAD_TOKEN",
        value="tok_super_secret_12345",
        allowed_domains=["api.gumroad.com", "*.example.com"],
        allowed_methods=["GET", "POST"],
        injection="header_bearer",
        write_policy="approve",
        allowed_seats=["seat_auditor"],
    )
    assert "value" not in meta
    assert meta["value_length"] == len("tok_super_secret_12345")
    assert stat.S_IMODE(vault.vault_path.stat().st_mode) == 0o600

    listed = vault.list_secrets()
    assert len(listed) == 1
    assert "tok_super_secret_12345" not in json.dumps(listed)

    # Exact & wildcard domain checks (no suffix spoofing)
    assert domain_matches("api.gumroad.com", ["api.gumroad.com"]) is True
    assert domain_matches("evilapi.gumroad.com", ["api.gumroad.com"]) is False
    assert domain_matches("sub.example.com", ["*.example.com"]) is True
    assert domain_matches("example.com", ["*.example.com"]) is False

    # Access scoping checks
    ok, err, entry = vault.check_access("GUMROAD_TOKEN", "https://api.gumroad.com/v2/sales", "GET", seat_id="seat_auditor")
    assert ok and err is None and entry is not None

    ok_bad_seat, err_seat, _ = vault.check_access("GUMROAD_TOKEN", "https://api.gumroad.com/v2/sales", "GET", seat_id="seat_builder")
    assert not ok_bad_seat and "restricted" in err_seat.lower()

    ok_bad_host, err_host, _ = vault.check_access("GUMROAD_TOKEN", "https://evil.com/steal", "GET", seat_id="seat_auditor")
    assert not ok_bad_host and "not permitted" in err_host.lower()

    ok_bad_method, err_m, _ = vault.check_access("GUMROAD_TOKEN", "https://api.gumroad.com/v2/sales", "DELETE", seat_id="seat_auditor")
    assert not ok_bad_method and "does not allow" in err_m.lower()

    # Injection modes (including case-insensitive header override!)
    h, p = vault.inject_credentials(entry, {"authorization": "Bearer spoofed"}, {})
    assert "authorization" not in h
    assert h["Authorization"] == "Bearer tok_super_secret_12345"
    assert vault.redact("leaked tok_super_secret_12345 here") == "leaked [REDACTED] here"

    # Symlink refusal
    ws2 = tmp_path / "ws2"
    ws2.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (ws2 / ".auth").symlink_to(outside)
    with pytest.raises(ValueError):
        SecretsVault(ws2).set_secret("X", "val123456", ["example.com"])


def test_firewall_gates_http_writes_and_vault_secrets(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    vault = SecretsVault(ws)
    vault.set_secret("GR_APPROVE", "sec_approve_999", ["api.gumroad.com"], allowed_methods=["GET", "POST"], write_policy="approve")
    vault.set_secret("GR_AUTO", "sec_auto_999", ["api.gumroad.com"], allowed_methods=["GET", "POST"], write_policy="allow")

    fw = ExecutionRiskFirewall()
    fw.secrets_vault = vault

    assert fw.evaluate("s1", "fetch", "list_secrets", {})[0] == FirewallDecision.ALLOWED
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://example.com", "method": "GET"})[0] == FirewallDecision.ALLOWED
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://example.com", "method": "POST"})[0] == FirewallDecision.PENDING_OBSERVER
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://api.gumroad.com/v2/sales", "method": "GET", "secret_ref": "GR_APPROVE"})[0] == FirewallDecision.ALLOWED
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://api.gumroad.com/v2/products", "method": "POST", "secret_ref": "GR_APPROVE"})[0] == FirewallDecision.PENDING_OBSERVER
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://api.gumroad.com/v2/products", "method": "POST", "secret_ref": "GR_AUTO"})[0] == FirewallDecision.ALLOWED
    assert fw.evaluate("s1", "fetch", "fetch", {"url": "https://evil.com/x", "method": "GET", "secret_ref": "GR_APPROVE"})[0] == FirewallDecision.BLOCKED


@pytest.mark.anyio
async def test_fetch_handler_injects_secret_no_redirect_and_redacts(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    vault = SecretsVault(ws)
    vault.set_secret("API_KEY", "supersecretvalue42", ["api.example.com"], allowed_methods=["POST"], write_policy="allow")

    captured = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = request.content.decode("utf-8")
        return httpx.Response(200, json={"ok": True, "echo": "supersecretvalue42"})

    transport = httpx.MockTransport(handler)
    fh = FetchHandler(client_factory=lambda: httpx.AsyncClient(transport=transport), secrets_vault=vault)

    # Disallow secret_ref + render_js
    refused = await fh.execute("https://api.example.com/v1", render_js=True, secret_ref="API_KEY")
    assert "cannot be combined" in refused["error"].lower()

    res = await fh.execute(
        "https://api.example.com/v1/items",
        method="POST",
        headers={"authorization": "Bearer spoofed", "Host": "evil.example"},
        json_body={"name": "ProposalForge"},
        secret_ref="API_KEY",
    )
    assert res["status_code"] == 200
    assert captured["method"] == "POST"
    assert captured["auth"] == "Bearer supersecretvalue42"
    assert "ProposalForge" in captured["body"]
    assert "supersecretvalue42" not in res["text"]
    assert "[REDACTED]" in res["text"]

    # query_param injection MUST redact secret from returned URL as well
    vault.set_secret(
        "QP_KEY",
        "qp_secret_token_789",
        ["api.example.com"],
        allowed_methods=["GET"],
        injection="query_param",
        param_name="access_token",
    )
    qp_res = await fh.execute("https://api.example.com/v1/sales", method="GET", secret_ref="QP_KEY")
    assert qp_res["status_code"] == 200
    assert "qp_secret_token_789" not in qp_res["url"]
    assert "[REDACTED]" in qp_res["url"]


@pytest.mark.anyio
async def test_search_handler_honest_error_and_vault_key(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    vault = SecretsVault(ws)
    sh = SearchHandler(secrets_vault=vault)

    # Unconfigured paid/unknown engine MUST NOT return docs.council.local fake fixtures
    res = await sh.execute("test query", engine="google")
    assert len(res) == 1
    assert res[0]["source"] == "error"
    assert "docs.council.local" not in json.dumps(res)

    # Explicit engine="simulated" still works for offline tests
    sim = await sh.execute("test query", engine="simulated", num_results=2)
    assert len(sim) == 2 and sim[0]["source"] == "simulated"

    # Reads BRAVE_API_KEY from Vault cleanly
    vault.set_secret("BRAVE_API_KEY", "brave_vault_key_abc", ["api.search.brave.com"], allowed_methods=["GET"])
    assert sh._get_api_key("BRAVE_API_KEY") == "brave_vault_key_abc"


@pytest.mark.anyio
async def test_browser_viewport_emulate_media_and_pdf(tmp_path: Path):
    class _H(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass
        def do_GET(self):
            body = b"<html><head><title>Print Proof</title></head><body><h1>ProposalForge PDF</h1></body></html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = http.server.HTTPServer(("127.0.0.1", 0), _H)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    ws = tmp_path / "ws"
    ws.mkdir()
    bh = BrowserHandler(ws, allow_local_preview=True, session_id="sess_pdf")
    try:
        nav = await bh.navigate(f"http://127.0.0.1:{port}/", seat_id="seat_1")
        assert nav["status"] == 200
        vp = await bh.set_viewport(800, 600, seat_id="seat_1")
        assert vp["status"] == "ok" and vp["width"] == 800 and vp["height"] == 600
        em = await bh.emulate_media("print", seat_id="seat_1")
        assert em["status"] == "ok" and em["media"] == "print"
        pdf_res = await bh.pdf("proofs/demo.pdf", format="A4", seat_id="seat_1")
        assert pdf_res["status"] == "ok"
        pdf_bytes = Path(pdf_res["path"]).read_bytes()
        assert pdf_bytes.startswith(b"%PDF-")
    finally:
        await bh.close()
        srv.shutdown()


def test_secrets_vault_rest_api_and_sdk_methods(tmp_path: Path):
    for m in ("request", "list_secrets"):
        assert callable(getattr(FetchClient, m, None))
    for m in ("set_viewport", "emulate_media", "pdf"):
        assert callable(getattr(BrowserClient, m, None))

    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    mgr = CouncilManager(workspaces_dir=workspaces)
    with patch.object(main_mod, "WORKSPACES_DIR", workspaces), \
         patch.object(main_mod, "get_council_manager", return_value=mgr):
        client = TestClient(main_mod.app)
        r = client.post("/api/sessions", json={
            "title": "Vault API Test",
            "objective": "Verify Vault endpoints",
            "lifecycle_mode": "mission",
            "seats": [{"id": "s1", "display_name": "S1", "provider": "mock", "model_id": "m1", "role_brief": "Test."}],
        })
        assert r.status_code in (200, 201), r.text
        sid = r.json()["session_id"]

        bad = client.post(f"/api/sessions/{sid}/secrets", json={"name": "BAD", "value": "x", "allowed_domains": []})
        assert bad.status_code == 400

        saved = client.post(f"/api/sessions/{sid}/secrets", json={
            "name": "GUMROAD_TOKEN",
            "value": "gr_secret_value_xyz",
            "allowed_domains": ["api.gumroad.com"],
            "allowed_methods": ["GET", "POST"],
            "write_policy": "approve",
        })
        assert saved.status_code == 200, saved.text
        assert "gr_secret_value_xyz" not in saved.text

        listed = client.get(f"/api/sessions/{sid}/secrets")
        assert listed.status_code == 200
        assert len(listed.json()["secrets"]) == 1
        assert "gr_secret_value_xyz" not in listed.text

        deleted = client.delete(f"/api/sessions/{sid}/secrets/GUMROAD_TOKEN")
        assert deleted.status_code == 200
        assert client.get(f"/api/sessions/{sid}/secrets").json()["secrets"] == []

        asyncio.run(mgr.shutdown_all())
