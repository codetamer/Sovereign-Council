"""
Tests for Host IPC Broker and Execution Risk Firewall.
"""

import asyncio
import sqlite3
import pytest
from pathlib import Path

from orchestrator.ipc_broker import (
    IPCBroker,
    ExecutionRiskFirewall,
    FirewallDecision,
    SearchHandler,
    FetchHandler,
    PapersHandler,
    BrowserHandler,
    MarketHandler,
    PreviewHandler,
)
from bridge_sdk.council_bridge import CouncilBridge, BridgeError


@pytest.mark.anyio
async def test_ipc_broker_lifecycle(temp_workspace):
    broker = IPCBroker("sess_test_1", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    assert Path(sock_path).exists()
    assert sock_path.endswith("seat_seat_1.sock")

    await broker.close()
    assert not Path(sock_path).exists()


@pytest.mark.anyio
async def test_firewall_decisions_and_state_machine(temp_workspace):
    broker = IPCBroker("sess_test_2", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_1", session_id="sess_test_2")

    # 1. ALLOWED: Paper trading order
    paper_order = await asyncio.to_thread(
        bridge.market.place_order, "BTC/USD", "buy", 0.05, mode="paper"
    )
    assert paper_order["status"] == "FILLED"
    assert paper_order["mode"] == "paper"

    # 2. BLOCKED: Disallowed symbol
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "UNLISTED_TOKEN", "buy", 1.0, mode="paper"
        )
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "not in allowed symbols" in str(exc_info.value)

    # 3. BLOCKED: Max position size exceeded
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 2.0, price=65000.0, mode="paper"
        )
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "exceeds max position limit" in str(exc_info.value)

    # 4a. PENDING_OBSERVER -> APPROVED without live broker adapter is honestly rejected
    async def approve_pending():
        while True:
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.approve_action(pending[0]["request_id"], note="Approved by human")
                break
            await asyncio.sleep(0.02)

    asyncio.create_task(approve_pending())
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
        )
    assert "no live broker adapter" in str(exc_info.value).lower()

    # 4b. PENDING_OBSERVER -> APPROVED with stub live broker adapter executes through adapter
    adapter_calls = []

    class _StubLiveBrokerAdapter:
        def place_order(self, *, symbol, side, quantity, price, order_type, seat_id):
            adapter_calls.append({
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "price": price,
                "order_type": order_type,
                "seat_id": seat_id,
            })
            return {
                "order_id": "live_stub_1",
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "status": "FILLED",
                "mode": "live",
            }

    broker.market_handler._live_broker_adapter = _StubLiveBrokerAdapter()
    try:
        asyncio.create_task(approve_pending())
        live_approved = await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
        )
        assert live_approved["status"] == "FILLED"
        assert live_approved["mode"] == "live"
        assert live_approved["order_id"] == "live_stub_1"
        assert len(adapter_calls) == 1
        assert adapter_calls[0]["symbol"] == "BTC/USD"
        assert adapter_calls[0]["seat_id"] == "seat_1"
    finally:
        broker.market_handler._live_broker_adapter = None

    # 5. PENDING_OBSERVER -> REJECTED
    async def reject_pending():
        while True:
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.reject_action(pending[0]["request_id"], reason="Market volatility")
                break
            await asyncio.sleep(0.02)

    asyncio.create_task(reject_pending())
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "ETH/USD", "buy", 0.1, mode="live"
        )
    assert exc_info.value.firewall_decision == "REJECTED"
    assert "Market volatility" in str(exc_info.value)

    await broker.close()


@pytest.mark.anyio
async def test_seat_spoofing_prevention(temp_workspace):
    broker = IPCBroker("sess_test_spoof", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")

    # Client claims to be seat_2 on seat_1's socket
    spoof_bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_2", session_id="sess_test_spoof")

    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(spoof_bridge.search, "quantum computing")

    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "Seat spoofing blocked" in str(exc_info.value)

    await broker.close()


@pytest.mark.anyio
async def test_ipc_audit_log_persisted_to_wal(temp_workspace):
    broker = IPCBroker("sess_audit", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_1", session_id="sess_audit")

    # Run actions
    await asyncio.to_thread(bridge.search, "adversarial robustness", num_results=2)
    await asyncio.to_thread(bridge.market.get_ohlcv, "SPY", limit=5)
    await asyncio.to_thread(bridge.market.place_order, "SPY", "buy", 1.0, mode="paper")

    # Verify SQLite rows
    db_file = temp_workspace / "council.db"
    conn = sqlite3.connect(str(db_file))
    cursor = conn.cursor()
    rows = cursor.execute("SELECT seat_id, bridge_module, action, firewall_decision FROM ipc_audit_log").fetchall()
    conn.close()

    assert len(rows) >= 3
    modules = [r[1] for r in rows]
    assert "search" in modules
    assert "market" in modules

    await broker.close()


@pytest.mark.anyio
async def test_preview_manager(temp_workspace, monkeypatch):
    import threading
    import time as pytime

    # (a) Default policy: preview start is gated behind PENDING_OBSERVER and requires Observer approval
    broker_gated = IPCBroker("sess_preview_gated", temp_workspace)
    sock_gated = await broker_gated.start_seat_socket("seat_1")
    bridge_gated = CouncilBridge(socket_path=sock_gated, seat_id="seat_1", session_id="sess_preview_gated")

    try:
        status = await bridge_gated.preview.async_status()
        assert status["running"] is False

        observed_pending = []

        def background_observer_approver():
            for _ in range(150):
                pending = broker_gated.firewall.list_pending_actions()
                if pending:
                    observed_pending.extend(pending)
                    broker_gated.firewall.approve_action(
                        pending[0]["request_id"],
                        note="Approved preview by Observer thread",
                    )
                    return
                pytime.sleep(0.01)

        th = threading.Thread(target=background_observer_approver, daemon=True)
        th.start()

        start_res = await bridge_gated.preview.async_start(
            "python3 -m http.server 8991", port=8991
        )
        th.join(timeout=3.0)

        assert len(observed_pending) == 1
        assert observed_pending[0]["data"]["module"] == "preview"
        assert observed_pending[0]["data"]["action"] == "start"
        assert observed_pending[0]["seat_id"] == "seat_1"
        assert start_res["status"] == "RUNNING"
        assert start_res["port"] == 8991

        status_running = await bridge_gated.preview.async_status()
        assert status_running["running"] is True

        stop_res = await bridge_gated.preview.async_stop()
        assert stop_res["status"] == "STOPPED"

        status_stopped = await bridge_gated.preview.async_status()
        assert status_stopped["running"] is False
    finally:
        await broker_gated.close()

    # (b) Explicit policy override: direct start in sterile env with per-seat tracking
    monkeypatch.setenv("OPENAI_API_KEY", "sk-host-secret-must-not-leak")
    broker_direct = IPCBroker(
        "sess_preview_direct",
        temp_workspace,
        firewall_policy={"require_observer_approval_preview": False},
    )
    sock_s1 = await broker_direct.start_seat_socket("seat_1")
    sock_s2 = await broker_direct.start_seat_socket("seat_2")
    bridge_s1 = CouncilBridge(socket_path=sock_s1, seat_id="seat_1", session_id="sess_preview_direct")
    bridge_s2 = CouncilBridge(socket_path=sock_s2, seat_id="seat_2", session_id="sess_preview_direct")

    try:
        sterile_env = broker_direct.preview_handler._build_sterile_env("seat_1", 8992)
        assert "OPENAI_API_KEY" not in sterile_env
        assert sterile_env["PORT"] == "8992"
        assert sterile_env["HOME"] == str((temp_workspace / "private" / "seat_1").resolve())

        s1_start = await bridge_s1.preview.async_start(
            "python3 -m http.server 8992", port=8992
        )
        assert s1_start["status"] == "RUNNING"
        assert s1_start["seat_id"] == "seat_1"
        assert s1_start["port"] == 8992

        # Different seat can run its own preview on a distinct port concurrently
        s2_start = await bridge_s2.preview.async_start(
            "python3 -m http.server 8993", port=8993
        )
        assert s2_start["status"] == "RUNNING"
        assert s2_start["seat_id"] == "seat_2"
        assert s2_start["port"] == 8993

        # Port collision with another active seat is rejected
        s2_collide = await bridge_s2.preview.async_start(
            "python3 -m http.server 8992", port=8992
        )
        assert s2_collide["status"] == "ERROR"
        assert "already in use by seat 'seat_1'" in s2_collide["error"]

        # Stopping seat_1 leaves seat_2 running independently
        s1_stop = await bridge_s1.preview.async_stop()
        assert s1_stop["status"] == "STOPPED"
        assert (await bridge_s1.preview.async_status())["running"] is False
        assert (await bridge_s2.preview.async_status())["running"] is True
    finally:
        await broker_direct.close()


@pytest.mark.anyio
async def test_dynamic_socket_lifecycle(temp_workspace):
    broker = IPCBroker("sess_dynamic", temp_workspace)

    # 1. Dynamically register seat_alpha
    sock_alpha = await broker.register_seat_socket("sess_dynamic", "seat_alpha")
    assert Path(sock_alpha).exists()
    assert sock_alpha.endswith("seat_seat_alpha.sock")

    # Bridge communication via dynamic socket
    bridge_a = CouncilBridge(socket_path=sock_alpha, seat_id="seat_alpha", session_id="sess_dynamic")
    search_res = await asyncio.to_thread(bridge_a.search, "neural networks", num_results=2)
    assert len(search_res) == 2

    # 2. Hot-add seat_beta dynamically while broker is active
    sock_beta = await broker.register_seat_socket("sess_dynamic", "seat_beta")
    assert Path(sock_beta).exists()
    assert sock_beta.endswith("seat_seat_beta.sock")

    bridge_b = CouncilBridge(socket_path=sock_beta, seat_id="seat_beta", session_id="sess_dynamic")
    tickers = await asyncio.to_thread(bridge_b.market.get_tickers)
    assert len(tickers) > 0

    # 3. Unregister seat_alpha safely
    unreg_ok = await broker.unregister_seat_socket("sess_dynamic", "seat_alpha")
    assert unreg_ok is True
    assert not Path(sock_alpha).exists()

    # Subsequent connections to seat_alpha fail
    with pytest.raises(Exception):
        await asyncio.to_thread(bridge_a.search, "should fail")

    # seat_beta continues running unaffected
    tickers_b2 = await asyncio.to_thread(bridge_b.market.get_tickers)
    assert len(tickers_b2) > 0

    # Unregister already removed seat returns False
    assert await broker.unregister_seat_socket("sess_dynamic", "seat_alpha") is False

    # 4. Concurrency safety: fan-out registration and unregistration
    seats = [f"seat_dyn_{i}" for i in range(5)]
    sock_paths = await asyncio.gather(*(broker.register_seat_socket("sess_dynamic", s) for s in seats))
    for sp in sock_paths:
        assert Path(sp).exists()

    unreg_results = await asyncio.gather(*(broker.unregister_seat_socket("sess_dynamic", s) for s in seats))
    assert all(unreg_results)
    for sp in sock_paths:
        assert not Path(sp).exists()

    await broker.close()


@pytest.mark.anyio
async def test_unregister_cancels_pending_firewall_requests(temp_workspace):
    broker = IPCBroker("sess_pend_cancel", temp_workspace)
    sock_path = await broker.register_seat_socket("sess_pend_cancel", "seat_pend")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_pend", session_id="sess_pend_cancel")

    order_error: list = []

    async def execute_live_order():
        try:
            await asyncio.to_thread(
                bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
            )
        except Exception as e:
            order_error.append(e)

    task = asyncio.create_task(execute_live_order())

    # Wait until action is registered in pending
    for _ in range(50):
        if broker.firewall.list_pending_actions():
            break
        await asyncio.sleep(0.01)

    assert len(broker.firewall.list_pending_actions()) == 1

    # Unregister the seat while action is pending
    await broker.unregister_seat_socket("sess_pend_cancel", "seat_pend")
    await task

    # Assert pending action was cleaned up and client received rejection/error
    assert len(broker.firewall.list_pending_actions()) == 0
    assert len(order_error) == 1
    assert isinstance(order_error[0], (BridgeError, Exception))
    assert not Path(sock_path).exists()

    await broker.close()


@pytest.mark.anyio
async def test_firewall_reference_price_and_mode_validation(temp_workspace):
    broker = IPCBroker("sess_ref_price", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_rf")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_rf", session_id="sess_ref_price")

    # 1. Market order for 1.0 BTC without explicit price trips $10,000 limit via reference price ($65,000)
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 1.0, mode="paper"
        )
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "exceeds max position limit" in str(exc_info.value)

    # 2. Invalid order mode blocked
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="invalid_mode"
        )
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "Invalid order mode" in str(exc_info.value)

    # 3. Unknown market action blocked
    with pytest.raises(BridgeError) as exc_info:
        await bridge.async_send_request("market", "withdraw_all", {})
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "Unknown market action" in str(exc_info.value)

    # 4. Unknown preview action blocked
    with pytest.raises(BridgeError) as exc_info:
        await bridge.async_send_request("preview", "restart", {})
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "Unknown preview action" in str(exc_info.value)

    await broker.close()


@pytest.mark.anyio
async def test_cross_thread_observer_approval(temp_workspace):
    import threading
    import time as pytime

    broker = IPCBroker("sess_cross_thread", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_ct")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_ct", session_id="sess_cross_thread")

    class _StubLiveBrokerAdapter:
        def place_order(self, *, symbol, side, quantity, price, order_type, seat_id):
            return {
                "order_id": "live_ct_1",
                "symbol": symbol,
                "side": side,
                "quantity": quantity,
                "status": "FILLED",
                "mode": "live",
            }

    def background_observer_approver():
        # Simulate an external thread (e.g. FastAPI / Web UI worker) approving after 50ms
        for _ in range(100):
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.approve_action(pending[0]["request_id"], note="Approved from background thread")
                return
            pytime.sleep(0.01)

    # Without a live broker adapter, approved live order is honestly rejected
    th_no_adapter = threading.Thread(target=background_observer_approver, daemon=True)
    th_no_adapter.start()
    with pytest.raises(BridgeError) as exc_info:
        await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
        )
    assert "no live broker adapter" in str(exc_info.value).lower()
    th_no_adapter.join(timeout=2.0)

    # With a live broker adapter attached, cross-thread approval fills via adapter
    broker.market_handler._live_broker_adapter = _StubLiveBrokerAdapter()
    th = threading.Thread(target=background_observer_approver, daemon=True)
    th.start()

    try:
        res = await asyncio.to_thread(
            bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
        )
        assert res["status"] == "FILLED"
        assert res["order_id"] == "live_ct_1"
    finally:
        broker.market_handler._live_broker_adapter = None
        th.join(timeout=2.0)

    await broker.close()


@pytest.mark.anyio
async def test_zero_key_search_meta_and_dedup():
    import httpx
    from orchestrator.ipc_broker import SearchHandler

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "news.google.com":
            rss = """<?xml version="1.0" encoding="UTF-8"?>
            <rss><channel>
              <item>
                <title>Byzantine Fault Tolerance &amp; AI Governance</title>
                <link>https://example.org/bft-news?utm_source=gn</link>
                <description>&lt;a href="#"&gt;Coverage&lt;/a&gt; on modern consensus.</description>
                <pubDate>Tue, 16 Dec 2026 10:00:00 GMT</pubDate>
              </item>
            </channel></rss>"""
            return httpx.Response(200, text=rss)
        if host == "en.wikipedia.org":
            return httpx.Response(200, json={
                "query": {"search": [{"title": "Byzantine fault", "snippet": "A <b>fault</b> in distributed systems."}]}
            })
        if host == "api.duckduckgo.com":
            return httpx.Response(200, json={
                "Heading": "Distributed Consensus",
                "AbstractText": "Consensus requires agreement among distributed processes.",
                "AbstractURL": "https://example.org/bft-news/",  # duplicate of google_news after normalization!
                "RelatedTopics": [{"FirstURL": "https://duckduckgo.com/Paxos", "Text": "Paxos - family of protocols"}]
            })
        if host == "hn.algolia.com":
            return httpx.Response(200, json={
                "hits": [{"title": "Show HN: Raft Lab", "objectID": "42", "url": "https://raft.github.io/", "points": 120, "num_comments": 15}]
            })
        if host == "api.github.com":
            return httpx.Response(200, json={
                "items": [{"full_name": "etcd-io/raft", "html_url": "https://github.com/etcd-io/raft", "description": "Go Raft library", "stargazers_count": 3500, "language": "Go"}]
            })
        if host == "api.stackexchange.com":
            return httpx.Response(200, json={
                "items": [{"title": "How does Raft elect leaders?", "link": "https://stackoverflow.com/q/1", "score": 45, "answer_count": 3, "tags": ["raft"]}]
            })
        if host == "api.openalex.org":
            return httpx.Response(200, json={
                "results": [{
                    "title": "In Search of an Understandable Consensus Algorithm",
                    "primary_location": {"landing_page_url": "https://raft.github.io/raft.pdf"},
                    "abstract_inverted_index": {"Raft": [0], "is": [1], "clear": [2]},
                    "publication_year": 2014,
                    "cited_by_count": 4000,
                }]
            })
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    search_h = SearchHandler(client_factory=lambda: httpx.AsyncClient(transport=transport))
    results = await search_h.execute("consensus algorithm", num_results=10, engine="auto")

    sources = [r["source"] for r in results]
    assert "simulated" not in sources
    assert "google_news" in sources
    assert "wikipedia" in sources
    assert "hackernews" in sources
    assert "github" in sources
    # Verify deduplication dropped the duplicate https://example.org/bft-news/
    bft_urls = [r["url"] for r in results if "bft-news" in r["url"]]
    assert len(bft_urls) == 1
    # Verify query-intent routing prioritized OpenAlex on academic keyword "algorithm"
    assert results[0]["source"] == "openalex"
    assert any(r["title"] == "Byzantine Fault Tolerance & AI Governance" for r in results)


@pytest.mark.anyio
async def test_fetch_handler_markdown_json_and_scheme_guard():
    import httpx
    from orchestrator.ipc_broker import FetchHandler

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/doc":
            html_body = """<html><head><title>Spec &amp; Notes</title></head><body>
            <nav>Menu skip</nav>
            <article><h1>Protocol Spec</h1><p>Line &amp; <code>inline()</code>.</p>
            <pre><code>def ok():\n    return True</code></pre>
            <ul><li>First item</li></ul></article></body></html>"""
            return httpx.Response(200, text=html_body, headers={"content-type": "text/html"})
        return httpx.Response(200, json={"status": "live", "count": 3}, headers={"content-type": "application/json"})

    transport = httpx.MockTransport(handler)
    fetch_h = FetchHandler(client_factory=lambda: httpx.AsyncClient(transport=transport))

    blocked = await fetch_h.execute("file:///etc/passwd", force_live=True)
    assert blocked["status_code"] == 0
    assert "error" in blocked

    doc = await fetch_h.execute("https://spec.example.org/doc", force_live=True)
    assert doc["status_code"] == 200
    assert doc["title"] == "Spec & Notes"
    assert "# Protocol Spec" in doc["text"]
    assert "`inline()`" in doc["text"]
    assert "def ok():" in doc["text"]
    assert "- First item" in doc["text"]
    assert "Menu skip" not in doc["text"]

    js = await fetch_h.execute("https://spec.example.org/api.json", force_live=True)
    assert '"status": "live"' in js["text"]


@pytest.mark.anyio
async def test_papers_handler_multisource_and_s2_fallback(temp_workspace):
    import httpx
    from orchestrator.ipc_broker import PapersHandler

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "export.arxiv.org":
            atom = """<?xml version="1.0" encoding="UTF-8"?>
            <feed xmlns="http://www.w3.org/2005/Atom">
              <entry>
                <id>http://arxiv.org/abs/2401.00001v1</id>
                <published>2024-01-02T00:00:00Z</published>
                <title>ArXiv Council Dynamics</title>
                <summary>Formal multi-agent study.</summary>
                <author><name>Alice Smith</name></author>
              </entry>
            </feed>"""
            return httpx.Response(200, text=atom)
        if host == "api.openalex.org":
            return httpx.Response(200, json={
                "results": [{
                    "id": "https://openalex.org/W1",
                    "doi": "https://doi.org/10.1000/test",
                    "title": "OpenAlex Governance Paper",
                    "authorships": [{"author": {"display_name": "Bob Lee"}}],
                    "abstract_inverted_index": {"Decentralized": [0], "governance": [1], "works": [2]},
                    "publication_year": 2025,
                    "cited_by_count": 42,
                    "open_access": {"oa_url": "https://oa.example.org/paper.pdf"},
                }]
            })
        if host == "api.crossref.org":
            return httpx.Response(200, json={
                "message": {"items": [{
                    "DOI": "10.1000/cr",
                    "title": ["Crossref Verification Study"],
                    "author": [{"given": "Cara", "family": "Ng"}],
                    "issued": {"date-parts": [[2023]]},
                    "URL": "https://doi.org/10.1000/cr",
                }]}
            })
        if host == "api.semanticscholar.org":
            return httpx.Response(429, json={"message": "Too Many Requests"})
        if host == "eutils.ncbi.nlm.nih.gov":
            if "esearch" in request.url.path:
                return httpx.Response(200, json={"esearchresult": {"idlist": ["999"]}})
            return httpx.Response(200, json={
                "result": {"999": {"title": "PubMed Clinical Study", "authors": [{"name": "Ng C"}], "pubdate": "2024 Mar"}}
            })
        if request.url.path == "/valid.pdf":
            return httpx.Response(200, content=b"%PDF-1.4\n" + b"0" * 600, headers={"content-type": "application/pdf"})
        if request.url.path == "/not_a_pdf":
            return httpx.Response(200, text="<html>Error page</html>", headers={"content-type": "text/html"})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    papers_h = PapersHandler(temp_workspace / "papers", client_factory=lambda: httpx.AsyncClient(transport=transport))

    all_papers = await papers_h.search("governance", limit=6, source="all", force_live=True)
    sources = {p["source"] for p in all_papers}
    assert {"arxiv", "openalex", "crossref"}.issubset(sources)
    assert "Decentralized governance works" in next(p["abstract"] for p in all_papers if p["source"] == "openalex")

    # Semantic Scholar 429 automatically falls back to OpenAlex
    s2_fallback = await papers_h.search("governance", limit=2, source="semanticscholar", force_live=True)
    assert len(s2_fallback) == 1 and s2_fallback[0]["source"] == "openalex"

    pm = await papers_h.search("clinical", limit=2, source="pubmed", force_live=True)
    assert len(pm) == 1 and pm[0]["id"] == "PMID:999"

    bad_dl = await papers_h.download("https://oa.example.org/not_a_pdf", dest_filename="bad.pdf", force_live=True)
    assert bad_dl["status"] == "failed"

    good_dl = await papers_h.download("https://oa.example.org/valid.pdf", dest_filename="good.pdf", force_live=True)
    assert good_dl["status"] == "downloaded"
    assert Path(good_dl["path"]).is_file()


@pytest.mark.anyio
async def test_real_playwright_browser_and_render_js(temp_workspace):
    import threading
    from http.server import HTTPServer, BaseHTTPRequestHandler

    html_page = """<!doctype html>
    <html><head><title>Dynamic SPA Test</title></head>
    <body>
      <main id="app">Initial</main>
      <button id="act" onclick="document.getElementById('status').textContent='Clicked!'">Run Action</button>
      <p id="status">Idle</p>
      <script>
        document.getElementById('app').innerHTML = '<h1>JS Hydrated Heading</h1><p>Live DOM Content</p>';
      </script>
    </body></html>"""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(html_page.encode("utf-8"))

        def log_message(self, format, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    broker = IPCBroker("sess_pw", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_pw")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_pw", session_id="sess_pw")

    try:
        url = f"http://127.0.0.1:{port}/spa"

        # 1a. Fetch default allow_local_preview=False blocks loopback URLs
        blocked_loopback = await asyncio.to_thread(bridge.fetch.fetch, url, True, 50000, True)
        assert blocked_loopback["status_code"] == 0
        assert "error" in blocked_loopback

        # 1b. Fetch with render_js=True and allow_local_preview=True renders dynamic DOM via headless Chrome
        rendered = await asyncio.to_thread(
            bridge.fetch.fetch, url, True, 50000, True, allow_local_preview=True
        )
        assert rendered["status_code"] == 200
        assert rendered["rendered_with"] == "playwright"
        assert "JS Hydrated Heading" in rendered["text"]

        # 2. Direct BrowserClient automation
        nav = await asyncio.to_thread(bridge.browser.navigate, url)
        assert nav["engine"] == "playwright"
        assert nav["status"] == 200
        assert nav["title"] == "Dynamic SPA Test"

        blocked_nav = await asyncio.to_thread(bridge.browser.navigate, "file:///etc/passwd")
        assert blocked_nav["status"] == 0 and "error" in blocked_nav

        aria = await asyncio.to_thread(bridge.browser.accessibility_tree)
        assert aria["engine"] == "playwright"
        assert "JS Hydrated Heading" in aria["aria_snapshot"]
        assert any(el.get("id") == "act" for el in aria["interactive_elements"])

        click_res = await asyncio.to_thread(bridge.browser.click, "#act")
        assert click_res["status"] == "clicked"

        txt_res = await asyncio.to_thread(bridge.browser.get_text, "#status")
        assert txt_res["text"].strip() == "Clicked!"

        eval_res = await asyncio.to_thread(bridge.browser.evaluate, "() => document.title")
        assert eval_res["result"] == "Dynamic SPA Test"

        snap = await asyncio.to_thread(bridge.browser.screenshot, "real_spa.png")
        assert snap["engine"] == "playwright"
        assert snap["size_bytes"] > 1000
        assert Path(snap["path"]).is_file()
    finally:
        server.shutdown()
        server.server_close()
        await broker.close()


