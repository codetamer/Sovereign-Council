"""
Tests for Council Bridge SDK typed client.
"""

import asyncio
import pytest
from pathlib import Path

from orchestrator.ipc_broker import IPCBroker
from bridge_sdk.council_bridge import CouncilBridge, BridgeError


@pytest.mark.anyio
async def test_bridge_sdk_all_interfaces(temp_workspace):
    broker = IPCBroker("sess_sdk_test", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_1", session_id="sess_sdk_test")

    # 1. Search
    search_res = await asyncio.to_thread(bridge.search, "distributed consensus algorithms", num_results=3)
    assert len(search_res) == 3
    assert "title" in search_res[0]
    assert "url" in search_res[0]

    # Callable search client
    search_call_res = await asyncio.to_thread(bridge.search, "paxos vs raft")
    assert len(search_call_res) >= 1

    # 2. Fetch
    fetch_res = await asyncio.to_thread(bridge.fetch, "https://example.com")
    assert "status_code" in fetch_res
    assert "text" in fetch_res

    # 3. Papers
    papers_search = await asyncio.to_thread(bridge.papers.search, "reinforcement learning from human feedback", limit=2)
    assert len(papers_search) == 2

    paper_dl = await asyncio.to_thread(bridge.papers.download, "2401.99999", dest_filename="rlhf_survey.pdf")
    assert paper_dl["status"] in ("downloaded", "created_artifact", "already_exists")
    assert Path(paper_dl["path"]).exists()

    paper_meta = await asyncio.to_thread(bridge.papers.get_metadata, "2401.99999")
    assert "title" in paper_meta

    # 4. Browser
    nav_res = await asyncio.to_thread(bridge.browser.navigate, "http://localhost:8080")
    assert nav_res["url"] == "http://localhost:8080"

    a11y_tree = await asyncio.to_thread(bridge.browser.accessibility_tree)
    assert "role" in a11y_tree

    screenshot_res = await asyncio.to_thread(bridge.browser.screenshot, "web_snap.png")
    assert Path(screenshot_res["path"]).exists()

    click_res = await asyncio.to_thread(bridge.browser.click, "button#submit")
    assert "status" in click_res

    type_res = await asyncio.to_thread(bridge.browser.type, "input#query", "test prompt")
    assert "status" in type_res

    # 5. Market
    ohlcv = await asyncio.to_thread(bridge.market.get_ohlcv, "BTC/USD", timeframe="1h", limit=10)
    assert len(ohlcv) == 10
    assert "open" in ohlcv[0]
    assert "close" in ohlcv[0]

    orderbook = await asyncio.to_thread(bridge.market.get_orderbook, "BTC/USD", depth=5)
    assert len(orderbook["bids"]) == 5
    assert len(orderbook["asks"]) == 5

    macro = await asyncio.to_thread(bridge.market.get_macro_calendar)
    assert len(macro) >= 2

    tickers = await asyncio.to_thread(bridge.market.get_tickers)
    assert len(tickers) >= 5

    order = await asyncio.to_thread(bridge.market.place_order, "BTC/USD", "buy", 0.02, mode="paper")
    assert order["status"] == "FILLED"

    positions = await asyncio.to_thread(bridge.market.get_positions)
    assert "BTC/USD" in positions["positions"]

    balance = await asyncio.to_thread(bridge.market.get_balance)
    assert "cash_usd" in balance
    assert "total_equity_usd" in balance

    # Cancel order
    cancel_res = await asyncio.to_thread(bridge.market.cancel_order, order["order_id"])
    assert cancel_res["status"] in ("ALREADY_FILLED", "CANCELLED")

    # 6. Async variants across all interfaces
    async_search_res = await bridge.search.async_search("zero knowledge proofs", num_results=2)
    assert len(async_search_res) == 2

    async_fetch_res = await bridge.fetch.async_fetch("https://example.org")
    assert "title" in async_fetch_res

    async_meta = await bridge.papers.async_get_metadata("2401.99999")
    assert "title" in async_meta

    async_click_res = await bridge.browser.async_click("button#nav")
    assert "status" in async_click_res

    async_type_res = await bridge.browser.async_type("input#text", "hello world")
    assert "status" in async_type_res

    async_ohlcv = await bridge.market.async_get_ohlcv("ETH/USD", limit=5)
    assert len(async_ohlcv) == 5

    async_book = await bridge.market.async_get_orderbook("ETH/USD", depth=3)
    assert len(async_book["bids"]) == 3

    async_cal = await bridge.market.async_get_macro_calendar()
    assert len(async_cal) >= 2

    async_ticks = await bridge.market.async_get_tickers()
    assert len(async_ticks) >= 5

    async_pos = await bridge.market.async_get_positions()
    assert "positions" in async_pos

    async_bal = await bridge.market.async_get_balance()
    assert "total_equity_usd" in async_bal

    async_ord = await bridge.market.async_place_order("ETH/USD", "buy", 0.05, mode="paper")
    assert async_ord["status"] == "FILLED"

    async_cancel = await bridge.market.async_cancel_order(async_ord["order_id"])
    assert async_cancel["status"] in ("ALREADY_FILLED", "CANCELLED")

    await broker.close()


def test_bridge_error_handling_when_socket_missing():
    bridge = CouncilBridge(socket_path="/tmp/non_existent_council_12345.sock")
    with pytest.raises(BridgeError) as exc_info:
        bridge.search("test query")
    assert "not found" in str(exc_info.value) or "refused" in str(exc_info.value)


@pytest.mark.anyio
async def test_security_boundary_enforcement(temp_workspace):
    broker = IPCBroker("sess_sec_test", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_sec")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_sec", session_id="sess_sec_test")

    # 1. Path traversal in paper download prevented
    paper_res = await bridge.papers.async_download("2401.12345", dest_filename="../../escape.pdf")
    assert "escape.pdf" in paper_res["path"]
    assert str(Path(paper_res["path"]).resolve()).startswith(str((temp_workspace / "shared" / "papers").resolve()))

    # 2. Path traversal in browser screenshot prevented
    snap_res = await bridge.browser.async_screenshot(path="../../escape.png")
    assert str(Path(snap_res["path"]).resolve()).startswith(str(temp_workspace.resolve()))

    # 3. High-risk command blocked by Execution Risk Firewall
    with pytest.raises(BridgeError) as exc_info:
        await bridge.preview.async_start("rm -rf /")
    assert exc_info.value.firewall_decision == "BLOCKED"
    assert "high-risk" in str(exc_info.value)

    with pytest.raises(BridgeError) as exc_info:
        await bridge.preview.async_start("sudo rm -f something")
    assert exc_info.value.firewall_decision == "BLOCKED"

    # 4. Negative quantity and negative price blocked
    with pytest.raises(BridgeError) as exc_info:
        await bridge.market.async_place_order("BTC/USD", "buy", -1.0)
    assert exc_info.value.firewall_decision == "BLOCKED"

    with pytest.raises(BridgeError) as exc_info:
        await bridge.market.async_place_order("BTC/USD", "buy", 0.01, price=-50.0)
    assert exc_info.value.firewall_decision == "BLOCKED"

    await broker.close()
