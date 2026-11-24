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

    # 6. Async variants
    async_search_res = await bridge.search.async_search("zero knowledge proofs", num_results=2)
    assert len(async_search_res) == 2

    async_fetch_res = await bridge.fetch.async_fetch("https://example.org")
    assert "title" in async_fetch_res

    await broker.close()


def test_bridge_error_handling_when_socket_missing():
    bridge = CouncilBridge(socket_path="/tmp/non_existent_council_12345.sock")
    with pytest.raises(BridgeError) as exc_info:
        bridge.search("test query")
    assert "not found" in str(exc_info.value) or "refused" in str(exc_info.value)
