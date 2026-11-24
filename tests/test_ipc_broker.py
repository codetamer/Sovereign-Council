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

    # 4. PENDING_OBSERVER -> APPROVED
    async def approve_pending():
        while True:
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.approve_action(pending[0]["request_id"], note="Approved by human")
                break
            await asyncio.sleep(0.02)

    asyncio.create_task(approve_pending())
    live_approved = await asyncio.to_thread(
        bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
    )
    assert live_approved["status"] == "FILLED"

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
async def test_preview_manager(temp_workspace):
    broker = IPCBroker("sess_preview", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_1", session_id="sess_preview")

    status = await bridge.preview.async_status()
    assert status["running"] is False

    start_res = await bridge.preview.async_start("python3 -m http.server 8991", port=8991)
    assert start_res["status"] == "RUNNING"
    assert start_res["port"] == 8991

    status_running = await bridge.preview.async_status()
    assert status_running["running"] is True

    stop_res = await bridge.preview.async_stop()
    assert stop_res["status"] == "STOPPED"

    status_stopped = await bridge.preview.async_status()
    assert status_stopped["running"] is False

    await broker.close()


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

    def background_observer_approver():
        # Simulate an external thread (e.g. FastAPI / Web UI worker) approving after 50ms
        for _ in range(100):
            pending = broker.firewall.list_pending_actions()
            if pending:
                broker.firewall.approve_action(pending[0]["request_id"], note="Approved from background thread")
                return
            pytime.sleep(0.01)

    th = threading.Thread(target=background_observer_approver, daemon=True)
    th.start()

    res = await asyncio.to_thread(
        bridge.market.place_order, "BTC/USD", "buy", 0.01, mode="live"
    )
    assert res["status"] == "FILLED"
    th.join(timeout=2.0)

    await broker.close()

