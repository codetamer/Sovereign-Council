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
