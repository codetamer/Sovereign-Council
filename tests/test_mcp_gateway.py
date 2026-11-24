"""
Tests for MCP Gateway and Typed Python Stub Compiler.
"""

import sys
import json
import asyncio
import pytest
from pathlib import Path

from orchestrator.mcp_gateway import MCPGateway, MCPServerConfig, mcp_gateway
from orchestrator.ipc_broker import IPCBroker
from bridge_sdk.council_bridge import CouncilBridge


def test_mcp_stub_compilation(temp_workspace):
    gateway = MCPGateway()
    stubs_dir = temp_workspace / "bridge_stubs"

    tools = [
        {
            "name": "query_database",
            "description": "Execute a SQL query against the read-replica database.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sql": {"type": "string", "description": "The SQL query to run"},
                    "limit": {"type": "integer", "description": "Row limit"},
                    "timeout_sec": {"type": "number", "description": "Query timeout in seconds"},
                    "read_only": {"type": "boolean", "description": "Enforce read-only transaction"}
                },
                "required": ["sql"]
            }
        },
        {
            "name": "class",  # Python reserved keyword test
            "description": "Test reserved keyword sanitization.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "import": {"type": "string", "description": "Import keyword test"}
                }
            }
        }
    ]

    stub_path = gateway.compile_server_stubs("postgres", tools, stubs_dir)
    assert stub_path.exists()
    content = stub_path.read_text(encoding="utf-8")

    # Verify typed function generation
    assert "def query_database(sql: str, limit: Optional[int] = None, timeout_sec: Optional[float] = None, read_only: Optional[bool] = None) -> Any:" in content
    assert "def class_param(import_param: Optional[str] = None) -> Any:" in content
    assert "bridge.mcp.call_tool(_SERVER_NAME, \"query_database\", args)" in content
    assert "bridge.mcp.call_tool(_SERVER_NAME, \"class\", args)" in content

    # Verify that the generated stub is syntactically valid Python
    compile(content, str(stub_path), "exec")


@pytest.mark.anyio
async def test_mcp_stdio_e2e(temp_workspace):
    mock_server_script = temp_workspace / "mock_server.py"
    mock_server_script.write_text("""
import sys, json

def main():
    while True:
        line = sys.stdin.readline()
        if not line:
            break
        try:
            req = json.loads(line)
        except Exception:
            continue
        req_id = req.get("id")
        method = req.get("method")
        if method == "initialize":
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}}}
        elif method == "notifications/initialized":
            continue
        elif method == "tools/list":
            resp = {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [{
                        "name": "add",
                        "description": "Add two numbers",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "a": {"type": "number"},
                                "b": {"type": "number"}
                            },
                            "required": ["a", "b"]
                        }
                    }]
                }
            }
        elif method == "tools/call":
            args = req.get("params", {}).get("arguments", {})
            val = float(args.get("a", 0)) + float(args.get("b", 0))
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": str(val)}]}}
        else:
            resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "Method not found"}}
        sys.stdout.write(json.dumps(resp) + "\\n")
        sys.stdout.flush()

if __name__ == "__main__":
    main()
""", encoding="utf-8")

    broker = IPCBroker("sess_mcp_test", temp_workspace)
    sock_path = await broker.start_seat_socket("seat_1")
    bridge = CouncilBridge(socket_path=sock_path, seat_id="seat_1", session_id="sess_mcp_test")

    mcp_gateway.register_server({
        "name": "math_service",
        "transport": "stdio",
        "command": sys.executable,
        "args": ["-u", str(mock_server_script)]
    })

    # List tools
    tools = await asyncio.to_thread(bridge.mcp.list_tools, "math_service")
    assert len(tools) == 1
    assert tools[0]["name"] == "add"

    # Async list tools & servers
    async_tools = await bridge.mcp.async_list_tools("math_service")
    assert len(async_tools) == 1
    servers = await bridge.mcp.async_list_servers()
    assert "math_service" in servers

    # Call tool
    res = await asyncio.to_thread(bridge.mcp.call_tool, "math_service", "add", {"a": 25, "b": 17})
    assert float(res) == 42.0

    # Async call tool
    async_res = await bridge.mcp.async_call_tool("math_service", "add", {"a": 100, "b": 250})
    assert float(async_res) == 350.0

    # Concurrency test: multiple concurrent tool calls serialized cleanly over stdio transport
    tasks = [bridge.mcp.async_call_tool("math_service", "add", {"a": i, "b": 10}) for i in range(10)]
    results = await asyncio.gather(*tasks)
    assert [float(r) for r in results] == [float(i + 10) for i in range(10)]

    await broker.close()
    await mcp_gateway.close_all()


@pytest.mark.anyio
async def test_mcp_idle_server_reaping(temp_workspace):
    mock_server_script = temp_workspace / "mock_reap_server.py"
    mock_server_script.write_text("""
import sys, json

def main():
    while True:
        line = sys.stdin.readline()
        if not line:
            break
        try:
            req = json.loads(line)
        except Exception:
            continue
        req_id = req.get("id")
        method = req.get("method")
        if method == "initialize":
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}}}}
        elif method == "notifications/initialized":
            continue
        elif method == "tools/list":
            resp = {"jsonrpc": "2.0", "id": req_id, "result": {"tools": []}}
        else:
            resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "Method not found"}}
        sys.stdout.write(json.dumps(resp) + "\\n")
        sys.stdout.flush()

if __name__ == "__main__":
    main()
""", encoding="utf-8")

    gateway = MCPGateway()
    gateway.register_server({
        "name": "ephemeral_server",
        "transport": "stdio",
        "command": sys.executable,
        "args": ["-u", str(mock_server_script)],
        "idle_timeout": 0.05
    })

    # Trigger connection
    await gateway.list_tools("ephemeral_server")
    assert "ephemeral_server" in gateway._active_servers
    active = gateway._active_servers["ephemeral_server"]
    assert active.process is not None

    # Wait for idle timeout
    await asyncio.sleep(0.08)
    await gateway.reap_idle_servers(max_idle_seconds=0.05)

    assert "ephemeral_server" not in gateway._active_servers
    assert active.process is None

    await gateway.close_all()
