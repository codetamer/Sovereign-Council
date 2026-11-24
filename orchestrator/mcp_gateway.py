"""
Sovereign Council — MCP Gateway & Tool Stub Compiler
=====================================================
Universal lazy-loaded gateway to Model Context Protocol (MCP) servers
(stdio and Streamable HTTP/SSE) with automatic compilation of MCP tool
schemas into typed Python stubs stored in `workspaces/<sid>/bridge_stubs/<server>.py`.

Enables Host-Brokered Programmatic Tool Calling ("Code Mode"):
- Up to 98.7% context token reduction compared to dumping raw JSON schemas.
- Zero credential exposure inside bwrap sandboxes.
- Typed Python functions for sandboxed seats to call seamlessly.
"""

import os
import sys
import json
import time
import keyword
import logging
import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import httpx

logger = logging.getLogger("council.mcp_gateway")


@dataclass
class MCPServerConfig:
    """Configuration for an MCP server."""
    name: str
    transport: str = "stdio"  # "stdio" | "http" | "sse"
    command: Optional[str] = None
    args: List[str] = field(default_factory=list)
    env: Dict[str, str] = field(default_factory=dict)
    url: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)
    idle_timeout: float = 300.0  # Auto-reap after 5 minutes idle


class MCPConnectionError(Exception):
    """Raised when connecting or communicating with an MCP server fails."""
    pass


class MCPToolError(Exception):
    """Raised when an MCP tool invocation returns an error."""
    pass


class ActiveMCPServer:
    """Manages the live connection lifecycle to an MCP server."""

    def __init__(self, config: MCPServerConfig):
        self.config = config
        self.process: Optional[asyncio.subprocess.Process] = None
        self.http_client: Optional[httpx.AsyncClient] = None
        self.cached_tools: List[Dict[str, Any]] = []
        self.last_used: float = time.time()
        self.req_id_counter: int = 1
        self._lock = asyncio.Lock()
        self._io_lock = asyncio.Lock()
        self.initialized = False

    def touch(self):
        self.last_used = time.time()

    async def ensure_connected(self):
        """Lazy connection initializer."""
        async with self._lock:
            self.touch()
            if self.initialized:
                return

            if self.config.transport == "stdio":
                await self._init_stdio()
            elif self.config.transport in ("http", "sse"):
                await self._init_http()
            else:
                raise MCPConnectionError(f"Unsupported MCP transport: {self.config.transport}")

            self.initialized = True

    async def _init_stdio(self):
        if not self.config.command:
            raise MCPConnectionError(f"Server '{self.config.name}' requires 'command' for stdio transport")

        env = os.environ.copy()
        env.update(self.config.env)

        cmd = [self.config.command] + self.config.args
        try:
            self.process = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=env
            )
        except Exception as e:
            raise MCPConnectionError(f"Failed to spawn MCP server '{self.config.name}': {e}")

        # Perform MCP initialize handshake
        try:
            init_req = {
                "jsonrpc": "2.0",
                "id": self._next_req_id(),
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {
                        "tools": {}
                    },
                    "clientInfo": {
                        "name": "SovereignCouncil",
                        "version": "1.0.0"
                    }
                }
            }
            await self._send_stdio_json(init_req)
            resp = await self._recv_stdio_json(expected_id=init_req["id"])

            if "error" in resp:
                raise MCPConnectionError(f"MCP initialize rejected: {resp['error']}")

            # Send notifications/initialized
            init_note = {
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }
            await self._send_stdio_json(init_note)
        except Exception as e:
            await self.close()
            raise MCPConnectionError(f"Failed to complete handshake with '{self.config.name}': {e}")

    async def _init_http(self):
        if not self.config.url:
            raise MCPConnectionError(f"Server '{self.config.name}' requires 'url' for http/sse transport")

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream"
        }
        headers.update(self.config.headers)
        self.http_client = httpx.AsyncClient(headers=headers, timeout=30.0)

        # Initialize handshake
        init_req = {
            "jsonrpc": "2.0",
            "id": self._next_req_id(),
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "clientInfo": {"name": "SovereignCouncil", "version": "1.0.0"}
            }
        }
        try:
            resp = await self.http_client.post(self.config.url, json=init_req)
            resp.raise_for_status()
        except Exception as e:
            raise MCPConnectionError(f"HTTP initialize failed for '{self.config.name}': {e}")

    def _next_req_id(self) -> int:
        cur = self.req_id_counter
        self.req_id_counter += 1
        return cur

    async def _send_stdio_json(self, data: dict):
        if not self.process or not self.process.stdin:
            raise MCPConnectionError("Process stdin is not available")
        try:
            line = json.dumps(data) + "\n"
            self.process.stdin.write(line.encode("utf-8"))
            await self.process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError) as e:
            raise MCPConnectionError(f"Failed to write to MCP server '{self.config.name}': {e}")

    async def _recv_stdio_json(self, expected_id: Optional[int] = None) -> dict:
        if not self.process or not self.process.stdout:
            raise MCPConnectionError("Process stdout is not available")
        while True:
            line = await self.process.stdout.readline()
            if not line:
                raise MCPConnectionError(f"MCP server '{self.config.name}' closed stdout unexpectedly")
            clean_line = line.decode("utf-8").strip()
            if not clean_line:
                continue
            try:
                data = json.loads(clean_line)
            except json.JSONDecodeError:
                logger.debug(f"Ignored non-JSON line from MCP server '{self.config.name}': {clean_line}")
                continue

            # Skip notifications (which lack 'id') when waiting for a request response
            if expected_id is not None:
                if "id" not in data:
                    logger.debug(f"Ignored notification while waiting for id {expected_id}: {data}")
                    continue
                if data.get("id") != expected_id:
                    logger.warning(f"Ignored mismatched id {data.get('id')} while waiting for id {expected_id}")
                    continue

            return data

    async def list_tools(self) -> List[Dict[str, Any]]:
        await self.ensure_connected()
        self.touch()
        req_id = self._next_req_id()
        req = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/list",
            "params": {}
        }

        if self.config.transport == "stdio":
            async with self._io_lock:
                await self._send_stdio_json(req)
                resp = await self._recv_stdio_json(expected_id=req_id)
        else:
            try:
                http_resp = await self.http_client.post(self.config.url, json=req)
                http_resp.raise_for_status()
                content_type = http_resp.headers.get("content-type", "")
                if "text/event-stream" in content_type:
                    resp = None
                    for line in http_resp.text.split("\n"):
                        if line.startswith("data:"):
                            try:
                                candidate = json.loads(line[5:].strip())
                                if isinstance(candidate, dict) and ("result" in candidate or "error" in candidate):
                                    resp = candidate
                                    break
                            except Exception:
                                pass
                    if resp is None:
                        sse_data = "".join(line[5:].strip() for line in http_resp.text.split("\n") if line.startswith("data:"))
                        resp = json.loads(sse_data) if sse_data else {}
                else:
                    resp = http_resp.json()
            except Exception as e:
                raise MCPConnectionError(f"HTTP tools/list failed for '{self.config.name}': {e}")

        if "error" in resp:
            raise MCPToolError(f"tools/list failed: {resp['error']}")

        tools = resp.get("result", {}).get("tools", [])
        self.cached_tools = tools
        return tools

    async def call_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Any:
        await self.ensure_connected()
        self.touch()
        req_id = self._next_req_id()
        req = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {
                "name": tool_name,
                "arguments": arguments
            }
        }

        if self.config.transport == "stdio":
            async with self._io_lock:
                await self._send_stdio_json(req)
                resp = await self._recv_stdio_json(expected_id=req_id)
        else:
            try:
                http_resp = await self.http_client.post(self.config.url, json=req)
                http_resp.raise_for_status()
                content_type = http_resp.headers.get("content-type", "")
                if "text/event-stream" in content_type:
                    resp = None
                    for line in http_resp.text.split("\n"):
                        if line.startswith("data:"):
                            try:
                                candidate = json.loads(line[5:].strip())
                                if isinstance(candidate, dict) and ("result" in candidate or "error" in candidate):
                                    resp = candidate
                                    break
                            except Exception:
                                pass
                    if resp is None:
                        sse_data = "".join(line[5:].strip() for line in http_resp.text.split("\n") if line.startswith("data:"))
                        resp = json.loads(sse_data) if sse_data else {}
                else:
                    resp = http_resp.json()
            except Exception as e:
                raise MCPConnectionError(f"HTTP call_tool failed for '{self.config.name}': {e}")

        if "error" in resp:
            raise MCPToolError(f"Tool '{tool_name}' error: {resp['error']}")

        res = resp.get("result", {})
        # Check MCP isError flag
        if isinstance(res, dict) and res.get("isError") is True:
            content = res.get("content", [])
            err_msg = content[0].get("text", "") if isinstance(content, list) and content else str(res)
            raise MCPToolError(f"Tool '{tool_name}' execution failed: {err_msg}")

        # MCP tools return content list [{type: "text", text: "..."}]
        if isinstance(res, dict) and "content" in res:
            content = res["content"]
            if isinstance(content, list) and len(content) == 1 and content[0].get("type") == "text":
                text = content[0].get("text", "")
                try:
                    return json.loads(text)
                except Exception:
                    return text
            return content
        return res

    async def close(self):
        """Gracefully close server connection."""
        if self.process:
            try:
                self.process.terminate()
                await asyncio.wait_for(self.process.wait(), timeout=2.0)
            except Exception:
                try:
                    self.process.kill()
                    await asyncio.wait_for(self.process.wait(), timeout=1.0)
                except Exception:
                    pass
            self.process = None

        if self.http_client:
            await self.http_client.aclose()
            self.http_client = None

        self.initialized = False


class MCPGateway:
    """
    Host MCP Gateway.
    Manages lazy MCP servers and compiles typed Python stubs into workspaces/<sid>/bridge_stubs/.
    """

    def __init__(self):
        self._configs: Dict[str, MCPServerConfig] = {}
        self._active_servers: Dict[str, ActiveMCPServer] = {}
        self._lock = asyncio.Lock()

    def register_server(self, config: Union[MCPServerConfig, Dict[str, Any]]) -> MCPServerConfig:
        """Register an MCP server configuration."""
        if isinstance(config, dict):
            cfg = MCPServerConfig(
                name=config["name"],
                transport=config.get("transport", "stdio"),
                command=config.get("command"),
                args=config.get("args", []),
                env=config.get("env", {}),
                url=config.get("url"),
                headers=config.get("headers", {}),
                idle_timeout=config.get("idle_timeout", 300.0)
            )
        else:
            cfg = config

        self._configs[cfg.name] = cfg
        return cfg

    def list_servers(self) -> List[str]:
        """List registered server names."""
        return list(self._configs.keys())

    def get_server_config(self, name: str) -> Optional[MCPServerConfig]:
        return self._configs.get(name)

    async def _get_or_create_active(self, server_name: str) -> ActiveMCPServer:
        async with self._lock:
            if server_name not in self._configs:
                raise MCPConnectionError(f"Server '{server_name}' is not registered in MCPGateway")

            if server_name not in self._active_servers:
                self._active_servers[server_name] = ActiveMCPServer(self._configs[server_name])

            return self._active_servers[server_name]

    async def list_tools(self, server_name: Optional[str] = None) -> List[Dict[str, Any]]:
        """List tools for a given server or across all registered servers."""
        if server_name:
            server = await self._get_or_create_active(server_name)
            tools = await server.list_tools()
            for t in tools:
                t["server"] = server_name
            return tools

        all_tools = []
        for name in list(self._configs.keys()):
            try:
                server = await self._get_or_create_active(name)
                tools = await server.list_tools()
                for t in tools:
                    t["server"] = name
                all_tools.extend(tools)
            except Exception as e:
                logger.warning(f"Could not list tools for '{name}': {e}")
        return all_tools

    async def call_tool(self, server_name: str, tool_name: str, arguments: Optional[Dict[str, Any]] = None) -> Any:
        """Invoke a tool on an MCP server."""
        server = await self._get_or_create_active(server_name)
        return await server.call_tool(tool_name, arguments or {})

    def compile_server_stubs(self, server_name: str, tools: List[Dict[str, Any]], output_dir: Path) -> Path:
        """
        Compile tool schemas into a strongly typed Python module.
        Output: <output_dir>/<server_name>.py
        """
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)

        # Ensure __init__.py exists in stubs directory
        init_file = output_dir / "__init__.py"
        if not init_file.exists():
            init_file.write_text('"""Auto-generated typed MCP stubs for Sovereign Council."""\n', encoding="utf-8")

        stub_path = output_dir / f"{server_name}.py"
        code_lines = [
            '"""',
            f'Auto-generated typed MCP stub for server: {server_name}',
            'Generated by Sovereign Multi-Seat AI Council MCP Gateway.',
            'Code Mode programmatic tool execution inside bwrap sandbox.',
            '"""',
            '',
            'from typing import Any, Dict, List, Optional, Union',
            'try:',
            '    from council_bridge import bridge',
            'except ImportError:',
            '    from bridge_sdk.council_bridge import bridge',
            '',
            f'_SERVER_NAME = "{server_name}"',
            ''
        ]

        exported_functions = []
        seen_funcs = set()

        for tool in tools:
            name = tool.get("name", "unnamed_tool")
            description = tool.get("description", "").strip()
            # Escape docstrings to prevent breaking syntax
            clean_desc = description.replace('"""', '\\"\\"\\"')
            schema = tool.get("inputSchema", {})
            properties = schema.get("properties", {})
            required_params = set(schema.get("required", []))

            # Sanitize and deduplicate function name
            func_name = self._sanitize_identifier(name)
            base_func = func_name
            f_counter = 1
            while func_name in seen_funcs:
                func_name = f"{base_func}_{f_counter}"
                f_counter += 1
            seen_funcs.add(func_name)
            exported_functions.append(func_name)

            # Build parameter signatures
            param_defs = []
            doc_params = []
            call_args = []
            seen_params = set()

            # Put required parameters first, optional second
            ordered_prop_keys = sorted(
                properties.keys(),
                key=lambda k: 0 if k in required_params else 1
            )

            for prop_name in ordered_prop_keys:
                prop_info = properties[prop_name]
                prop_type = prop_info.get("type", "any")
                raw_doc = prop_info.get("description", "").replace("\n", " ").replace('"""', '\\"\\"\\"')
                clean_param_name = self._sanitize_identifier(prop_name)
                base_param = clean_param_name
                p_counter = 1
                while clean_param_name in seen_params:
                    clean_param_name = f"{base_param}_{p_counter}"
                    p_counter += 1
                seen_params.add(clean_param_name)

                py_type = self._map_json_type_to_python(prop_type, prop_info)
                is_req = prop_name in required_params

                if is_req:
                    param_defs.append(f"{clean_param_name}: {py_type}")
                else:
                    param_defs.append(f"{clean_param_name}: Optional[{py_type}] = None")

                doc_params.append(f"    :param {clean_param_name}: {raw_doc} (type: {py_type})")
                call_args.append(f'        "{prop_name}": {clean_param_name}')

            sig_str = ", ".join(param_defs)
            call_body = "{\n" + ",\n".join(call_args) + "\n    }" if call_args else "{}"

            code_lines.append(f"def {func_name}({sig_str}) -> Any:")
            code_lines.append('    """')
            if clean_desc:
                for d_line in clean_desc.split("\n"):
                    code_lines.append(f"    {d_line}")
                code_lines.append("")
            if doc_params:
                code_lines.extend(doc_params)
            code_lines.append('    """')
            code_lines.append(f"    args = {call_body}")
            code_lines.append("    # Filter out None values for optional parameters")
            code_lines.append("    args = {k: v for k, v in args.items() if v is not None}")
            code_lines.append(f'    return bridge.mcp.call_tool(_SERVER_NAME, "{name}", args)')
            code_lines.append("")

        code_lines.append(f"__all__ = {json.dumps(exported_functions)}")
        code_lines.append("")

        stub_path.write_text("\n".join(code_lines), encoding="utf-8")
        return stub_path

    async def compile_all_stubs(self, output_dir: Path) -> List[Path]:
        """Compile typed stubs for all registered servers into output_dir."""
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        compiled_paths = []

        for server_name in self._configs:
            try:
                tools = await self.list_tools(server_name)
                stub_file = self.compile_server_stubs(server_name, tools, output_dir)
                compiled_paths.append(stub_file)
            except Exception as e:
                logger.warning(f"Failed to compile stub for '{server_name}': {e}")

        return compiled_paths

    def _sanitize_identifier(self, name: str) -> str:
        """Sanitize a string to be a valid Python identifier."""
        clean = name.replace("-", "_").replace(" ", "_").replace(".", "_")
        clean = "".join(c for c in clean if c.isalnum() or c == "_")
        if not clean or clean[0].isdigit():
            clean = f"tool_{clean}"
        if keyword.iskeyword(clean):
            clean = f"{clean}_param"
        return clean

    def _map_json_type_to_python(self, prop_type: Any, prop_info: dict) -> str:
        """Map JSON schema types to Python type annotation strings."""
        if isinstance(prop_type, list):
            types = [self._map_json_type_to_python(t, {}) for t in prop_type if t != "null"]
            has_null = "null" in prop_type
            if len(types) == 1:
                base = types[0]
                return f"Optional[{base}]" if has_null else base
            elif types:
                union_str = f"Union[{', '.join(types)}]"
                return f"Optional[{union_str}]" if has_null else union_str
            return "Any"

        if prop_type == "string":
            return "str"
        elif prop_type == "integer":
            return "int"
        elif prop_type == "number":
            return "float"
        elif prop_type == "boolean":
            return "bool"
        elif prop_type == "array":
            items = prop_info.get("items", {})
            item_type = self._map_json_type_to_python(items.get("type", "any"), items)
            return f"List[{item_type}]"
        elif prop_type == "object":
            return "Dict[str, Any]"
        return "Any"

    async def reap_idle_servers(self, max_idle_seconds: float = 300.0):
        """Auto-reap idle servers to conserve laptop memory."""
        now = time.time()
        to_close = []
        async with self._lock:
            for name, server in list(self._active_servers.items()):
                threshold = getattr(server.config, "idle_timeout", max_idle_seconds) or max_idle_seconds
                if now - server.last_used > threshold:
                    s = self._active_servers.pop(name, None)
                    if s:
                        to_close.append(s)

        for server in to_close:
            try:
                await server.close()
            except Exception as e:
                logger.warning(f"Error closing reaped server '{server.config.name}': {e}")

    async def close_all(self):
        """Terminate all active MCP servers."""
        async with self._lock:
            for server in self._active_servers.values():
                await server.close()
            self._active_servers.clear()


# Default singleton gateway
mcp_gateway = MCPGateway()

__all__ = [
    "mcp_gateway",
    "MCPGateway",
    "MCPServerConfig",
    "MCPConnectionError",
    "MCPToolError",
]
