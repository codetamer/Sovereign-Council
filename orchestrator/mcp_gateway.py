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
import re
import sys
import json
import time
import signal
import socket
import keyword
import logging
import asyncio
import tempfile
import ipaddress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Union
from urllib.parse import urlparse

import httpx

logger = logging.getLogger("council.mcp_gateway")

_STERILE_STDIO_ENV_KEYS = ("PATH", "HOME", "LANG", "LC_ALL", "TERM", "TMPDIR", "USER", "LOGNAME")


def _validate_mcp_http_url(url: str, allow_loopback: bool = False) -> Optional[str]:
    """Validate an HTTP/SSE MCP endpoint URL against SSRF targets."""
    parsed = urlparse((url or "").strip())
    scheme = parsed.scheme.lower()
    if scheme not in ("http", "https") or not parsed.netloc:
        return "MCP endpoint URL must use http:// or https:// with a valid host."
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return "MCP endpoint URL must include a valid hostname."
    if host in ("metadata.google.internal", "metadata", "169.254.169.254") or host.endswith(".internal"):
        return f"Blocked internal/metadata MCP host '{host}'."
    if host == "localhost" or host.endswith(".localhost"):
        return None if allow_loopback else f"Blocked loopback MCP host '{host}'."
    try:
        ip = ipaddress.ip_address(host)
        if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
            ip = ip.ipv4_mapped
        if ip.is_loopback:
            return None if allow_loopback else f"Blocked loopback MCP IP '{ip}'."
        if not ip.is_global:
            return f"Blocked non-public MCP IP '{ip}'."
        return None
    except ValueError:
        pass
    port = parsed.port or (443 if scheme == "https" else 80)
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as e:
        return f"DNS resolution failed for MCP host '{host}': {e}"
    for info in infos:
        sockaddr = info[4]
        if not sockaddr:
            continue
        ip_str = str(sockaddr[0]).split("%", 1)[0]
        try:
            ip = ipaddress.ip_address(ip_str)
            if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
                ip = ip.ipv4_mapped
            if ip.is_loopback and not allow_loopback:
                return f"MCP host '{host}' resolves to blocked loopback IP '{ip}'."
            if not ip.is_loopback and not ip.is_global:
                return f"MCP host '{host}' resolves to blocked non-public IP '{ip}'."
        except ValueError:
            continue
    return None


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
    call_timeout: float = 30.0  # Stdio/HTTP per-request timeout in seconds
    allow_loopback: bool = False  # Explicit opt-in for local HTTP/SSE MCP endpoints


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
        self.mcp_session_id: Optional[str] = None
        self.cached_tools: List[Dict[str, Any]] = []
        self.last_used: float = time.time()
        self.req_id_counter: int = 1
        self._lock = asyncio.Lock()
        self._io_lock = asyncio.Lock()
        self._stderr_task: Optional[asyncio.Task] = None
        self.call_timeout: float = float(getattr(config, "call_timeout", 30.0) or 30.0)
        self.initialized = False

    def touch(self):
        self.last_used = time.time()

    async def ensure_connected(self):
        """Lazy connection initializer."""
        async with self._lock:
            self.touch()
            if self.initialized:
                if self.config.transport == "stdio" and (
                    self.process is None or self.process.returncode is not None
                ):
                    await self._close_unlocked()
                else:
                    return

            if self.config.transport == "stdio":
                await self._init_stdio()
            elif self.config.transport in ("http", "sse"):
                await self._init_http()
            else:
                raise MCPConnectionError(f"Unsupported MCP transport: {self.config.transport}")

            self.initialized = True

    async def _drain_stderr(self) -> None:
        """Continuously drain stdio stderr so chatty MCP servers never deadlock on OS pipe buffers."""
        proc = self.process
        if not proc or not proc.stderr:
            return
        try:
            while True:
                line = await proc.stderr.readline()
                if not line:
                    break
                logger.debug(
                    "MCP stderr [%s]: %s",
                    self.config.name,
                    line.decode("utf-8", errors="replace").rstrip(),
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def _init_stdio(self):
        if not self.config.command:
            raise MCPConnectionError(f"Server '{self.config.name}' requires 'command' for stdio transport")

        # Minimal sterile env so host API keys/secrets never leak to MCP subprocesses
        env: Dict[str, str] = {
            k: os.environ[k]
            for k in _STERILE_STDIO_ENV_KEYS
            if k in os.environ
        }
        if self.config.env:
            for k, v in self.config.env.items():
                env[str(k)] = str(v)

        cmd = [self.config.command] + self.config.args
        try:
            self.process = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=16 * 1024 * 1024,
                env=env,
                start_new_session=True,
            )
            self._stderr_task = asyncio.create_task(self._drain_stderr())
        except Exception as e:
            await self._close_unlocked()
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
            await self._send_stdio_json(init_req, already_locked=True)
            resp = await self._recv_stdio_json(expected_id=init_req["id"], already_locked=True)

            if "error" in resp:
                raise MCPConnectionError(f"MCP initialize rejected: {resp['error']}")

            # Send notifications/initialized
            init_note = {
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }
            await self._send_stdio_json(init_note, already_locked=True)
        except Exception as e:
            await self._close_unlocked()
            raise MCPConnectionError(f"Failed to complete handshake with '{self.config.name}': {e}")

    @staticmethod
    def _parse_http_jsonrpc_response(http_resp: httpx.Response) -> Dict[str, Any]:
        content_type = http_resp.headers.get("content-type", "")
        if "text/event-stream" in content_type:
            resp = None
            raw_text = http_resp.text.replace("\r\n", "\n")
            blocks = raw_text.split("\n\n")
            for block in blocks:
                data_lines = [
                    line[5:].lstrip(" ") if line[5:].startswith(" ") else line[5:]
                    for line in block.split("\n")
                    if line.startswith("data:")
                ]
                if not data_lines:
                    continue
                payload = "\n".join(data_lines).strip()
                if not payload:
                    continue
                try:
                    candidate = json.loads(payload)
                    if isinstance(candidate, dict) and ("result" in candidate or "error" in candidate):
                        resp = candidate
                        break
                except Exception:
                    pass
            if resp is None:
                all_data_lines = [
                    line[5:].lstrip(" ") if line[5:].startswith(" ") else line[5:]
                    for line in raw_text.split("\n")
                    if line.startswith("data:")
                ]
                sse_data = "\n".join(all_data_lines).strip()
                resp = json.loads(sse_data) if sse_data else {}
            return resp if isinstance(resp, dict) else {}
        if not http_resp.content:
            return {}
        data = http_resp.json()
        return data if isinstance(data, dict) else {}

    async def _init_http(self):
        if not self.config.url:
            raise MCPConnectionError(f"Server '{self.config.name}' requires 'url' for http/sse transport")

        allow_loopback = bool(getattr(self.config, "allow_loopback", False)) or (
            os.environ.get("COUNCIL_MCP_ALLOW_LOOPBACK", "").strip().lower() in ("1", "true", "yes")
        )
        ssrf_err = await asyncio.to_thread(_validate_mcp_http_url, self.config.url, allow_loopback)
        if ssrf_err:
            raise MCPConnectionError(f"MCP endpoint blocked for '{self.config.name}': {ssrf_err}")

        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream"
        }
        headers.update(self.config.headers)
        self.http_client = httpx.AsyncClient(headers=headers, timeout=self.call_timeout, follow_redirects=False)
        self.mcp_session_id = None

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
            init_data = self._parse_http_jsonrpc_response(resp)
            if "error" in init_data:
                raise MCPConnectionError(f"HTTP initialize rejected: {init_data['error']}")

            session_id = resp.headers.get("mcp-session-id")
            if session_id:
                self.mcp_session_id = session_id
                self.http_client.headers["Mcp-Session-Id"] = session_id

            # Send notifications/initialized
            init_note = {
                "jsonrpc": "2.0",
                "method": "notifications/initialized",
            }
            note_resp = await self.http_client.post(self.config.url, json=init_note)
            if note_resp.status_code >= 400:
                note_resp.raise_for_status()
        except Exception as e:
            await self._close_unlocked()
            raise MCPConnectionError(f"HTTP initialize failed for '{self.config.name}': {e}")

    def _next_req_id(self) -> int:
        cur = self.req_id_counter
        self.req_id_counter += 1
        return cur

    async def _send_stdio_json(self, data: dict, already_locked: bool = False):
        if not self.process or not self.process.stdin:
            self.initialized = False
            raise MCPConnectionError("Process stdin is not available")
        try:
            line = json.dumps(data) + "\n"
            self.process.stdin.write(line.encode("utf-8"))
            await self.process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError) as e:
            if already_locked:
                await self._close_unlocked()
            else:
                await self.close()
            raise MCPConnectionError(f"Failed to write to MCP server '{self.config.name}': {e}")

    async def _recv_stdio_json(self, expected_id: Optional[int] = None, already_locked: bool = False) -> dict:
        if not self.process or not self.process.stdout:
            self.initialized = False
            raise MCPConnectionError("Process stdout is not available")
        close_fn = self._close_unlocked if already_locked else self.close
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.call_timeout
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                await close_fn()
                raise MCPConnectionError(
                    f"Timed out waiting for response from MCP server '{self.config.name}' after {self.call_timeout}s"
                )
            try:
                line = await asyncio.wait_for(self.process.stdout.readline(), timeout=remaining)
            except asyncio.TimeoutError:
                await close_fn()
                raise MCPConnectionError(
                    f"Timed out waiting for response from MCP server '{self.config.name}' after {self.call_timeout}s"
                )
            except (asyncio.LimitOverrunError, OSError) as e:
                await close_fn()
                raise MCPConnectionError(f"Failed reading from MCP server '{self.config.name}': {e}")

            if not line:
                await close_fn()
                raise MCPConnectionError(f"MCP server '{self.config.name}' closed stdout unexpectedly")

            try:
                clean_line = line.decode("utf-8").strip()
            except UnicodeDecodeError as e:
                await close_fn()
                raise MCPConnectionError(f"Invalid UTF-8 from MCP server '{self.config.name}': {e}")

            if not clean_line:
                continue
            try:
                data = json.loads(clean_line)
            except json.JSONDecodeError:
                logger.debug(f"Ignored non-JSON line from MCP server '{self.config.name}': {clean_line}")
                continue

            if not isinstance(data, dict):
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
            if not self.http_client:
                self.initialized = False
                raise MCPConnectionError(f"HTTP client not initialized for '{self.config.name}'")
            try:
                http_resp = await self.http_client.post(self.config.url, json=req)
                http_resp.raise_for_status()
                resp = self._parse_http_jsonrpc_response(http_resp)
            except Exception as e:
                await self.close()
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
            if not self.http_client:
                self.initialized = False
                raise MCPConnectionError(f"HTTP client not initialized for '{self.config.name}'")
            try:
                http_resp = await self.http_client.post(self.config.url, json=req)
                http_resp.raise_for_status()
                resp = self._parse_http_jsonrpc_response(http_resp)
            except Exception as e:
                await self.close()
                raise MCPConnectionError(f"HTTP call_tool failed for '{self.config.name}': {e}")

        if "error" in resp:
            raise MCPToolError(f"Tool '{tool_name}' error: {resp['error']}")

        res = resp.get("result", {})
        # Check MCP isError flag
        if isinstance(res, dict) and res.get("isError") is True:
            content = res.get("content", [])
            err_msg = (
                content[0].get("text", "")
                if isinstance(content, list) and content and isinstance(content[0], dict)
                else str(res)
            )
            raise MCPToolError(f"Tool '{tool_name}' execution failed: {err_msg}")

        # MCP tools return content list [{type: "text", text: "..."}]
        if isinstance(res, dict) and "content" in res:
            content = res["content"]
            if (
                isinstance(content, list)
                and len(content) == 1
                and isinstance(content[0], dict)
                and content[0].get("type") == "text"
            ):
                text = content[0].get("text", "")
                try:
                    return json.loads(text)
                except Exception:
                    return text
            return content
        return res

    async def _close_unlocked(self):
        """Close server resources assuming self._lock is already held."""
        try:
            if self._stderr_task and not self._stderr_task.done():
                self._stderr_task.cancel()
                try:
                    await self._stderr_task
                except (asyncio.CancelledError, Exception):
                    pass
            self._stderr_task = None

            if self.process:
                proc = self.process
                self.process = None
                try:
                    if proc.returncode is None:
                        try:
                            pgid = os.getpgid(proc.pid)
                            os.killpg(pgid, signal.SIGTERM)
                        except (ProcessLookupError, PermissionError, OSError):
                            proc.terminate()
                        try:
                            await asyncio.wait_for(proc.wait(), timeout=2.0)
                        except asyncio.TimeoutError:
                            try:
                                pgid = os.getpgid(proc.pid)
                                os.killpg(pgid, signal.SIGKILL)
                            except (ProcessLookupError, PermissionError, OSError):
                                proc.kill()
                            await asyncio.wait_for(proc.wait(), timeout=1.0)
                except Exception:
                    pass

            if self.http_client:
                client = self.http_client
                self.http_client = None
                try:
                    await client.aclose()
                except Exception:
                    pass
        finally:
            self.mcp_session_id = None
            self.initialized = False

    async def close(self):
        """Gracefully close server connection under shared lock."""
        async with self._lock:
            await self._close_unlocked()


class MCPGateway:
    """
    Host MCP Gateway.
    Manages lazy MCP servers and compiles typed Python stubs into workspaces/<sid>/bridge_stubs/.
    """

    def __init__(self):
        self._configs: Dict[str, MCPServerConfig] = {}
        self._active_servers: Dict[str, ActiveMCPServer] = {}
        self._retired_servers: List[ActiveMCPServer] = []
        self._close_tasks: Set[asyncio.Task] = set()
        self._lock = asyncio.Lock()

    @staticmethod
    def _validate_server_name(server_name: str, output_dir: Optional[Path] = None) -> str:
        clean = (server_name or "").strip()
        if not clean or not re.fullmatch(r"[A-Za-z0-9_.-]+", clean) or clean in (".", "..") or ".." in clean:
            raise ValueError(f"Invalid MCP server name: {server_name!r}")
        if output_dir is not None:
            out_res = output_dir.resolve()
            stub_res = (out_res / f"{clean}.py").resolve()
            try:
                stub_res.relative_to(out_res)
            except ValueError:
                raise ValueError(f"MCP server name escapes output_dir: {server_name!r}")
        return clean

    @staticmethod
    def _safe_docstring_text(text: str) -> str:
        """Escape text safely for inclusion inside a Python triple-quoted docstring."""
        if not text:
            return ""
        # Escape backslashes first so trailing '\' can never escape closing quotes,
        # and neutralize triple quotes.
        return text.replace("\\", "\\\\").replace('"""', '\\"\\"\\"')

    def register_server(self, config: Union[MCPServerConfig, Dict[str, Any]]) -> MCPServerConfig:
        """Register an MCP server configuration."""
        if isinstance(config, dict):
            cfg = MCPServerConfig(
                name=self._validate_server_name(config["name"]),
                transport=config.get("transport", "stdio"),
                command=config.get("command"),
                args=config.get("args", []),
                env=config.get("env", {}),
                url=config.get("url"),
                headers=config.get("headers", {}),
                idle_timeout=config.get("idle_timeout", 300.0),
                call_timeout=config.get("call_timeout", 30.0),
                allow_loopback=bool(config.get("allow_loopback", False)),
            )
        else:
            self._validate_server_name(config.name)
            cfg = config

        self._configs[cfg.name] = cfg
        old_server = self._active_servers.pop(cfg.name, None)
        if old_server is not None:
            try:
                loop = asyncio.get_running_loop()
                task = loop.create_task(old_server.close())
                self._close_tasks.add(task)
                task.add_done_callback(self._close_tasks.discard)
            except RuntimeError:
                self._retired_servers.append(old_server)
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
        clean_server = self._validate_server_name(server_name, output_dir=output_dir)

        # Ensure __init__.py exists in stubs directory (atomic write)
        init_file = output_dir / "__init__.py"
        if not init_file.exists():
            self._atomic_write_text(init_file, '"""Auto-generated typed MCP stubs for Sovereign Council."""\n')

        stub_path = (output_dir / f"{clean_server}.py").resolve()
        safe_server_doc = self._safe_docstring_text(clean_server)
        code_lines = [
            '"""',
            f'Auto-generated typed MCP stub for server: {safe_server_doc}',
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
            f'_SERVER_NAME = {json.dumps(clean_server)}',
            ''
        ]

        exported_functions = []
        seen_funcs = set()

        for tool in tools:
            name = str(tool.get("name", "unnamed_tool"))
            description = str(tool.get("description", "") or "").strip()
            clean_desc = self._safe_docstring_text(description)
            schema = tool.get("inputSchema") or {}
            if not isinstance(schema, dict):
                schema = {}
            properties = schema.get("properties") or {}
            if not isinstance(properties, dict):
                properties = {}
            required_raw = schema.get("required") or []
            required_params = set(required_raw) if isinstance(required_raw, list) else set()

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
                if not isinstance(prop_info, dict):
                    prop_info = {}
                prop_type = prop_info.get("type", "any")
                raw_doc = self._safe_docstring_text(
                    str(prop_info.get("description", "") or "").replace("\n", " ").replace("\r", " ")
                )
                clean_param_name = self._sanitize_identifier(str(prop_name))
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
                call_args.append(f"        {json.dumps(str(prop_name))}: {clean_param_name}")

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
            code_lines.append(f"    return bridge.mcp.call_tool(_SERVER_NAME, {json.dumps(name)}, args)")
            code_lines.append("")

        code_lines.append(f"__all__ = {json.dumps(exported_functions)}")
        code_lines.append("")

        self._atomic_write_text(stub_path, "\n".join(code_lines))
        return stub_path

    @staticmethod
    def _atomic_write_text(dest_path: Path, content: str) -> None:
        tmp_path: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=str(dest_path.parent),
                prefix=f".{dest_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp:
                tmp_path = Path(tmp.name)
                tmp.write(content)
                tmp.flush()
                os.fsync(tmp.fileno())
            os.replace(tmp_path, dest_path)
            tmp_path = None
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    async def compile_all_stubs(self, output_dir: Path) -> List[Path]:
        """Compile typed stubs for all registered servers into output_dir."""
        output_dir = Path(output_dir)
        output_dir.mkdir(parents=True, exist_ok=True)
        compiled_paths = []

        for server_name in list(self._configs.keys()):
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
            if isinstance(items, list):
                elem_types: List[str] = []
                for elem in items:
                    if isinstance(elem, dict):
                        et = self._map_json_type_to_python(elem.get("type", "any"), elem)
                    else:
                        et = "Any"
                    if et not in elem_types:
                        elem_types.append(et)
                if len(elem_types) == 1:
                    return f"List[{elem_types[0]}]"
                if elem_types:
                    return f"List[Union[{', '.join(elem_types)}]]"
                return "List[Any]"
            if isinstance(items, dict):
                item_type = self._map_json_type_to_python(items.get("type", "any"), items)
                return f"List[{item_type}]"
            return "List[Any]"
        elif prop_type == "object":
            return "Dict[str, Any]"
        return "Any"

    async def reap_idle_servers(self, max_idle_seconds: float = 300.0):
        """Auto-reap idle servers to conserve laptop memory."""
        now = time.time()
        to_close = []
        async with self._lock:
            if self._retired_servers:
                to_close.extend(self._retired_servers)
                self._retired_servers.clear()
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
            servers = list(self._active_servers.values()) + list(self._retired_servers)
            self._active_servers.clear()
            self._retired_servers.clear()
            pending_tasks = list(self._close_tasks)
        for server in servers:
            try:
                await server.close()
            except Exception as e:
                logger.warning(f"Error closing server '{server.config.name}': {e}")
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)


# Default singleton gateway
mcp_gateway = MCPGateway()

__all__ = [
    "mcp_gateway",
    "MCPGateway",
    "MCPServerConfig",
    "MCPConnectionError",
    "MCPToolError",
]
