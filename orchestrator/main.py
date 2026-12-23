"""Sovereign Multi-Seat AI Council — Main Orchestrator & God-View Web Server.

FastAPI Application providing:
1. Observer God-View API (Sessions, Seats, Events, Git diffs, IPC Firewall approvals, Stats).
2. Real-time WebSocket Hub (/ws/{session_id} and /ws) for live event streams, seat status,
   stage reload notifications, and bidirectional observer interactions (broadcasts & 1-on-1 DMs).
3. Live Playground Stage proxy (/stage/{session_id}/) serving /shared/web/index.html.
4. Static file serving for the God-View SPA web_ui/.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from contextlib import asynccontextmanager
import datetime
import inspect
import json
import logging
import mimetypes
import os
import re
import shutil
import sqlite3
import subprocess
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, Union
from urllib.parse import urlparse

from fastapi import (
    FastAPI,
    HTTPException,
    Query,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

# Base directories
BASE_DIR = Path(__file__).resolve().parent.parent
logger = logging.getLogger("council.main")
WORKSPACES_DIR = BASE_DIR / "workspaces"
ARENAS_DIR = BASE_DIR / "arenas"
WEB_UI_DIR = BASE_DIR / "web_ui"

WORKSPACES_DIR.mkdir(parents=True, exist_ok=True)
ARENAS_DIR.mkdir(parents=True, exist_ok=True)
WEB_UI_DIR.mkdir(parents=True, exist_ok=True)

# Register common web MIME types
mimetypes.add_type("application/javascript", ".js")
mimetypes.add_type("application/javascript", ".mjs")
mimetypes.add_type("text/css", ".css")
mimetypes.add_type("image/svg+xml", ".svg")
mimetypes.add_type("application/wasm", ".wasm")
mimetypes.add_type("application/json", ".json")



# ==============================================================================
# Pydantic Schemas
# ==============================================================================

class SeatConfig(BaseModel):
    id: str
    display_name: str
    provider: str = "anthropic"
    model_id: str = "claude-3-7-sonnet-latest"
    role_brief: str = "Autonomous Council Member"
    config: Dict[str, Any] = Field(default_factory=dict)


class CreateSessionRequest(BaseModel):
    title: Optional[str] = None
    objective: Optional[str] = None
    arena_id: Optional[str] = None
    budget_limit_usd: float = 10.0
    thinking_level: Optional[str] = None
    lifecycle_mode: Optional[str] = None  # Required explicit mode: mission | continuous | bounded
    max_waves: Optional[int] = Field(default=None, ge=1)
    max_waves_per_cycle: Optional[int] = Field(default=None, ge=1)
    cycle_budget_usd: Optional[float] = Field(default=None, gt=0.0)
    config: Dict[str, Any] = Field(default_factory=dict)
    seats: List[SeatConfig] = Field(default_factory=list)
    initial_files: Dict[str, str] = Field(default_factory=dict)


class SetThinkingLevelRequest(BaseModel):
    thinking_level: str = "auto"
    seat_id: Optional[str] = None


class UpdateSessionConfigRequest(BaseModel):
    max_tool_steps_per_turn: Optional[int] = Field(default=None, ge=4, le=64)
    thinking_level: Optional[str] = None
    objective: Optional[str] = None
    title: Optional[str] = None
    auto_close_on_handoff: Optional[bool] = None
    lifecycle_mode: Optional[str] = None
    max_waves: Optional[int] = Field(default=None, ge=1)
    max_waves_per_cycle: Optional[int] = Field(default=None, ge=1)
    cycle_budget_usd: Optional[float] = Field(default=None, gt=0.0)
    clear_cycle_caps: bool = False
    verification_freeze: Optional[Union[bool, Dict[str, Any]]] = None


class CoordinatorConfigRequest(BaseModel):
    thinking_level: str = "high"


class ObserverBroadcastRequest(BaseModel):
    content: str
    mentions: List[str] = Field(default_factory=list)


class UserDMRequest(BaseModel):
    seat_id: str
    content: str


class FirewallDecisionRequest(BaseModel):
    decision: str  # "APPROVED" | "REJECTED"
    reason: Optional[str] = None


class ForkSessionRequest(BaseModel):
    target_seq_id: int
    new_session_id: Optional[str] = None
    title: Optional[str] = None


class CoordinatorMessageRequest(BaseModel):
    message: str
    active_session_id: Optional[str] = None


class HandoffResolveRequest(BaseModel):
    action: str  # "accept" | "reopen"
    note: Optional[str] = None


class HotAddSeatRequest(BaseModel):
    display_name: str
    provider: str = "anthropic"
    model_id: str = "claude-3-7-sonnet-latest"
    role_brief: str = "Autonomous Council Member"
    thinking_level: Optional[str] = None
    config: Dict[str, Any] = Field(default_factory=dict)
    onboarding_mode: str = "full_public"


class HotRemoveSeatRequest(BaseModel):
    reason: Optional[str] = ""


# ==============================================================================
# Database Helper & WAL Schema Enforcement
# ==============================================================================

def _safe_json_loads(raw: Any, default: Any) -> Any:
    if raw is None or raw == "":
        return default
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(raw)
    except Exception:
        return default


def _validate_safe_id(value: str, label: str = "id") -> str:
    """Validate an identifier strictly via manager.validate_safe_identifier, raising HTTP 400 on failure."""
    from orchestrator.manager import validate_safe_identifier

    try:
        return validate_safe_identifier(value, label)
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))


def _validate_ws_origin(websocket: WebSocket) -> bool:
    """Allow missing Origin (non-browser/TestClient) or localhost/127.0.0.1/::1 http(s) origins."""
    origin = websocket.headers.get("origin")
    if origin is None or not origin.strip():
        return True
    try:
        parsed = urlparse(origin.strip())
    except Exception:
        return False
    if parsed.scheme not in ("http", "https"):
        return False
    host = (parsed.hostname or "").lower()
    return host in ("127.0.0.1", "localhost", "::1")


def get_session_dir(session_id: str, create: bool = False) -> Path:
    if not session_id or ".." in session_id or "/" in session_id or "\\" in session_id or "\x00" in session_id:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    sdir = (WORKSPACES_DIR / session_id).resolve()
    try:
        sdir.relative_to(WORKSPACES_DIR.resolve())
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    if create:
        sdir.mkdir(parents=True, exist_ok=True)
    return sdir


def get_db_path(session_id: str, create: bool = False) -> Path:
    return get_session_dir(session_id, create=create) / "council.db"


def open_db_conn(db_path: Path, *, immediate: bool = False) -> sqlite3.Connection:
    """Open a WAL-configured ManagedConnection that auto-closes on context exit.

    When immediate=True, opens with isolation_level=None and begins an immediate write
    transaction so WAL busy_timeout is honored instead of deferred read->write upgrade errors.
    """
    from orchestrator.storage import ManagedConnection

    conn = sqlite3.connect(
        str(db_path),
        timeout=10.0,
        check_same_thread=False,
        isolation_level=None if immediate else "",
        factory=ManagedConnection,
    )
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
        if immediate:
            conn.execute("BEGIN IMMEDIATE;")
        return conn
    except Exception:
        conn.close()
        raise


def init_session_db(session_id: str) -> Path:
    """Initialize SQLite WAL database with Section 7 schema and v2.1 migrations."""
    from orchestrator.storage import Storage

    db_path = get_db_path(session_id, create=True)
    Storage(str(db_path), session_id=session_id)
    return db_path


def init_workspace_dirs(session_id: str) -> None:
    """Create directory structure matching Section 2 topology."""
    sdir = get_session_dir(session_id, create=True)
    (sdir / "run").mkdir(parents=True, exist_ok=True)
    (sdir / "bridge_stubs").mkdir(parents=True, exist_ok=True)
    (sdir / "shared" / "web").mkdir(parents=True, exist_ok=True)
    (sdir / "shared" / "papers").mkdir(parents=True, exist_ok=True)
    (sdir / "shared" / "tools").mkdir(parents=True, exist_ok=True)
    (sdir / "private").mkdir(parents=True, exist_ok=True)

    # Initialize git repo in shared if not already initialized
    shared_dir = sdir / "shared"
    if not (shared_dir / ".git").exists():
        try:
            subprocess.run(["git", "init", "-b", "main"], cwd=shared_dir, check=True, capture_output=True)
            subprocess.run(["git", "config", "user.name", "Council Orchestrator"], cwd=shared_dir, check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "council@sovereign.local"], cwd=shared_dir, check=True, capture_output=True)
            # Create default web/index.html if missing
            index_path = shared_dir / "web" / "index.html"
            if not index_path.exists():
                index_path.write_text(
                    "<!DOCTYPE html><html><head><meta charset='utf-8'><title>Council Stage</title>"
                    "<style>body{background:#0d1117;color:#c9d1d9;font-family:sans-serif;padding:2rem;text-align:center;}</style>"
                    "</head><body><h2>Sovereign Council Stage Live Preview</h2>"
                    "<p>Waiting for council seat writes to <code>/workspace/shared/web/index.html</code>...</p>"
                    "</body></html>"
                )
            subprocess.run(["git", "add", "."], cwd=shared_dir, check=True, capture_output=True)
            subprocess.run(["git", "commit", "-m", "Initial council workspace commit"], cwd=shared_dir, check=True, capture_output=True)
        except Exception as e:
            # Git may fail in some environments without git installed; handle gracefully
            print(f"[Warning] Git init in {shared_dir} failed: {e}")


# ==============================================================================
# WebSocket Connection Manager Hub
# ==============================================================================

class WebSocketHub:
    """Thread-safe WebSocket manager broadcasting session updates, events, and telemetry."""

    def __init__(self) -> None:
        self.session_connections: Dict[str, Set[WebSocket]] = {}
        self.global_connections: Set[WebSocket] = set()
        self.coordinator_connections: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket, session_id: Optional[str] = None) -> None:
        await websocket.accept()
        async with self._lock:
            if session_id:
                if session_id not in self.session_connections:
                    self.session_connections[session_id] = set()
                self.session_connections[session_id].add(websocket)
            else:
                self.global_connections.add(websocket)

    async def disconnect(self, websocket: WebSocket, session_id: Optional[str] = None) -> None:
        async with self._lock:
            if session_id and session_id in self.session_connections:
                self.session_connections[session_id].discard(websocket)
                if not self.session_connections[session_id]:
                    del self.session_connections[session_id]
            self.global_connections.discard(websocket)
            self.coordinator_connections.discard(websocket)

    async def connect_coordinator(self, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            self.coordinator_connections.add(websocket)

    async def disconnect_coordinator(self, websocket: WebSocket) -> None:
        async with self._lock:
            self.coordinator_connections.discard(websocket)

    async def broadcast_coordinator(self, message: Dict[str, Any]) -> None:
        """Broadcast payload to all sockets listening on coordinator websocket."""
        payload_str = json.dumps(message)
        dead: List[WebSocket] = []
        async with self._lock:
            targets = list(self.coordinator_connections)
        for ws in targets:
            try:
                await ws.send_text(payload_str)
            except Exception:
                dead.append(ws)
        if dead:
            async with self._lock:
                for ws in dead:
                    self.coordinator_connections.discard(ws)

    async def broadcast_to_session(self, session_id: str, message: Dict[str, Any]) -> None:
        """Broadcast payload to all sockets listening on session_id and global listeners."""
        payload_str = json.dumps(message)
        dead_session_sockets: List[WebSocket] = []
        dead_global_sockets: List[WebSocket] = []

        async with self._lock:
            targets = list(self.session_connections.get(session_id, set()))
            global_targets = list(self.global_connections)

        # Broadcast to session sockets
        for ws in targets:
            try:
                await ws.send_text(payload_str)
            except Exception:
                dead_session_sockets.append(ws)

        # Broadcast to global sockets
        for ws in global_targets:
            try:
                await ws.send_text(payload_str)
            except Exception:
                dead_global_sockets.append(ws)

        if dead_session_sockets or dead_global_sockets:
            async with self._lock:
                if session_id in self.session_connections:
                    for ws in dead_session_sockets:
                        self.session_connections[session_id].discard(ws)
                for ws in dead_global_sockets:
                    self.global_connections.discard(ws)

    async def broadcast_stage_reload(self, session_id: str) -> None:
        await self.broadcast_to_session(session_id, {
            "type": "STAGE_RELOAD",
            "session_id": session_id,
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
        })


hub = WebSocketHub()

# Global CouncilManager & ControlPlaneCoordinator Singletons
council_manager = None
control_coordinator = None


_FEED_EVENT_TYPES = {
    "BOARD_POST",
    "THOUGHT",
    "TOOL_CALL",
    "TOOL_RESULT",
    "WHISPER",
    "USER_DM",
    "OBSERVER_POST",
    "COORDINATOR_PETITION",
    "SEAT_JOINED",
    "SEAT_REMOVED",
    "SYSTEM_NOTE",
    "GIT_COMMIT",
    "PASS",
    "HANDOFF",
    "OBSERVER_FILE_DROP",
}

_recent_feed_keys: OrderedDict[Tuple[str, str, int], bool] = OrderedDict()


def _mark_and_check_duplicate_event(session_id: Optional[str], event_type: str, seq_id: Any) -> bool:
    """Return True if (session_id, event_type, seq_id) with seq_id > 0 was already bridged."""
    if not session_id or not isinstance(seq_id, int) or seq_id <= 0:
        return False
    key = (session_id, event_type, seq_id)
    if key in _recent_feed_keys:
        return True
    _recent_feed_keys[key] = True
    while len(_recent_feed_keys) > 2048:
        _recent_feed_keys.popitem(last=False)
    return False


_MUTATING_STAGE_TOOLS = frozenset({"write_file", "patch_file"})


def _path_targets_shared_web(path_val: Any, scope_val: Any = None, default_shared: bool = False) -> bool:
    """Return True if a path/scope pair targets /shared/web/."""
    if not path_val:
        return False
    norm = str(path_val).strip().replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    if not norm:
        return False

    scope_str = str(scope_val).strip().lower() if scope_val is not None else ""
    clean = norm.lstrip("/")

    if scope_str == "shared" or (default_shared and not scope_str):
        if clean == "web" or clean.startswith("web/"):
            return True
    if (
        clean == "shared/web"
        or clean.startswith("shared/web/")
        or "/shared/web/" in norm
        or norm.endswith("/shared/web")
    ):
        return True
    return False


def _should_trigger_stage_reload(ev: Dict[str, Any]) -> bool:
    """Return True only if a mutating tool/file event targets /shared/web/."""
    etype = ev.get("event_type") or ev.get("type")
    if etype not in ("TOOL_RESULT", "TOOL_CALL", "GIT_COMMIT", "OBSERVER_FILE_DROP"):
        return False

    payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    result = payload.get("result") if isinstance(payload.get("result"), dict) else (
        ev.get("result") if isinstance(ev.get("result"), dict) else {}
    )
    args = payload.get("arguments") if isinstance(payload.get("arguments"), dict) else (
        ev.get("arguments") if isinstance(ev.get("arguments"), dict) else {}
    )

    if etype == "TOOL_RESULT" and result.get("status") == "error":
        return False

    if etype in ("TOOL_CALL", "TOOL_RESULT"):
        tool_name = str(
            payload.get("tool_name")
            or payload.get("tool")
            or ev.get("tool_name")
            or ev.get("tool")
            or ""
        ).strip()
        if tool_name not in _MUTATING_STAGE_TOOLS:
            return False
        for scope_obj in (result, args, payload, ev):
            if _path_targets_shared_web(
                scope_obj.get("path") or scope_obj.get("filename") or scope_obj.get("rel_path"),
                scope_obj.get("scope"),
            ):
                return True
        return False

    if etype == "OBSERVER_FILE_DROP":
        return _path_targets_shared_web(
            payload.get("filename") or payload.get("path") or ev.get("filename") or ev.get("path"),
            payload.get("scope") or ev.get("scope"),
            default_shared=True,
        )

    # GIT_COMMIT: check explicit changed file lists or path metadata
    for container in (payload, ev):
        for key in ("files", "files_changed"):
            f_list = container.get(key)
            if isinstance(f_list, list):
                for entry in f_list:
                    if _path_targets_shared_web(entry, default_shared=True):
                        return True
    return _path_targets_shared_web(
        payload.get("path") or payload.get("filename") or ev.get("path") or ev.get("filename"),
        payload.get("scope") or ev.get("scope"),
        default_shared=True,
    )


def _normalize_feed_event(event: Dict[str, Any], ev_type: str) -> Dict[str, Any]:
    """Normalize a raw engine/manager event dict into the exact web_ui/app.js EVENT shape."""
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    raw_ev = event.get("event") if ev_type == "EVENT" and isinstance(event.get("event"), dict) else event
    actual_type = raw_ev.get("event_type") or raw_ev.get("type") or ev_type
    payload = dict(raw_ev.get("payload")) if isinstance(raw_ev.get("payload"), dict) else {}

    seat_id = raw_ev.get("seat_id")
    target_seats = list(raw_ev.get("target_seats") or [])
    visibility = raw_ev.get("visibility")

    if actual_type == "BOARD_POST":
        msg = raw_ev.get("message") or payload.get("message") or payload.get("content") or ""
        mentions = raw_ev.get("mentions") if raw_ev.get("mentions") is not None else payload.get("mentions", target_seats)
        target_seats = list(mentions or [])
        payload = {**payload, "message": msg, "content": msg, "mentions": target_seats}
        visibility = visibility or "PUBLIC"
    elif actual_type == "WHISPER":
        seat_id = seat_id or raw_ev.get("from_seat")
        to_seats = raw_ev.get("to_seats") if raw_ev.get("to_seats") is not None else payload.get("to_seats", target_seats)
        target_seats = list(to_seats or [])
        msg = raw_ev.get("message") or payload.get("message") or payload.get("content") or ""
        payload = {**payload, "message": msg, "content": msg, "to_seats": target_seats}
        visibility = visibility or "WHISPER"
    elif actual_type == "USER_DM":
        target = raw_ev.get("target_seat") or payload.get("seat_id") or (target_seats[0] if target_seats else "")
        if target and not target_seats:
            target_seats = [target]
        msg = raw_ev.get("message") or raw_ev.get("content") or payload.get("content") or payload.get("message") or ""
        payload = {**payload, "seat_id": target, "content": msg, "message": msg, "from": payload.get("from", "Observer")}
        seat_id = None if seat_id == "Observer" else seat_id
        visibility = visibility or "USER_DM"
    elif actual_type == "OBSERVER_POST":
        msg = raw_ev.get("message") or raw_ev.get("content") or payload.get("content") or payload.get("message") or ""
        mentions = raw_ev.get("mentions") if raw_ev.get("mentions") is not None else payload.get("mentions", target_seats)
        target_seats = list(mentions or [])
        payload = {**payload, "content": msg, "message": msg, "mentions": target_seats}
        seat_id = None
        visibility = visibility or "PUBLIC"
    elif actual_type == "THOUGHT":
        text = raw_ev.get("thought") or raw_ev.get("content") or payload.get("thought") or payload.get("content") or ""
        payload = {**payload, "content": text, "thought": text}
        visibility = visibility or "PRIVATE"
    elif actual_type == "TOOL_CALL":
        tname = raw_ev.get("tool_name") or raw_ev.get("tool") or payload.get("tool_name") or payload.get("tool") or "tool"
        targs = raw_ev.get("arguments") if raw_ev.get("arguments") is not None else payload.get("arguments", {})
        payload = {**payload, "tool_name": tname, "arguments": targs}
        visibility = visibility or "PRIVATE"
    elif actual_type == "TOOL_RESULT":
        tname = raw_ev.get("tool_name") or raw_ev.get("tool") or payload.get("tool_name") or payload.get("tool") or "tool"
        tres = raw_ev.get("result") if raw_ev.get("result") is not None else payload.get("result", {})
        payload = {**payload, "tool_name": tname, "result": tres}
        visibility = visibility or "PRIVATE"
    elif actual_type == "COORDINATOR_PETITION":
        summary = raw_ev.get("summary") or payload.get("summary") or payload.get("message") or ""
        artifacts = raw_ev.get("artifact_paths") if raw_ev.get("artifact_paths") is not None else payload.get("artifact_paths", [])
        payload = {**payload, "summary": summary, "artifact_paths": artifacts}
        visibility = visibility or "PUBLIC"
    elif actual_type == "SEAT_JOINED":
        sid_val = raw_ev.get("seat_id") or payload.get("seat_id") or ""
        dname = raw_ev.get("display_name") or payload.get("display_name") or sid_val
        msg = raw_ev.get("message") or payload.get("message") or f"[ROOM] Seat '{dname}' ({sid_val}) joined the council."
        payload = {
            **payload,
            "seat_id": sid_val,
            "display_name": dname,
            "role_brief": raw_ev.get("role_brief") or payload.get("role_brief", ""),
            "joined_at_seq_id": raw_ev.get("joined_at_seq_id", payload.get("joined_at_seq_id", 0)),
            "message": msg,
        }
        seat_id = "ROOM"
        visibility = visibility or "PUBLIC"
    elif actual_type == "SEAT_REMOVED":
        sid_val = raw_ev.get("seat_id") or payload.get("seat_id") or ""
        reason = raw_ev.get("reason") or payload.get("reason", "")
        msg = raw_ev.get("message") or payload.get("message") or f"[ROOM] Seat '{sid_val}' was removed from the council."
        payload = {
            **payload,
            "seat_id": sid_val,
            "reason": reason,
            "removed_at_seq_id": raw_ev.get("removed_at_seq_id", payload.get("removed_at_seq_id", 0)),
            "message": msg,
        }
        seat_id = "ROOM"
        visibility = visibility or "PUBLIC"
    elif actual_type == "OBSERVER_FILE_DROP":
        fname = raw_ev.get("filename") or payload.get("filename", "")
        msg = payload.get("message") or f"[OBSERVER] Data file dropped: {fname}"
        payload = {**payload, "filename": fname, "message": msg}
        seat_id = seat_id or "OBSERVER_DATA"
        visibility = visibility or "PUBLIC"

    return {
        "seq_id": raw_ev.get("seq_id") or 0,
        "session_id": raw_ev.get("session_id") or event.get("session_id"),
        "wave_id": raw_ev.get("wave_id", 0),
        "seat_id": seat_id,
        "event_type": actual_type,
        "visibility": visibility or "PUBLIC",
        "target_seats": target_seats,
        "payload": payload,
        "git_commit_sha": raw_ev.get("git_commit_sha"),
        "input_tokens": raw_ev.get("input_tokens", 0),
        "cached_tokens": raw_ev.get("cached_tokens", 0),
        "output_tokens": raw_ev.get("output_tokens", 0),
        "cost_usd": raw_ev.get("cost_usd", 0.0),
        "created_at": raw_ev.get("created_at") or now_iso,
    }


def _closing_counts_for_session(session_id: str, event: Dict[str, Any]) -> Tuple[Optional[str], int, Optional[int]]:
    """Resolve closing_initiator_seat_id, agreed_count, and total_active from event or live runtime."""
    initiator = event.get("closing_initiator_seat_id") or event.get("initiator_seat_id")
    agreed = event.get("agreed_count")
    total_active = event.get("total_active")
    if council_manager is not None:
        rt = council_manager.get_council(session_id)
        if rt and hasattr(rt, "engine") and hasattr(rt.engine, "_closing_states"):
            cs = rt.engine._closing_states.get(session_id)
            if cs:
                initiator = initiator or cs.initiator_seat_id
                if agreed is None:
                    agreed = len(cs.agreed_seat_ids)
                if total_active is None:
                    total_active = len(cs.agreed_seat_ids) + len(cs.pending_seat_ids)
    return initiator, 1 if agreed is None else int(agreed), total_active


async def handle_manager_event(event: Dict[str, Any]) -> None:
    """Bridge CouncilManager / CouncilEngine / Watchdog events to WebSocket shapes expected by web_ui/app.js."""
    session_id = event.get("session_id")
    ev_type = event.get("type") or event.get("event_type") or event.get("event")
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()

    if not ev_type:
        if session_id:
            await hub.broadcast_to_session(session_id, event)
        return

    # 1. Pre-wrapped or raw feed events -> {"type": "EVENT", "session_id": sid, "event": {...}}
    if ev_type == "EVENT" or ev_type in _FEED_EVENT_TYPES:
        normalized_ev = _normalize_feed_event(event, ev_type)
        actual_type = normalized_ev["event_type"]
        if _mark_and_check_duplicate_event(session_id, actual_type, normalized_ev.get("seq_id")):
            return

        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "EVENT",
                "session_id": session_id,
                "event": normalized_ev,
            })
            if _should_trigger_stage_reload(normalized_ev):
                await hub.broadcast_stage_reload(session_id)

        if actual_type == "COORDINATOR_PETITION":
            await hub.broadcast_coordinator({
                "type": "ASSISTANCE_PETITION",
                "session_id": session_id,
                "seat_id": normalized_ev.get("seat_id") or "",
                "summary": normalized_ev["payload"].get("summary", ""),
                "artifact_paths": normalized_ev["payload"].get("artifact_paths", []),
                "seq_id": normalized_ev.get("seq_id", 0),
                "timestamp": now_iso,
            })
        elif actual_type in ("SEAT_JOINED", "SEAT_REMOVED"):
            await hub.broadcast_coordinator({
                "type": actual_type,
                "session_id": session_id,
                "seat_id": normalized_ev["payload"].get("seat_id", normalized_ev.get("seat_id")),
                "display_name": normalized_ev["payload"].get("display_name", ""),
                "reason": normalized_ev["payload"].get("reason", ""),
                "seq_id": normalized_ev.get("seq_id", 0),
                "timestamp": now_iso,
            })
        return

    # 2. Live Stage reload
    if ev_type == "STAGE_RELOAD":
        if session_id:
            await hub.broadcast_stage_reload(session_id)
        return

    # 3. Seat status transitions
    if ev_type == "SEAT_STATE":
        if session_id:
            msg_out: Dict[str, Any] = {
                "type": "SEAT_STATE",
                "session_id": session_id,
                "seat_id": event.get("seat_id"),
                "state": event.get("state"),
            }
            if "total_cost_usd" in event and event["total_cost_usd"] is not None:
                msg_out["total_cost_usd"] = event["total_cost_usd"]
            await hub.broadcast_to_session(session_id, msg_out)
        return

    # 4. Session status transitions (engine emits SESSION_STATUS; app.js expects SESSION_STATE / CLOSING_WINDOW / AWAITING_REVIEW)
    if ev_type in ("SESSION_STATUS", "SESSION_STATE"):
        status_val = str(event.get("status", ""))
        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": status_val,
                **{k: v for k, v in event.items() if k not in ("type", "event_type", "session_id", "status")},
            })
            if status_val == "CLOSING_WINDOW":
                initiator, agreed, total_active = _closing_counts_for_session(session_id, event)
                closing_msg: Dict[str, Any] = {
                    "type": "CLOSING_WINDOW",
                    "session_id": session_id,
                    "status": "CLOSING_WINDOW",
                    "closing_initiator_seat_id": initiator,
                    "agreed_count": agreed,
                }
                if total_active is not None:
                    closing_msg["total_active"] = total_active
                await hub.broadcast_to_session(session_id, closing_msg)
                await hub.broadcast_coordinator(closing_msg)
            elif status_val == "AWAITING_REVIEW":
                initiator, agreed, total_active = _closing_counts_for_session(session_id, event)
                review_msg: Dict[str, Any] = {
                    "type": "AWAITING_REVIEW",
                    "session_id": session_id,
                    "status": "AWAITING_REVIEW",
                    "closing_initiator_seat_id": initiator,
                }
                if total_active is not None:
                    review_msg["agreed_count"] = total_active
                    review_msg["total_active"] = total_active
                await hub.broadcast_to_session(session_id, review_msg)
                await hub.broadcast_coordinator(review_msg)
        return

    # 5. Direct CLOSING_WINDOW / AWAITING_REVIEW events
    if ev_type == "CLOSING_WINDOW":
        if session_id:
            initiator, agreed, total_active = _closing_counts_for_session(session_id, event)
            closing_msg = {
                "type": "CLOSING_WINDOW",
                "session_id": session_id,
                "status": "CLOSING_WINDOW",
                "closing_initiator_seat_id": initiator,
                "agreed_count": agreed,
            }
            if total_active is not None:
                closing_msg["total_active"] = total_active
            await hub.broadcast_to_session(session_id, closing_msg)
            await hub.broadcast_coordinator(closing_msg)
        return

    if ev_type in ("AWAITING_REVIEW", "COUNCIL_AWAITING_REVIEW", "HANDOFF_AWAITING_REVIEW"):
        if session_id:
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
            initiator, agreed, total_active = _closing_counts_for_session(
                session_id, {**payload, **event}
            )
            review_msg: Dict[str, Any] = {
                "type": "AWAITING_REVIEW",
                "session_id": session_id,
                "status": "AWAITING_REVIEW",
                "closing_initiator_seat_id": initiator,
                "payload": payload,
            }
            if total_active is not None:
                review_msg["agreed_count"] = total_active
                review_msg["total_active"] = total_active
            elif "agreed_count" in event:
                review_msg["agreed_count"] = event["agreed_count"]
            await hub.broadcast_to_session(session_id, review_msg)
            await hub.broadcast_coordinator(review_msg)
        return

    # 6. Watchdog transitions (BUDGET_PAUSED / QUIET_PARKED)
    if ev_type == "BUDGET_PAUSED":
        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": "BUDGET_PAUSED",
                "message": event.get("message", ""),
                "current_cost_usd": event.get("current_cost_usd"),
                "budget_limit_usd": event.get("budget_limit_usd"),
            })
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "control",
            "text": event.get("message") or f"Budget limit reached for {session_id}; paused.",
            "session_id": session_id,
            "status": "BUDGET_PAUSED",
            "timestamp": now_iso,
        })
        return

    if ev_type == "QUIET_PARKED":
        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": "QUIET_PARKED",
                "message": event.get("message", ""),
            })
        return

    # 7. Council lifecycle completions & room consensus counters
    if ev_type in ("COUNCIL_COMPLETED", "COUNCIL_ENDED"):
        final_status = str(event.get("status") or "COMPLETED")
        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": final_status,
            })
        if ev_type == "COUNCIL_ENDED":
            await hub.broadcast_coordinator({
                "type": "MUTATION_BADGE",
                "type_name": "control",
                "text": f"Council {session_id} ended ({final_status}).",
                "session_id": session_id,
                "status": final_status,
                "timestamp": now_iso,
            })
        return

    if ev_type == "ROOM_EVENT":
        if session_id:
            await hub.broadcast_to_session(session_id, event)
            if event.get("agreed_count") is not None and event.get("total_active") is not None:
                await hub.broadcast_coordinator({
                    "type": "CLOSING_WINDOW",
                    "session_id": session_id,
                    "status": "CLOSING_WINDOW",
                    "agreed_count": event["agreed_count"],
                    "total_active": event["total_active"],
                })
        return

    # 7b. Real-time IPC Firewall pending push
    if ev_type == "FIREWALL_PENDING":
        if session_id:
            await hub.broadcast_to_session(session_id, {
                "type": "FIREWALL_PENDING",
                "session_id": session_id,
                "call_id": event.get("call_id"),
                "request_id": event.get("request_id"),
                "seat_id": event.get("seat_id"),
                "bridge_module": event.get("bridge_module"),
                "action": event.get("action"),
                "reason": event.get("reason", ""),
                "request_summary": event.get("request_summary", {}),
                "timestamp": event.get("timestamp") or now_iso,
            })
        return

    # 8. Coordinator-only cards/badges + fallback forwarding
    if ev_type == "COORDINATOR_MENTION":
        seat_lbl = str(event.get("seat_id") or "Seat")
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "mention",
            "text": f"@{seat_lbl} tagged @coordinator on board (seq #{event.get('seq_id', 0)})",
            "session_id": session_id,
            "seq_id": event.get("seq_id", 0),
            "timestamp": now_iso,
        })
        return

    if ev_type == "MILESTONE_CARD":
        if session_id:
            await hub.broadcast_to_session(session_id, event)
        await hub.broadcast_coordinator(event)
        return

    if ev_type == "BROWSER_HANDOFF_REQUESTED":
        if session_id:
            await hub.broadcast_to_session(session_id, event)
        await hub.broadcast_coordinator(event)
        return

    if ev_type in ("MUTATION_BADGE", "HANDOFF_CARD", "ASSISTANCE_PETITION", "LAUNCH_CARD", "COORDINATOR_MESSAGE"):
        await hub.broadcast_coordinator(event)
        return

    if session_id:
        await hub.broadcast_to_session(session_id, event)


def _ensure_runtime_event_wiring(mgr: Any, runtime: Any) -> None:
    """Ensure runtime's IPCBroker and manager event_broadcaster are wired to handle_manager_event."""
    if runtime is None:
        return
    if getattr(mgr, "event_broadcaster", None) is None:
        mgr.event_broadcaster = handle_manager_event
    sid = runtime.session_id
    broker = getattr(runtime, "ipc_broker", None)
    if broker is not None:
        cb = lambda ev: mgr._broadcast_event(sid, ev)
        if getattr(broker, "event_callback", None) is None:
            if hasattr(broker, "set_event_callback"):
                broker.set_event_callback(cb)
            else:
                broker.event_callback = cb
        bh = getattr(broker, "browser_handler", None)
        if bh is not None and getattr(bh, "handoff_callback", None) is None:
            bh.handoff_callback = cb


def get_council_manager():
    """Retrieve or initialize CouncilManager singleton, adhering to current WORKSPACES_DIR."""
    global council_manager
    from orchestrator.manager import CouncilManager
    if council_manager is None or getattr(council_manager, "workspaces_dir", None) != WORKSPACES_DIR:
        council_manager = CouncilManager(
            base_dir=BASE_DIR,
            workspaces_dir=WORKSPACES_DIR,
            event_broadcaster=handle_manager_event,
        )
    elif getattr(council_manager, "event_broadcaster", None) is None:
        council_manager.event_broadcaster = handle_manager_event
    return council_manager


def get_coordinator():
    """Retrieve or initialize ControlPlaneCoordinator singleton."""
    global control_coordinator
    from orchestrator.coordinator import ControlPlaneCoordinator
    from orchestrator.providers import get_configured_providers, load_env_file

    load_env_file()
    mgr = get_council_manager()

    # Select live configured provider outside pytest unless explicitly overridden
    in_pytest = bool(os.environ.get("PYTEST_CURRENT_TEST"))
    env_provider = os.environ.get("COORDINATOR_PROVIDER", "").strip().lower()
    env_model = os.environ.get("COORDINATOR_MODEL", "").strip()
    configured = get_configured_providers()

    if in_pytest:
        provider_name = "mock"
        model_id = env_model or "claude-3-7-sonnet-latest"
    elif env_provider and (env_provider == "mock" or configured.get(env_provider, False)):
        provider_name = env_provider
        if env_model:
            model_id = env_model
        elif provider_name == "ollama":
            model_id = "glm-5.3"
        elif provider_name == "openai_oauth":
            model_id = "gpt-6.2-sol"
        elif provider_name == "openai":
            model_id = "gpt-4o"
        elif provider_name == "deepseek":
            model_id = "deepseek-chat"
        elif provider_name == "gemini":
            model_id = "gemini-2.0-flash"
        else:
            model_id = "claude-3-7-sonnet-latest"
    elif configured.get("ollama"):
        provider_name = "ollama"
        model_id = env_model or "glm-5.3"
    elif configured.get("anthropic"):
        provider_name = "anthropic"
        model_id = env_model or "claude-3-7-sonnet-latest"
    elif configured.get("openai_oauth"):
        provider_name = "openai_oauth"
        model_id = env_model or "gpt-6.2-sol"
    elif configured.get("openai"):
        provider_name = "openai"
        model_id = env_model or "gpt-4o"
    elif configured.get("gemini"):
        provider_name = "gemini"
        model_id = env_model or "gemini-2.0-flash"
    elif configured.get("deepseek"):
        provider_name = "deepseek"
        model_id = env_model or "deepseek-chat"
    else:
        provider_name = "mock"
        model_id = env_model or "claude-3-7-sonnet-latest"

    if control_coordinator is None or getattr(control_coordinator, "manager", None) != mgr:
        control_coordinator = ControlPlaneCoordinator(
            manager=mgr,
            provider_name=provider_name,
            model_id=model_id,
            arenas_dir=ARENAS_DIR,
        )
    return control_coordinator


# ==============================================================================
# FastAPI Application Configuration
# ==============================================================================

@asynccontextmanager
async def app_lifespan(app: FastAPI):
    # Startup: recover paused/awaiting-review councils
    try:
        mgr = get_council_manager()
        await mgr.startup_recovery()
    except Exception as e:
        print(f"[Warning] CouncilManager startup recovery failed: {e}")
    yield
    # Shutdown: graceful teardown of all active councils & shared HTTP clients
    global council_manager
    if council_manager is not None:
        try:
            await council_manager.shutdown_all()
        except Exception as e:
            print(f"[Warning] CouncilManager shutdown failed: {e}")
    try:
        from orchestrator.providers import close_shared_async_clients
        await close_shared_async_clients()
    except Exception as e:
        print(f"[Warning] Shared async HTTP clients shutdown failed: {e}")


app = FastAPI(
    title="Sovereign Multi-Seat AI Council — Observer God-View API",
    description="Observer God-View server, real-time WebSocket hub, and Live Playground Stage proxy.",
    version="1.0.0",
    lifespan=app_lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=r"^https?://(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$",
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ==============================================================================
# Time-Travel Forking Implementation (Section 7 Spec)
# ==============================================================================

def execute_fork_session(parent_session_id: str, target_seq_id: int, new_session_id: Optional[str] = None, title: Optional[str] = None) -> str:
    """Exact Time-Travel Forking matching Section 7 of Master Architecture Plan."""
    from orchestrator.storage import Storage

    parent_db_path = get_db_path(parent_session_id)
    if not parent_db_path.exists():
        raise HTTPException(status_code=404, detail=f"Parent session {parent_session_id} not found")

    if new_session_id is not None:
        new_session_id = _validate_safe_id(new_session_id, "session_id")
        get_session_dir(new_session_id, create=False)

    storage = Storage(str(parent_db_path), session_id=parent_session_id)
    try:
        return storage.fork_session(
            session_id=parent_session_id,
            target_seq_id=target_seq_id,
            new_session_id=new_session_id,
            new_title=title,
            base_workspace_dir=WORKSPACES_DIR,
        )
    except ValueError as ve:
        status_code = 404 if "not found" in str(ve).lower() else 400
        raise HTTPException(status_code=status_code, detail=str(ve))


# ==============================================================================
# REST API: Sessions Management
# ==============================================================================

def _build_session_summary(db_path: Path, session_id: str, include_extra: bool = False) -> Optional[Dict[str, Any]]:
    """Build consistent session metadata, active seats, config, and closing consensus counts."""
    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        s_row = cur.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()
        if not s_row:
            return None

        seats_rows = cur.execute("SELECT * FROM seats WHERE session_id = ? ORDER BY id ASC", (session_id,)).fetchall()
        event_count = cur.execute("SELECT COUNT(*) FROM events WHERE session_id = ?", (session_id,)).fetchone()[0]
        pending_fw_count = cur.execute(
            "SELECT COUNT(*) FROM ipc_audit_log WHERE session_id = ? AND firewall_decision = 'PENDING_OBSERVER'",
            (session_id,),
        ).fetchone()[0]

        active_seats_rows = [
            r for r in seats_rows
            if ("status" not in r.keys() or r["status"] is None or r["status"] == "ACTIVE")
        ]
        s_keys = s_row.keys()
        closing_initiator = s_row["closing_initiator_seat_id"] if "closing_initiator_seat_id" in s_keys else None
        auto_close = bool(s_row["auto_close_on_handoff"]) if "auto_close_on_handoff" in s_keys and s_row["auto_close_on_handoff"] is not None else False
        config_obj = _safe_json_loads(s_row["config_json"] if "config_json" in s_keys else "{}", {})
        if not isinstance(config_obj, dict):
            config_obj = {}

        agreed_count: Optional[int] = None
        total_active = len(active_seats_rows)
        agreed_seats: List[str] = []
        pending_seats: List[str] = []

        mgr = get_council_manager()
        runtime = mgr.get_council(session_id)
        if runtime and hasattr(runtime, "engine") and hasattr(runtime.engine, "_closing_states"):
            cs = runtime.engine._closing_states.get(session_id)
            if cs:
                closing_initiator = cs.initiator_seat_id
                agreed_count = len(cs.agreed_seat_ids)
                total_active = len(cs.agreed_seat_ids) + len(cs.pending_seat_ids)
                agreed_seats = list(cs.agreed_seat_ids)
                pending_seats = list(cs.pending_seat_ids)

        status_str = s_row["status"]
        if agreed_count is None:
            if status_str == "AWAITING_REVIEW":
                agreed_count = total_active
                agreed_seats = [r["id"] for r in active_seats_rows]
                pending_seats = []
            elif status_str == "CLOSING_WINDOW":
                agreed_set = {closing_initiator} if closing_initiator else set()
                sig_rows = cur.execute(
                    "SELECT seat_id, payload_json FROM events WHERE session_id = ? AND event_type = 'SIGNAL_COORDINATOR' ORDER BY seq_id DESC LIMIT 50",
                    (session_id,),
                ).fetchall()
                for sr in sig_rows:
                    p = _safe_json_loads(sr["payload_json"], {})
                    st = p.get("signal_type") if isinstance(p, dict) else None
                    if st == "OBJECT_TO_CLOSE":
                        break
                    if st in ("OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE") and sr["seat_id"]:
                        agreed_set.add(sr["seat_id"])
                agreed_seats = [r["id"] for r in active_seats_rows if r["id"] in agreed_set]
                pending_seats = [r["id"] for r in active_seats_rows if r["id"] not in agreed_set]
                agreed_count = len(agreed_seats)
            elif status_str == "COMPLETED":
                handoff_exists = cur.execute(
                    "SELECT 1 FROM events WHERE session_id = ? AND event_type = 'HANDOFF' LIMIT 1",
                    (session_id,),
                ).fetchone()
                if handoff_exists or closing_initiator:
                    agreed_count = total_active
                    agreed_seats = [r["id"] for r in active_seats_rows]
                else:
                    agreed_count = 0
                    pending_seats = [r["id"] for r in active_seats_rows]
            else:
                agreed_count = 0
                pending_seats = [r["id"] for r in active_seats_rows]

        seat_dicts = [
            {
                "id": r["id"],
                "display_name": r["display_name"],
                "provider": r["provider"],
                "model_id": r["model_id"],
                "role_brief": r["role_brief"],
                "state": r["state"],
                "status": r["status"] if "status" in r.keys() and r["status"] else "ACTIVE",
                "total_cost_usd": r["total_cost_usd"],
                "last_seen_seq_id": r["last_seen_seq_id"],
                "config": _safe_json_loads(r["config_json"], {}),
            }
            for r in active_seats_rows
        ]

        summary: Dict[str, Any] = {
            "id": s_row["id"],
            "parent_session_id": s_row["parent_session_id"],
            "forked_from_seq_id": s_row["forked_from_seq_id"],
            "title": s_row["title"],
            "objective": s_row["objective"],
            "status": status_str,
            "config": config_obj,
            "budget_limit_usd": s_row["budget_limit_usd"],
            "total_cost_usd": s_row["total_cost_usd"],
            "seat_count": len(active_seats_rows),
            "total_active": total_active,
            "agreed_count": agreed_count,
            "event_count": event_count,
            "created_at": s_row["created_at"],
            "auto_close_on_handoff": auto_close,
            "closing_initiator_seat_id": closing_initiator,
            "lifecycle_mode": s_row["lifecycle_mode"] if "lifecycle_mode" in s_keys else None,
            "max_waves": s_row["max_waves"] if "max_waves" in s_keys else None,
            "max_waves_per_cycle": s_row["max_waves_per_cycle"] if "max_waves_per_cycle" in s_keys else None,
            "cycle_budget_usd": s_row["cycle_budget_usd"] if "cycle_budget_usd" in s_keys else None,
            "seats": seat_dicts,
        }
        if include_extra:
            summary["pending_firewall_count"] = pending_fw_count
            summary["agreed_seats"] = agreed_seats
            summary["pending_seats"] = pending_seats
        return summary


@app.get("/api/sessions")
async def list_sessions() -> List[Dict[str, Any]]:
    """List all created council sessions with high-level stats."""
    def _scan_sessions() -> List[Dict[str, Any]]:
        sessions: List[Dict[str, Any]] = []
        if not WORKSPACES_DIR.exists():
            return sessions

        for item in WORKSPACES_DIR.iterdir():
            if item.is_dir():
                db_path = item / "council.db"
                if db_path.exists():
                    try:
                        summary = _build_session_summary(db_path, item.name, include_extra=False)
                        if summary:
                            sessions.append(summary)
                    except Exception as e:
                        print(f"Error reading session {item.name}: {e}")

        # Sort newest first
        sessions.sort(key=lambda x: x["created_at"], reverse=True)
        return sessions

    return await asyncio.to_thread(_scan_sessions)


_OLLAMA_PERSONA_MODEL_MAP: Dict[str, str] = {
    "anthropic": "kimi-k3.1-pro",
    "openai": "glm-5.3",
    "gemini": "gemma4:31b",
    "deepseek": "deepseek-v4.1-flash",
    "openrouter": "mistral-large-4",
}
_OLLAMA_ROTATION_MODELS: List[str] = [
    "glm-5.3",
    "deepseek-v4.1-flash",
    "kimi-k3.1-pro",
    "gemma4:31b",
    "mistral-large-4",
    "muse-spark-open",
]


def _default_seats_for_configured_providers() -> List[SeatConfig]:
    """Return 3 epistemically diverse seats using currently configured providers."""
    from orchestrator.providers import get_configured_providers

    configured = get_configured_providers()
    if configured.get("ollama") and not (
        configured.get("anthropic") and configured.get("openai") and configured.get("deepseek")
    ):
        return [
            SeatConfig(id="seat_1", display_name="Synthesizer", provider="ollama", model_id="glm-5.3", role_brief="Synthesis and Architecture"),
            SeatConfig(id="seat_2", display_name="Implementer", provider="ollama", model_id="deepseek-v4.1-flash", role_brief="Code Builder and Tool Operator"),
            SeatConfig(id="seat_3", display_name="Auditor", provider="ollama", model_id="kimi-k3.1-pro", role_brief="Adversarial Verification"),
        ]
    return [
        SeatConfig(id="seat_1", display_name="Synthesizer", provider="anthropic", model_id="claude-3-7-sonnet-latest", role_brief="Synthesis and Architecture"),
        SeatConfig(id="seat_2", display_name="Implementer", provider="openai", model_id="gpt-4o", role_brief="Code Builder and Tool Operator"),
        SeatConfig(id="seat_3", display_name="Auditor", provider="deepseek", model_id="deepseek-reasoner", role_brief="Adversarial Verification"),
    ]


def _adapt_arena_seats_to_configured_providers(seats: List[SeatConfig]) -> List[SeatConfig]:
    """Map unconfigured seat providers onto diverse Ollama Cloud models when Ollama is active."""
    from orchestrator.providers import get_configured_providers

    configured = get_configured_providers()
    if not configured.get("ollama"):
        return seats

    used_models: Set[str] = set()
    adapted: List[SeatConfig] = []
    for idx, seat in enumerate(seats):
        prov = (seat.provider or "").lower()
        canonical_prov = "openai_oauth" if prov in ("openai_oauth", "openai-oauth", "chatgpt_oauth", "chatgpt-oauth", "chatgpt", "codex_oauth", "codex") else prov
        if configured.get(canonical_prov) or prov in ("mock", "test", "ollama", "ollama_cloud", "ollama-cloud", "local"):
            adapted.append(seat)
            continue

        candidate = _OLLAMA_PERSONA_MODEL_MAP.get(prov)
        if not candidate or candidate in used_models:
            candidate = next(
                (m for m in _OLLAMA_ROTATION_MODELS if m not in used_models),
                _OLLAMA_ROTATION_MODELS[idx % len(_OLLAMA_ROTATION_MODELS)],
            )
        used_models.add(candidate)
        adapted.append(
            SeatConfig(
                id=seat.id,
                display_name=seat.display_name,
                provider="ollama",
                model_id=candidate,
                role_brief=seat.role_brief,
                config=seat.config,
            )
        )
    return adapted


@app.post("/api/sessions")
async def create_session(req: CreateSessionRequest) -> Dict[str, Any]:
    """Create a new session, initializing workspace, Git commit, MCP stubs, and seats."""
    from orchestrator.coordinator import SovereigntyLinter
    from orchestrator.git_ledger import GitLedger
    from orchestrator.manager import normalize_session_config
    from orchestrator.mcp_gateway import mcp_gateway

    seats_to_insert = list(req.seats)
    arena_initial_files: Dict[str, str] = {}
    arena_config: Dict[str, Any] = {}

    # If arena_id specified, validate strictly and populate seats, config, and initial files
    if req.arena_id is not None and str(req.arena_id).strip() != "":
        clean_arena_id = _validate_safe_id(req.arena_id, "arena_id")
        arenas_root = ARENAS_DIR.resolve()
        arena_file = (arenas_root / f"{clean_arena_id}.json").resolve()
        try:
            arena_file.relative_to(arenas_root)
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid arena ID")
        if not arena_file.exists():
            raise HTTPException(status_code=404, detail=f"Arena '{clean_arena_id}' not found")
        try:
            arena_data = await asyncio.to_thread(
                lambda: json.loads(arena_file.read_text(encoding="utf-8"))
            )
        except Exception as e:
            logger.exception("Failed to parse arena config '%s': %s", clean_arena_id, e)
            raise HTTPException(status_code=500, detail="Failed to parse arena config.")

        if not seats_to_insert:
            seats_to_insert = [SeatConfig(**s) for s in arena_data.get("seats", [])]
            if not os.environ.get("PYTEST_CURRENT_TEST"):
                seats_to_insert = _adapt_arena_seats_to_configured_providers(seats_to_insert)
        if "title" not in req.model_fields_set or req.title is None or not str(req.title).strip():
            req.title = arena_data.get("title", req.title)
        if "objective" not in req.model_fields_set or req.objective is None or not str(req.objective).strip():
            req.objective = arena_data.get("objective", req.objective)
        if isinstance(arena_data.get("initial_files"), dict):
            arena_initial_files = arena_data["initial_files"]
        if isinstance(arena_data.get("config"), dict):
            arena_config = arena_data["config"]

    if req.title is None or not str(req.title).strip():
        req.title = "New Sovereign Council"
    if req.objective is None or not str(req.objective).strip():
        req.objective = "Collaborate and solve objectives autonomously."

    # Fallback default seats if still empty
    if not seats_to_insert:
        seats_to_insert = _default_seats_for_configured_providers()

    # Validate seat IDs and check duplicates
    seen_seat_ids: Set[str] = set()
    validated_seats: List[SeatConfig] = []
    for seat in seats_to_insert:
        clean_seat_id = _validate_safe_id(seat.id, "seat_id")
        if clean_seat_id in seen_seat_ids:
            raise HTTPException(status_code=400, detail=f"Duplicate seat_id '{clean_seat_id}'")
        seen_seat_ids.add(clean_seat_id)
        if clean_seat_id != seat.id:
            seat = seat.model_copy(update={"id": clean_seat_id})
        validated_seats.append(seat)

    # Enforce SovereigntyLinter on objective and seat briefs
    valid_spec, lint_issues = SovereigntyLinter.lint_council_spec(
        req.objective,
        [s.model_dump() for s in validated_seats],
    )
    if not valid_spec:
        raise HTTPException(
            status_code=400,
            detail=f"Sovereignty violation: {'; '.join(lint_issues)}",
        )

    # Merge & normalize arena + request config (including firewall_policy presets and thinking_level)
    merged_raw_config = {**arena_config, **(req.config or {})}
    if req.thinking_level:
        merged_raw_config["thinking_level"] = req.thinking_level
    session_cfg, _fw_policy = normalize_session_config(merged_raw_config)

    # Validate all initial_files relative paths via .resolve().relative_to(...) before writing
    session_id = f"council_{uuid.uuid4().hex[:8]}"
    sdir = get_session_dir(session_id, create=False)
    shared_dir = (sdir / "shared").resolve()
    merged_initial_files = {**arena_initial_files, **(req.initial_files or {})}
    validated_files: List[Tuple[Path, str]] = []
    for rel_path, content in merged_initial_files.items():
        if not isinstance(rel_path, str) or not rel_path.strip() or "\x00" in rel_path or "\\" in rel_path:
            raise HTTPException(status_code=400, detail=f"Invalid initial file path: {rel_path}")
        raw_rel = rel_path.strip()
        if raw_rel.startswith("/"):
            raise HTTPException(status_code=400, detail=f"Initial file path must be relative: {rel_path}")
        sub_rel = raw_rel[len("shared/"):] if raw_rel.startswith("shared/") else raw_rel
        if not sub_rel or sub_rel.startswith("/"):
            raise HTTPException(status_code=400, detail=f"Invalid initial file path: {rel_path}")
        target_path = (shared_dir / sub_rel).resolve()
        try:
            rel_to_shared = target_path.relative_to(shared_dir)
        except ValueError:
            raise HTTPException(
                status_code=400,
                detail=f"Initial file path '{rel_path}' escapes shared directory",
            )
        if ".git" in rel_to_shared.parts:
            raise HTTPException(
                status_code=400,
                detail=f"Initial file path '{rel_path}' cannot target .git internals",
            )
        validated_files.append((target_path, str(content)))

    from orchestrator.storage import validate_lifecycle_config
    try:
        lc = validate_lifecycle_config(
            req.lifecycle_mode,
            max_waves=req.max_waves,
            max_waves_per_cycle=req.max_waves_per_cycle,
            cycle_budget_usd=req.cycle_budget_usd,
            require_mode=True,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    def _provision_disk_and_db() -> None:
        init_workspace_dirs(session_id)
        init_session_db(session_id)
        db_path = get_db_path(session_id)

        if validated_files:
            for fpath, content in validated_files:
                fpath.parent.mkdir(parents=True, exist_ok=True)
                fpath.write_text(content, encoding="utf-8")
            try:
                GitLedger(shared_dir).auto_commit(
                    seat_id="OBSERVER_DATA",
                    message="Initialize workspace with starter files",
                )
            except Exception as e:
                print(f"[Warning] Git auto_commit for initial files skipped in {session_id}: {e}")

        with open_db_conn(db_path, immediate=True) as conn:
            cursor = conn.cursor()
            cursor.execute("""
                INSERT INTO sessions (
                    id, title, objective, status, config_json, budget_limit_usd, total_cost_usd,
                    lifecycle_mode, max_waves, max_waves_per_cycle, cycle_budget_usd
                )
                VALUES (?, ?, ?, 'PAUSED', ?, ?, 0.0, ?, ?, ?, ?)
            """, (
                session_id,
                req.title,
                req.objective,
                json.dumps(session_cfg),
                req.budget_limit_usd,
                lc["lifecycle_mode"],
                lc["max_waves"],
                lc["max_waves_per_cycle"],
                lc["cycle_budget_usd"],
            ))

            for seat in validated_seats:
                (sdir / "private" / seat.id / ".logs").mkdir(parents=True, exist_ok=True)
                cursor.execute("""
                    INSERT INTO seats (id, session_id, display_name, provider, model_id, role_brief, state, config_json)
                    VALUES (?, ?, ?, ?, ?, ?, 'PARKED', ?)
                """, (
                    seat.id,
                    session_id,
                    seat.display_name,
                    seat.provider,
                    seat.model_id,
                    seat.role_brief,
                    json.dumps(seat.config),
                ))

            cursor.execute("""
                INSERT INTO events (session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json)
                VALUES (?, 0, NULL, 'SYSTEM_NOTE', 'PUBLIC', '[]', ?)
            """, (
                session_id,
                json.dumps({"message": f"Council session initialized with objective: {req.objective}"}),
            ))
            conn.commit()

    await asyncio.to_thread(_provision_disk_and_db)

    try:
        await mcp_gateway.compile_all_stubs(sdir / "bridge_stubs")
    except Exception as e:
        print(f"[Warning] MCP stub compilation skipped for {session_id}: {e}")

    return {"status": "ok", "session_id": session_id, "title": req.title}


@app.get("/api/sessions/{session_id}")
async def get_session(session_id: str) -> Dict[str, Any]:
    """Get complete session metadata, status, seats, and live spend."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    summary = await asyncio.to_thread(_build_session_summary, db_path, session_id, True)
    if not summary:
        raise HTTPException(status_code=404, detail="Session not found")
    return summary


@app.delete("/api/sessions/{session_id}")
async def delete_session(session_id: str) -> Dict[str, Any]:
    """Stop any live runtime and permanently delete a council workspace from disk."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    mgr = get_council_manager()
    try:
        result = await mgr.delete_council(clean_sid)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Session not found")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("Failed to delete session '%s': %s", clean_sid, e)
        raise HTTPException(status_code=500, detail="Failed to delete council.")

    await hub.broadcast_coordinator({
        "type": "COUNCIL_DELETED",
        "session_id": clean_sid,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    })
    return result


@app.post("/api/sessions/{session_id}/pause")
async def pause_session(session_id: str) -> Dict[str, Any]:
    """Pause session autonomous event loop."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if runtime:
        _ensure_runtime_event_wiring(mgr, runtime)
        await mgr.pause_council(session_id)
    else:
        def _mark_paused() -> None:
            with open_db_conn(db_path, immediate=True) as conn:
                conn.execute("UPDATE sessions SET status = 'PAUSED' WHERE id = ?", (session_id,))
                conn.commit()
        await asyncio.to_thread(_mark_paused)
        await hub.broadcast_to_session(session_id, {
            "type": "SESSION_STATE",
            "session_id": session_id,
            "status": "PAUSED",
        })
    return {"status": "ok", "session_status": "PAUSED"}


@app.post("/api/sessions/{session_id}/resume")
async def resume_session(session_id: str) -> Dict[str, Any]:
    """Resume session autonomous event loop without immediate false QUIET_PARKED re-park."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    actual_status = "RUNNING"
    if runtime:
        _ensure_runtime_event_wiring(mgr, runtime)
        sess = await runtime.storage.get_session(session_id)
        pre_status = getattr(sess, "status", "PAUSED") if sess else "PAUSED"
        budget_ok = not (
            sess and getattr(sess, "budget_limit_usd", 0.0) > 0
            and getattr(sess, "total_cost_usd", 0.0) >= getattr(sess, "budget_limit_usd", 0.0)
        )
        # Wake active parked seats before start_session if resuming an established session
        # with no queued waves, preventing instant QUIET_PARKED re-park.
        if (
            budget_ok
            and pre_status in ("PAUSED", "QUIET_PARKED", "RUNNING")
            and runtime.engine._pending_waves_count(session_id) == 0
        ):
            events = await runtime.storage.get_events(session_id=session_id)
            has_activity = any(
                getattr(e, "event_type", "") in ("BOARD_POST", "WHISPER", "THOUGHT", "TOOL_CALL")
                for e in events
            )
            if has_activity or runtime.engine._current_wave_ids.get(session_id, 0) > 0:
                seats = await runtime.storage.list_seats(session_id=session_id)
                active_ids = [
                    getattr(s, "id", "")
                    for s in seats
                    if getattr(s, "id", "")
                    and getattr(s, "status", "ACTIVE") != "REMOVED"
                    and not runtime.engine.is_seat_removed(session_id, getattr(s, "id", ""))
                ]
                if active_ids:
                    runtime.engine.queue_seat_wake(session_id, active_ids)

        resumed = await mgr.resume_council(session_id)
        actual_status = await runtime.get_status()
        if not resumed:
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": actual_status,
            })
    else:
        def _mark_running() -> None:
            with open_db_conn(db_path, immediate=True) as conn:
                conn.execute("UPDATE sessions SET status = 'RUNNING' WHERE id = ?", (session_id,))
                conn.commit()
        await asyncio.to_thread(_mark_running)
        await hub.broadcast_to_session(session_id, {
            "type": "SESSION_STATE",
            "session_id": session_id,
            "status": actual_status,
        })

    return {"status": "ok", "session_status": actual_status}


@app.post("/api/sessions/{session_id}/step")
async def step_session(session_id: str) -> Dict[str, Any]:
    """Execute a single wave / step."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    post_status = "PAUSED"
    if runtime:
        _ensure_runtime_event_wiring(mgr, runtime)
        await mgr.step_council(session_id)
        post_status = await runtime.get_status()
    else:
        await hub.broadcast_to_session(session_id, {
            "type": "SESSION_STATE",
            "session_id": session_id,
            "status": post_status,
        })

    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STEP",
        "session_id": session_id,
    })
    return {"status": "ok", "message": "Step triggered", "session_status": post_status}


@app.post("/api/sessions/{session_id}/fork")
async def fork_session(session_id: str, req: ForkSessionRequest) -> Dict[str, Any]:
    """Time-travel fork at target_seq_id, synchronizing active wave locks and registering the forked runtime."""
    parent_db_path = get_db_path(session_id)
    if not parent_db_path.exists():
        raise HTTPException(status_code=404, detail=f"Parent session {session_id} not found")

    clean_new_sid = _validate_safe_id(req.new_session_id, "session_id") if req.new_session_id is not None else None
    mgr = get_council_manager()
    parent_rt = await mgr.ensure_runtime(session_id)

    if parent_rt is not None:
        async with parent_rt.roster_lock:
            wave_lock = parent_rt.engine._active_wave_locks.get(session_id)
            if wave_lock is not None:
                async with wave_lock:
                    new_sid = await asyncio.to_thread(
                        execute_fork_session,
                        session_id,
                        req.target_seq_id,
                        clean_new_sid,
                        req.title,
                    )
            else:
                new_sid = await asyncio.to_thread(
                    execute_fork_session,
                    session_id,
                    req.target_seq_id,
                    clean_new_sid,
                    req.title,
                )
    else:
        new_sid = await asyncio.to_thread(
            execute_fork_session,
            session_id,
            req.target_seq_id,
            clean_new_sid,
            req.title,
        )

    forked_rt = await mgr.ensure_runtime(new_sid)
    _ensure_runtime_event_wiring(mgr, forked_rt)

    return {
        "status": "ok",
        "parent_session_id": session_id,
        "forked_session_id": new_sid,
        "target_seq_id": req.target_seq_id,
    }


# ==============================================================================
# REST API: v2.1 Upward Handoff & Hot Mutation Endpoints
# ==============================================================================

@app.post("/api/sessions/{session_id}/handoff/resolve")
async def resolve_handoff(session_id: str, req: HandoffResolveRequest) -> Dict[str, Any]:
    """Resolve executive handoff: accept & archive or reopen with note."""
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)

    if req.action == "accept":
        res = await mgr.end_council(session_id, mode="graceful", generate_debrief=True)
        return {"status": "ok", "session_status": "COMPLETED", "debrief": res}
    elif req.action == "reopen":
        note_str = (req.note or "").strip()
        if not note_str:
            seats = await runtime.storage.list_seats(session_id=session_id)
            active_ids = [
                getattr(s, "id", "")
                for s in seats
                if getattr(s, "id", "")
                and getattr(s, "status", "ACTIVE") != "REMOVED"
                and not runtime.engine.is_seat_removed(session_id, getattr(s, "id", ""))
            ]
            if active_ids:
                runtime.engine.queue_seat_wake(session_id, active_ids)

        await mgr.control_council(session_id, "reopen", value=req.note)
        actual_status = await runtime.get_status()
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "control",
            "text": f"Council {session_id} reopened with note: {req.note or 'No note'}",
            "session_id": session_id,
        })
        return {"status": "ok", "session_status": actual_status, "note": req.note}
    else:
        raise HTTPException(status_code=400, detail="Action must be 'accept' or 'reopen'")


@app.post("/api/sessions/{session_id}/handoff/generate")
async def generate_handoff_endpoint(
    session_id: str,
    mark_awaiting_review: bool = Query(False),
) -> Dict[str, Any]:
    """Generate a read-only Executive Handoff / Synthesis Card on demand (works from QUIET_PARKED)."""
    clean_session_id = _validate_safe_id(session_id, "session_id")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)
    try:
        card = await mgr.generate_handoff_now(
            clean_session_id,
            mark_awaiting_review=mark_awaiting_review,
            reason="observer_requested",
        )
        return {"status": "ok", "handoff": card}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.exception("Failed to generate handoff for session '%s': %s", clean_session_id, e)
        raise HTTPException(status_code=500, detail="Failed to generate handoff card.")


@app.post("/api/sessions/{session_id}/seats/hot-add")
async def hot_add_seat(session_id: str, req: HotAddSeatRequest) -> Dict[str, Any]:
    """Hot-add a seat dynamically to a running or active council."""
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)
    seat_cfg = dict(req.config or {})
    if req.thinking_level:
        seat_cfg["thinking_level"] = req.thinking_level
    try:
        seat_info = await mgr.add_seat(
            session_id=session_id,
            display_name=req.display_name,
            provider=req.provider,
            model_id=req.model_id,
            role_brief=req.role_brief,
            config=seat_cfg,
            onboarding_mode=req.onboarding_mode,
        )
        return {"status": "ok", "seat": seat_info}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.exception("Failed to hot-add seat to session '%s': %s", session_id, e)
        raise HTTPException(status_code=500, detail="Failed to hot-add seat.")


@app.post("/api/sessions/{session_id}/thinking")
async def set_session_thinking_level(session_id: str, req: SetThinkingLevelRequest) -> Dict[str, Any]:
    """Update council-wide default thinking_level or a specific seat's thinking_level."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)
    try:
        res = await mgr.update_thinking_level(
            session_id=session_id,
            thinking_level=req.thinking_level,
            seat_id=req.seat_id,
        )
        return {"status": "ok", **res}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.exception("Failed to update thinking level for session '%s': %s", session_id, e)
        raise HTTPException(status_code=500, detail="Failed to update thinking level.")


@app.post("/api/sessions/{session_id}/config")
async def update_session_config_endpoint(session_id: str, req: UpdateSessionConfigRequest) -> Dict[str, Any]:
    """Update mutable council runtime config (e.g., max_tool_steps_per_turn, thinking_level)."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)
    updates = {k: v for k, v in req.model_dump().items() if v is not None}
    try:
        res = await mgr.update_session_config(session_id=session_id, updates=updates)
        return {"status": "ok", **res}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        logger.exception("Failed to update session config for session '%s': %s", session_id, e)
        raise HTTPException(status_code=500, detail="Failed to update session config.")


@app.post("/api/sessions/{session_id}/seats/{seat_id}/hot-remove")
async def hot_remove_seat(session_id: str, seat_id: str, req: HotRemoveSeatRequest = HotRemoveSeatRequest()) -> Dict[str, Any]:
    """Hot-remove (retire) a seat dynamically from an active council."""
    clean_seat_id = _validate_safe_id(seat_id, "seat_id")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)
    try:
        res = await mgr.remove_seat(session_id=session_id, seat_id=clean_seat_id, reason=req.reason or "")
        return {"status": "ok", "result": res}
    except ValueError as ve:
        status_code = 404 if "not found" in str(ve).lower() else 400
        raise HTTPException(status_code=status_code, detail=str(ve))
    except Exception as e:
        logger.exception("Failed to remove seat '%s' from session '%s': %s", clean_seat_id, session_id, e)
        raise HTTPException(status_code=500, detail="Failed to remove seat.")


# ==============================================================================
# REST API: Coordinator Command Plane Endpoints
# ==============================================================================

async def _build_launch_card_from_tool_call(
    tc: Dict[str, Any],
    mgr: Any,
    fallback_new_sids: List[str],
) -> Dict[str, Any]:
    """Build a rich LAUNCH_CARD payload including session_id, name, objective, seats, and budget_usd."""
    targs = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}
    tc_res = tc.get("result") if isinstance(tc.get("result"), dict) else {}

    sid = tc_res.get("session_id")
    if not sid and fallback_new_sids:
        target_name = targs.get("name") or targs.get("title")
        matched_idx = None
        if target_name:
            for idx, cand_sid in enumerate(fallback_new_sids):
                rt = mgr.get_council(cand_sid)
                if rt and rt.name == target_name:
                    matched_idx = idx
                    break
        sid = fallback_new_sids.pop(matched_idx if matched_idx is not None else 0)

    runtime = mgr.get_council(sid) if sid else None

    seats_data = tc_res.get("seats")
    if not seats_data and runtime is not None:
        try:
            seat_recs = await runtime.storage.list_seats(session_id=sid)
            seats_data = [
                {
                    "id": s.id,
                    "display_name": s.display_name,
                    "provider": s.provider,
                    "model_id": s.model_id,
                    "role_brief": s.role_brief,
                    "state": s.state,
                    "status": getattr(s, "status", "ACTIVE"),
                }
                for s in seat_recs
                if getattr(s, "status", "ACTIVE") == "ACTIVE"
            ]
        except Exception:
            seats_data = []
    if not seats_data:
        seats_data = list(targs.get("seats") or [])

    name_val = (
        tc_res.get("name")
        or targs.get("name")
        or targs.get("title")
        or (runtime.name if runtime else None)
        or "New Council"
    )
    objective_val = (
        tc_res.get("objective")
        or targs.get("objective")
        or (runtime.objective if runtime else "")
    )
    budget_raw = tc_res.get("budget_usd")
    if budget_raw is None:
        budget_raw = targs.get("budget_usd", targs.get("budget_limit_usd"))
    if budget_raw is None and runtime is not None:
        budget_raw = runtime.budget_usd
    budget_val = float(budget_raw if budget_raw is not None else 10.0)

    rich_card: Dict[str, Any] = {
        "status": tc_res.get("status") or (runtime.status if runtime else "RUNNING"),
        "session_id": sid,
        "name": name_val,
        "title": name_val,
        "objective": objective_val,
        "budget_usd": budget_val,
        "budget_limit_usd": budget_val,
        "seats": seats_data,
        "seat_count": len(seats_data),
        "auto_close_on_handoff": bool(
            tc_res.get("auto_close_on_handoff", targs.get("auto_close_on_handoff", False))
        ),
        "lifecycle_mode": tc_res.get("lifecycle_mode") or targs.get("lifecycle_mode"),
        "max_waves": tc_res.get("max_waves") or targs.get("max_waves"),
        "max_waves_per_cycle": tc_res.get("max_waves_per_cycle") or targs.get("max_waves_per_cycle"),
        "cycle_budget_usd": tc_res.get("cycle_budget_usd") or targs.get("cycle_budget_usd"),
    }
    tc["result"] = rich_card
    return rich_card


async def _run_coordinator_turn(message: str, active_session_id: Optional[str]) -> Dict[str, Any]:
    """Execute a ControlPlaneCoordinator turn and broadcast rich messages, launch cards, and mutation badges."""
    coord = get_coordinator()
    mgr = get_council_manager()
    pre_sids = set(mgr.councils.keys())

    result = await coord.process_user_message(message, active_session_id)
    now_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()

    new_sids = [sid for sid in mgr.councils.keys() if sid not in pre_sids]
    launch_cards: List[Dict[str, Any]] = []
    created_session_ids: List[str] = []
    mutation_badges: List[Dict[str, Any]] = []

    for tc in result.get("tool_calls", []):
        tname = tc.get("name")
        targs = tc.get("arguments") if isinstance(tc.get("arguments"), dict) else {}
        tc_res = tc.get("result") if isinstance(tc.get("result"), dict) else {}
        if tname == "create_council" and tc_res.get("status") == "created":
            rich_card = await _build_launch_card_from_tool_call(tc, mgr, new_sids)
            launch_cards.append(rich_card)
            if rich_card.get("session_id"):
                created_session_ids.append(rich_card["session_id"])
        elif tname == "control_council" and tc_res.get("status") != "error":
            action_name = targs.get("action") or "control"
            mutation_badges.append({
                "type": "MUTATION_BADGE",
                "type_name": "control",
                "text": f"Executed tool: control_council ({action_name})",
                "session_id": targs.get("session_id") or active_session_id,
                "details": targs,
                "result": tc_res,
                "timestamp": now_iso,
            })
        elif tname == "relay_user_dm" and tc_res.get("status") in ("relayed", "broadcasted"):
            tgt_label = tc_res.get("target_seat_id") or "council"
            mutation_badges.append({
                "type": "MUTATION_BADGE",
                "type_name": "dm" if tc_res.get("status") == "relayed" else "control",
                "text": f"Coordinator sent {tc_res.get('status')} message -> {tgt_label}",
                "session_id": targs.get("session_id") or active_session_id,
                "details": targs,
                "result": tc_res,
                "timestamp": now_iso,
            })

    created_sid = created_session_ids[-1] if created_session_ids else result.get("created_session_id")
    result["created_session_id"] = created_sid
    result["launch_cards"] = launch_cards
    resolved_active_sid = created_sid or active_session_id

    # Broadcast coordinator message to WebSocket listeners
    await hub.broadcast_coordinator({
        "type": "COORDINATOR_MESSAGE",
        "role": "coordinator",
        "content": result.get("response", ""),
        "tool_calls": result.get("tool_calls", []),
        "cost_usd": result.get("cost_usd", 0.0),
        "active_session_id": resolved_active_sid,
        "created_session_id": created_sid,
        "launch_cards": launch_cards,
        "timestamp": now_iso,
    })

    for card in launch_cards:
        await hub.broadcast_coordinator({
            "type": "LAUNCH_CARD",
            "card": card,
            "result": card,
            "session_id": card.get("session_id"),
            "timestamp": now_iso,
        })

    for badge in mutation_badges:
        await hub.broadcast_coordinator(badge)

    return result


@app.post("/api/coordinator/message")
async def post_coordinator_message(req: CoordinatorMessageRequest) -> Dict[str, Any]:
    """Process message through ControlPlaneCoordinator."""
    return await _run_coordinator_turn(req.message, req.active_session_id)


@app.post("/api/coordinator/config")
async def update_coordinator_config(req: CoordinatorConfigRequest) -> Dict[str, Any]:
    """Update Coordinator control-plane configuration (e.g. thinking_level)."""
    coord = get_coordinator()
    level = coord.set_thinking_level(req.thinking_level)
    payload = {
        "type": "COORDINATOR_CONFIG_UPDATED",
        "provider": coord.provider_name,
        "model_id": coord.model_id,
        "thinking_level": level,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    await hub.broadcast_coordinator(payload)
    return {
        "status": "ok",
        "provider": coord.provider_name,
        "model_id": coord.model_id,
        "thinking_level": level,
    }


@app.get("/api/coordinator/history")
async def get_coordinator_history(
    active_session_id: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=200),
    all_sessions: bool = Query(True),
) -> List[Dict[str, Any]]:
    """Retrieve coordinator conversation history from coordinator_messages."""
    coord = get_coordinator()
    return await coord.get_history(active_session_id=active_session_id, limit=limit, all_sessions=all_sessions)


# ==============================================================================
# REST API: Arenas
# ==============================================================================

@app.get("/api/arenas")
async def list_arenas() -> List[Dict[str, Any]]:
    """List all starter arena templates."""
    arenas: List[Dict[str, Any]] = []
    if not ARENAS_DIR.exists():
        return arenas

    for p in sorted(ARENAS_DIR.glob("*.json")):
        try:
            data = json.loads(p.read_text())
            raw_seats = data.get("seats", [])
            if not os.environ.get("PYTEST_CURRENT_TEST"):
                seat_models = _adapt_arena_seats_to_configured_providers([SeatConfig(**s) for s in raw_seats])
                raw_seats = [s.model_dump() for s in seat_models]
            arenas.append({
                "id": data.get("id", p.stem),
                "name": data.get("name", p.stem),
                "title": data.get("title", ""),
                "description": data.get("description", ""),
                "objective": data.get("objective", ""),
                "budget_limit_usd": data.get("budget_limit_usd", 10.0),
                "config": data.get("config", {}),
                "seat_count": len(raw_seats),
                "seats": raw_seats,
            })
        except Exception as e:
            print(f"Error loading arena {p}: {e}")
    return arenas


@app.get("/api/arenas/{arena_id}")
async def get_arena(arena_id: str) -> Dict[str, Any]:
    """Get full arena configuration by id."""
    clean_arena_id = _validate_safe_id(arena_id, "arena_id")
    arenas_root = ARENAS_DIR.resolve()
    arena_file = (arenas_root / f"{clean_arena_id}.json").resolve()
    try:
        arena_file.relative_to(arenas_root)
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid arena ID")
    if not arena_file.exists():
        raise HTTPException(status_code=404, detail="Arena not found")
    try:
        data = await asyncio.to_thread(lambda: json.loads(arena_file.read_text(encoding="utf-8")))
        raw_seats = data.get("seats", [])
        if raw_seats and not os.environ.get("PYTEST_CURRENT_TEST"):
            seat_models = _adapt_arena_seats_to_configured_providers([SeatConfig(**s) for s in raw_seats])
            data["seats"] = [s.model_dump() for s in seat_models]
        return data
    except Exception as e:
        logger.exception("Failed to parse arena config '%s': %s", clean_arena_id, e)
        raise HTTPException(status_code=500, detail="Failed to parse arena config.")


@app.get("/api/models")
async def list_models_endpoint() -> Dict[str, Any]:
    """Return configured providers, available models (including Ollama Cloud & OpenAI OAuth), and coordinator target."""
    from orchestrator.coordinator import list_available_models_async
    from orchestrator.providers import get_configured_providers

    coord = get_coordinator()
    models = await list_available_models_async()
    return {
        "configured_providers": get_configured_providers(),
        "coordinator": {
            "provider": coord.provider_name,
            "model_id": coord.model_id,
            "thinking_level": getattr(coord, "thinking_level", "high"),
        },
        "models": models,
    }


# ==============================================================================
# REST API: OpenAI ChatGPT Subscription OAuth (PKCE)
# ==============================================================================

class OpenAIOAuthCompleteRequest(BaseModel):
    callback_url_or_code: str = Field(..., min_length=1)
    state: Optional[str] = None


class OpenAIOAuthImportRequest(BaseModel):
    path: Optional[str] = None


@app.get("/api/auth/openai/status")
async def openai_oauth_status() -> Dict[str, Any]:
    """Return secret-free OpenAI subscription OAuth connection status."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    return await asyncio.to_thread(get_openai_oauth_manager().status)


@app.post("/api/auth/openai/start")
async def openai_oauth_start() -> Dict[str, Any]:
    """Start OpenAI Codex PKCE OAuth flow and loopback callback listener (port 1455)."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    return await asyncio.to_thread(get_openai_oauth_manager().start_login, True)


@app.post("/api/auth/openai/complete")
async def openai_oauth_complete(req: OpenAIOAuthCompleteRequest) -> Dict[str, Any]:
    """Complete pending OAuth flow from a pasted callback URL or authorization code."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    try:
        return await get_openai_oauth_manager().complete_login(
            callback_url_or_code=req.callback_url_or_code,
            expected_state=req.state,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("OpenAI OAuth completion failed: %s", exc)
        raise HTTPException(status_code=502, detail="OpenAI OAuth completion failed.")


@app.post("/api/auth/openai/import-codex")
async def openai_oauth_import_codex() -> Dict[str, Any]:
    """Import existing Codex CLI OAuth credentials from ~/.codex/auth.json."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    try:
        return await asyncio.to_thread(get_openai_oauth_manager().import_codex_auth, None)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("Failed to import Codex auth: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to import Codex auth.")


@app.post("/api/auth/openai/refresh")
async def openai_oauth_refresh() -> Dict[str, Any]:
    """Manually refresh the stored OpenAI OAuth access token."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    mgr = get_openai_oauth_manager()
    try:
        await mgr.refresh_tokens()
        return await asyncio.to_thread(mgr.status)
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("OpenAI OAuth refresh failed: %s", exc)
        raise HTTPException(status_code=502, detail="OpenAI OAuth refresh failed.")


@app.post("/api/auth/openai/disconnect")
async def openai_oauth_disconnect() -> Dict[str, Any]:
    """Remove local OpenAI OAuth credentials and cancel any pending login listener."""
    from orchestrator.openai_oauth import get_openai_oauth_manager
    return await asyncio.to_thread(get_openai_oauth_manager().disconnect)


class LaunchArenaRequest(BaseModel):
    lifecycle_mode: Optional[str] = None
    max_waves: Optional[int] = Field(default=None, ge=1)
    max_waves_per_cycle: Optional[int] = Field(default=None, ge=1)
    cycle_budget_usd: Optional[float] = Field(default=None, gt=0.0)


@app.post("/api/arenas/{arena_id}/launch")
async def launch_arena(
    arena_id: str,
    adapt: bool = Query(True),
    lifecycle_mode: Optional[str] = Query(None),
    req_body: Optional[LaunchArenaRequest] = None,
) -> Dict[str, Any]:
    """Launch a new session pre-configured with the arena (requires explicit lifecycle_mode)."""
    arena = await get_arena(arena_id)
    seats = [SeatConfig(**s) for s in arena.get("seats", [])]
    if adapt and not os.environ.get("PYTEST_CURRENT_TEST"):
        seats = _adapt_arena_seats_to_configured_providers(seats)
    eff_mode = (req_body.lifecycle_mode if req_body and req_body.lifecycle_mode else None) or lifecycle_mode
    req = CreateSessionRequest(
        title=arena.get("title", f"Arena {arena_id}"),
        objective=arena.get("objective", ""),
        arena_id=arena_id,
        budget_limit_usd=arena.get("budget_limit_usd", 15.0),
        lifecycle_mode=eff_mode,
        max_waves=req_body.max_waves if req_body else None,
        max_waves_per_cycle=req_body.max_waves_per_cycle if req_body else None,
        cycle_budget_usd=req_body.cycle_budget_usd if req_body else None,
        config=arena.get("config", {}),
        seats=seats,
    )
    return await create_session(req)


# ==============================================================================
# REST API: Events & Observer Communications
# ==============================================================================

@app.get("/api/sessions/{session_id}/events")
async def get_events(
    session_id: str,
    since_seq: int = Query(0, ge=0),
    limit: int = Query(200, ge=1, le=1000),
    include_thoughts: bool = Query(True),
    tail: bool = Query(False),
) -> List[Dict[str, Any]]:
    """Query events with visibility projection. When tail=True, returns newest `limit` events in ascending order."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    def _query_events() -> List[Dict[str, Any]]:
        with open_db_conn(db_path) as conn:
            cur = conn.cursor()
            query = "SELECT * FROM events WHERE session_id = ? AND seq_id > ?"
            params: List[Any] = [session_id, since_seq]

            if not include_thoughts:
                query += " AND event_type != 'THOUGHT'"

            order_dir = "DESC" if tail else "ASC"
            query += f" ORDER BY seq_id {order_dir} LIMIT ?"
            params.append(limit)

            rows = cur.execute(query, params).fetchall()
            if tail:
                rows = list(reversed(rows))
            events = []
            for r in rows:
                events.append({
                    "seq_id": r["seq_id"],
                    "session_id": r["session_id"],
                    "wave_id": r["wave_id"],
                    "seat_id": r["seat_id"],
                    "event_type": r["event_type"],
                    "visibility": r["visibility"],
                    "target_seats": _safe_json_loads(r["target_seats_json"], []),
                    "payload": _safe_json_loads(r["payload_json"], {}),
                    "git_commit_sha": r["git_commit_sha"],
                    "input_tokens": r["input_tokens"],
                    "cached_tokens": r["cached_tokens"],
                    "output_tokens": r["output_tokens"],
                    "cost_usd": r["cost_usd"],
                    "created_at": r["created_at"],
                })
            return events

    return await asyncio.to_thread(_query_events)


async def _unpark_quiet_session_if_needed(runtime: Any, session_id: str) -> None:
    """Transition QUIET_PARKED session back to RUNNING and reset cycle window counters."""
    current_status = await runtime.get_status()
    if current_status != "QUIET_PARKED":
        return

    unpark_fn = getattr(runtime.engine, "_unpark_quiet_session", None)
    if callable(unpark_fn) and inspect.iscoroutinefunction(unpark_fn):
        sess = await runtime.storage.get_session(session_id)
        ok = await unpark_fn(session_id, session=sess, transition_to_running=True)
        if ok:
            runtime.metadata["status"] = "RUNNING"
            await hub.broadcast_to_session(session_id, {
                "type": "SESSION_STATE",
                "session_id": session_id,
                "status": "RUNNING",
            })
        return

    sess = await runtime.storage.get_session(session_id)
    cur_w = int(getattr(runtime.engine, "_current_wave_ids", {}).get(session_id, 0) or 0)
    cur_cost = float(getattr(sess, "total_cost_usd", 0.0) or 0.0) if sess else 0.0
    await runtime.storage.update_session(
        session_id=session_id,
        status="RUNNING",
        cycle_start_wave=cur_w,
        cycle_start_cost_usd=cur_cost,
    )
    runtime.metadata["status"] = "RUNNING"
    pause_ev = runtime.engine._pause_events.setdefault(session_id, asyncio.Event())
    pause_ev.set()
    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STATE",
        "session_id": session_id,
        "status": "RUNNING",
    })


@app.post("/api/sessions/{session_id}/broadcast")
async def post_observer_broadcast(session_id: str, req: ObserverBroadcastRequest) -> Dict[str, Any]:
    """Post an Observer message to the shared board via CouncilManager (waking all or @mentioned active seats)."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)

    await _unpark_quiet_session_if_needed(runtime, session_id)

    ok = await mgr.broadcast_message(session_id, req.content, mentions=req.mentions)
    if not ok:
        raise HTTPException(status_code=404, detail="Session not found")

    seq_id = await runtime.storage.get_latest_seq_id(session_id)
    return {"status": "ok", "seq_id": seq_id}


@app.post("/api/sessions/{session_id}/dm")
async def post_user_dm(session_id: str, req: UserDMRequest) -> Dict[str, Any]:
    """Send a private 1-on-1 off-board DM to a specific active seat via CouncilManager & Bounce Guard."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    clean_seat_id = _validate_safe_id(req.seat_id, "seat_id")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)

    seat = await runtime.storage.get_seat(clean_seat_id, session_id=session_id)
    if not seat:
        raise HTTPException(status_code=404, detail=f"Seat {req.seat_id} not found in session")
    if runtime.engine.is_seat_removed(session_id, clean_seat_id) or getattr(seat, "status", "ACTIVE") != "ACTIVE":
        raise HTTPException(status_code=400, detail=f"Seat {clean_seat_id} has been removed and cannot receive DMs")

    await _unpark_quiet_session_if_needed(runtime, session_id)

    ok = await mgr.relay_user_dm(session_id, clean_seat_id, req.content)
    if not ok:
        raise HTTPException(status_code=400, detail=f"Failed to deliver DM to seat {clean_seat_id}")

    seq_id = await runtime.storage.get_latest_seq_id(session_id)
    return {"status": "ok", "seq_id": seq_id}


# ==============================================================================
# REST API: Seats & Mind Drawer
# ==============================================================================

@app.get("/api/sessions/{session_id}/seats")
async def list_seats(session_id: str, include_removed: bool = Query(False)) -> List[Dict[str, Any]]:
    """List council seats with status and USD spend."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with open_db_conn(db_path) as conn:
        rows = conn.execute("SELECT * FROM seats WHERE session_id = ? ORDER BY id ASC", (session_id,)).fetchall()
        result: List[Dict[str, Any]] = []
        for r in rows:
            seat_status = r["status"] if "status" in r.keys() and r["status"] else "ACTIVE"
            if not include_removed and seat_status == "REMOVED":
                continue
            result.append({
                "id": r["id"],
                "display_name": r["display_name"],
                "provider": r["provider"],
                "model_id": r["model_id"],
                "role_brief": r["role_brief"],
                "state": r["state"],
                "status": seat_status,
                "total_cost_usd": r["total_cost_usd"],
                "last_seen_seq_id": r["last_seen_seq_id"],
                "config": _safe_json_loads(r["config_json"], {}),
            })
        return result


@app.get("/api/sessions/{session_id}/seats/{seat_id}/mind")
async def get_seat_mind(session_id: str, seat_id: str) -> Dict[str, Any]:
    """Retrieve unfiltered thoughts, private scratchpad outputs, and DMs for a seat."""
    clean_seat_id = _validate_safe_id(seat_id, "seat_id")
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    def _query_mind() -> Dict[str, Any]:
        with open_db_conn(db_path) as conn:
            cur = conn.cursor()
            seat = cur.execute(
                "SELECT * FROM seats WHERE session_id = ? AND id = ?",
                (session_id, clean_seat_id),
            ).fetchone()
            if not seat:
                raise HTTPException(status_code=404, detail=f"Seat {seat_id} not found")

            # Thoughts by this seat
            thought_rows = cur.execute("""
                SELECT seq_id, wave_id, payload_json, created_at
                FROM events
                WHERE session_id = ? AND seat_id = ? AND event_type = 'THOUGHT'
                ORDER BY seq_id DESC LIMIT 50
            """, (session_id, clean_seat_id)).fetchall()

            # DMs targeting this seat (escape LIKE wildcards \, %, _)
            escaped_seat = (
                clean_seat_id
                .replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_")
            )
            dm_rows = cur.execute("""
                SELECT seq_id, wave_id, payload_json, created_at
                FROM events
                WHERE session_id = ? AND event_type = 'USER_DM' AND target_seats_json LIKE ? ESCAPE '\\'
                ORDER BY seq_id DESC LIMIT 50
            """, (session_id, f'%"{escaped_seat}"%')).fetchall()

        thoughts_out = []
        for r in thought_rows:
            p = _safe_json_loads(r["payload_json"], {})
            if not isinstance(p, dict):
                p = {}
            thoughts_out.append({
                "seq_id": r["seq_id"],
                "wave_id": r["wave_id"],
                "content": p.get("thought") or p.get("content", ""),
                "created_at": r["created_at"],
            })

        dms_out = []
        for r in dm_rows:
            p = _safe_json_loads(r["payload_json"], {})
            if not isinstance(p, dict):
                p = {}
            dms_out.append({
                "seq_id": r["seq_id"],
                "wave_id": r["wave_id"],
                "content": p.get("content") or p.get("message", ""),
                "created_at": r["created_at"],
            })

        return {
            "seat_id": clean_seat_id,
            "display_name": seat["display_name"],
            "model_id": seat["model_id"],
            "state": seat["state"],
            "thoughts": thoughts_out,
            "dms": dms_out,
        }

    return await asyncio.to_thread(_query_mind)


@app.get("/api/sessions/{session_id}/seats/{seat_id}/files")
async def list_seat_private_files(session_id: str, seat_id: str) -> Dict[str, Any]:
    """List private files in /private/<seat_id>/ with traversal protection."""
    clean_seat_id = _validate_safe_id(seat_id, "seat_id")
    private_root = (get_session_dir(session_id) / "private").resolve()
    seat_private_dir = (private_root / clean_seat_id).resolve()
    try:
        seat_private_dir.relative_to(private_root)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")

    if not seat_private_dir.exists():
        return {"seat_id": clean_seat_id, "files": []}

    def _walk_private() -> List[Dict[str, Any]]:
        files = []
        for root, _, filenames in os.walk(seat_private_dir):
            for fn in filenames:
                full_p = Path(root) / fn
                rel_p = str(full_p.relative_to(seat_private_dir))
                st = full_p.stat()
                files.append({
                    "path": rel_p,
                    "size_bytes": st.st_size,
                    "modified_at": datetime.datetime.fromtimestamp(st.st_mtime, datetime.timezone.utc).isoformat(),
                })
        return sorted(files, key=lambda x: x["path"])

    return {"seat_id": clean_seat_id, "files": await asyncio.to_thread(_walk_private)}


@app.get("/api/sessions/{session_id}/seats/{seat_id}/files/{file_path:path}")
async def read_seat_private_file(session_id: str, seat_id: str, file_path: str) -> Response:
    """Read contents of a private file inside /private/<seat_id>/ with directory traversal protection."""
    clean_seat_id = _validate_safe_id(seat_id, "seat_id")
    private_root = (get_session_dir(session_id) / "private").resolve()
    seat_private_dir = (private_root / clean_seat_id).resolve()
    try:
        seat_private_dir.relative_to(private_root)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")

    target_path = (seat_private_dir / file_path).resolve()
    try:
        target_path.relative_to(seat_private_dir)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")
    if not target_path.exists() or not target_path.is_file():
        raise HTTPException(status_code=404, detail="File not found")

    content_type, _ = mimetypes.guess_type(str(target_path))
    content_type = content_type or "text/plain"

    try:
        data = await asyncio.to_thread(target_path.read_bytes)
        return Response(content=data, media_type=content_type)
    except Exception as e:
        logger.exception("Failed to read private file '%s' in session '%s': %s", path, session_id, e)
        raise HTTPException(status_code=500, detail="Failed to read file.")


# ==============================================================================
# REST API: Shared Workspace & Tool Explorer
# ==============================================================================

@app.get("/api/sessions/{session_id}/shared/tree")
async def list_shared_tree(session_id: str) -> List[Dict[str, Any]]:
    """List directory tree of /shared/ workspace."""
    shared_dir = (get_session_dir(session_id) / "shared").resolve()
    if not shared_dir.exists():
        return []

    def _walk_shared() -> List[Dict[str, Any]]:
        tree: List[Dict[str, Any]] = []
        for root, dirs, files in os.walk(shared_dir):
            if ".git" in dirs:
                dirs.remove(".git")  # Skip git internal metadata
            for fn in files:
                if fn.startswith((".upload_", ".drop_")):
                    continue
                full_p = Path(root) / fn
                rel_p = str(full_p.relative_to(shared_dir))
                st = full_p.stat()
                tree.append({
                    "path": rel_p,
                    "size_bytes": st.st_size,
                    "modified_at": datetime.datetime.fromtimestamp(st.st_mtime, datetime.timezone.utc).isoformat(),
                })
        return sorted(tree, key=lambda x: x["path"])

    return await asyncio.to_thread(_walk_shared)


@app.get("/api/sessions/{session_id}/shared/file")
async def read_shared_file(session_id: str, path: str = Query(...)) -> Response:
    """Read contents of a file in /shared/ (blocking .git internals and traversal)."""
    shared_dir = (get_session_dir(session_id) / "shared").resolve()
    target_path = (shared_dir / path).resolve()

    try:
        rel_path = target_path.relative_to(shared_dir)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")
    if ".git" in rel_path.parts:
        raise HTTPException(status_code=403, detail="Access to .git internals forbidden")
    if not target_path.exists() or not target_path.is_file():
        raise HTTPException(status_code=404, detail="File not found")

    content_type, _ = mimetypes.guess_type(str(target_path))
    content_type = content_type or "text/plain"
    try:
        data = await asyncio.to_thread(target_path.read_bytes)
        return Response(content=data, media_type=content_type)
    except Exception as e:
        logger.exception("Failed to read shared file '%s' in session '%s': %s", path, session_id, e)
        raise HTTPException(status_code=500, detail="Failed to read file.")


@app.post("/api/sessions/{session_id}/uploads")
async def upload_session_file(
    session_id: str,
    request: Request,
    filename: str = Query(..., min_length=1, max_length=255),
    overwrite: bool = Query(False),
) -> Dict[str, Any]:
    """Stream an Observer file upload (raw binary body, <= 25 MiB) into /shared/uploads/."""
    import hashlib as _hashlib
    import tempfile as _tempfile
    from orchestrator.manager import MAX_UPLOAD_FILE_BYTES, sanitize_upload_filename

    clean_sid = _validate_safe_id(session_id, "session_id")
    db_path = get_db_path(clean_sid)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    try:
        sanitize_upload_filename(filename)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    content_length_hdr = request.headers.get("content-length")
    if content_length_hdr:
        try:
            if int(content_length_hdr) > MAX_UPLOAD_FILE_BYTES:
                raise HTTPException(
                    status_code=413,
                    detail=f"File exceeds maximum allowed size ({MAX_UPLOAD_FILE_BYTES // (1024 * 1024)} MiB).",
                )
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid Content-Length header.")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime:
        raise HTTPException(status_code=404, detail="Session not found")
    _ensure_runtime_event_wiring(mgr, runtime)

    uploads_dir = runtime.shared_dir / "uploads"
    if uploads_dir.is_symlink():
        raise HTTPException(status_code=400, detail="Refusing to write into symlinked uploads directory.")
    uploads_dir.mkdir(parents=True, exist_ok=True)

    fd, tmp_name = _tempfile.mkstemp(prefix=".upload_", dir=str(uploads_dir.resolve()))
    tmp_path = Path(tmp_name)
    hasher = _hashlib.sha256()
    total_bytes = 0
    moved = False
    try:
        with os.fdopen(fd, "wb") as f:
            async for chunk in request.stream():
                if not chunk:
                    continue
                total_bytes += len(chunk)
                if total_bytes > MAX_UPLOAD_FILE_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=f"File exceeds maximum allowed size ({MAX_UPLOAD_FILE_BYTES // (1024 * 1024)} MiB).",
                    )
                hasher.update(chunk)
                f.write(chunk)
            f.flush()
            os.fsync(f.fileno())

        result = await mgr.save_uploaded_file_from_temp(
            session_id=clean_sid,
            raw_filename=filename,
            temp_path=tmp_path,
            size_bytes=total_bytes,
            sha256_hex=hasher.hexdigest(),
            overwrite=overwrite,
        )
        moved = True
        return result
    except HTTPException:
        raise
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("Failed to upload file '%s' to session '%s': %s", filename, clean_sid, e)
        raise HTTPException(status_code=500, detail="Failed to store uploaded file.")
    finally:
        if not moved:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


class BrowserHandoffRequest(BaseModel):
    url: Optional[str] = None
    reason: Optional[str] = None


@app.get("/api/sessions/{session_id}/browser/status")
async def get_browser_status(session_id: str) -> Dict[str, Any]:
    """Return persistent browser auth profile status and active visible handoff state."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime or not getattr(runtime, "ipc_broker", None):
        raise HTTPException(status_code=404, detail="Session runtime unavailable")
    _ensure_runtime_event_wiring(mgr, runtime)
    return runtime.ipc_broker.browser_handler.profile_status()


@app.post("/api/sessions/{session_id}/browser/handoff/open")
async def open_browser_handoff(session_id: str, req: BrowserHandoffRequest) -> Dict[str, Any]:
    """Open a visible Chromium window on the host display for manual login / 2FA / CAPTCHA."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime or not getattr(runtime, "ipc_broker", None):
        raise HTTPException(status_code=404, detail="Session runtime unavailable")
    _ensure_runtime_event_wiring(mgr, runtime)
    res = await runtime.ipc_broker.browser_handler.open_human_handoff(url=req.url, reason=req.reason)
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("error", "Could not open visible browser."))
    return res


@app.post("/api/sessions/{session_id}/browser/handoff/save")
async def save_browser_handoff(session_id: str) -> Dict[str, Any]:
    """Save visible browser auth state to .auth/browser_state.json (0600) and reload headless contexts."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime or not getattr(runtime, "ipc_broker", None):
        raise HTTPException(status_code=404, detail="Session runtime unavailable")
    _ensure_runtime_event_wiring(mgr, runtime)
    res = await runtime.ipc_broker.browser_handler.save_human_handoff()
    if res.get("status") == "error":
        raise HTTPException(status_code=400, detail=res.get("error", "Could not save browser profile."))
    return res


@app.post("/api/sessions/{session_id}/browser/handoff/cancel")
async def cancel_browser_handoff(session_id: str) -> Dict[str, Any]:
    """Close the visible handoff browser without saving profile changes."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime or not getattr(runtime, "ipc_broker", None):
        raise HTTPException(status_code=404, detail="Session runtime unavailable")
    _ensure_runtime_event_wiring(mgr, runtime)
    return await runtime.ipc_broker.browser_handler.cancel_human_handoff()


@app.delete("/api/sessions/{session_id}/browser/profile")
async def clear_browser_profile(session_id: str) -> Dict[str, Any]:
    """Clear the saved browser auth profile and reset headless seat contexts."""
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(clean_sid)
    if not runtime or not getattr(runtime, "ipc_broker", None):
        raise HTTPException(status_code=404, detail="Session runtime unavailable")
    _ensure_runtime_event_wiring(mgr, runtime)
    return await runtime.ipc_broker.browser_handler.clear_profile()


class SecretUpsertRequest(BaseModel):
    name: str
    value: str
    allowed_domains: List[str]
    allowed_methods: List[str] = Field(default_factory=lambda: ["GET"])
    injection: str = "header_bearer"
    header_name: Optional[str] = None
    header_prefix: str = ""
    param_name: Optional[str] = None
    write_policy: str = "approve"
    allowed_seats: List[str] = Field(default_factory=list)
    description: str = ""


@app.get("/api/sessions/{session_id}/secrets")
async def list_session_secrets(session_id: str) -> Dict[str, Any]:
    """List Host Secrets Vault metadata for a session (never returns secret values)."""
    from orchestrator.secrets_vault import SecretsVault
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    vault = SecretsVault(get_session_dir(clean_sid))
    try:
        return {"secrets": vault.list_secrets()}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/api/sessions/{session_id}/secrets")
async def upsert_session_secret(session_id: str, req: SecretUpsertRequest) -> Dict[str, Any]:
    """Store or update a scoped host-side secret in .auth/secrets.json (0600, never exposed to seats)."""
    from orchestrator.secrets_vault import SecretsVault
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    vault = SecretsVault(get_session_dir(clean_sid))
    try:
        meta = vault.set_secret(
            name=req.name,
            value=req.value,
            allowed_domains=req.allowed_domains,
            allowed_methods=req.allowed_methods,
            injection=req.injection,
            header_name=req.header_name,
            header_prefix=req.header_prefix,
            param_name=req.param_name,
            write_policy=req.write_policy,
            allowed_seats=req.allowed_seats,
            description=req.description,
        )
        return {"status": "saved", "secret": meta}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.delete("/api/sessions/{session_id}/secrets/{secret_name}")
async def delete_session_secret(session_id: str, secret_name: str) -> Dict[str, Any]:
    """Delete a secret from a session's Host Secrets Vault."""
    from orchestrator.secrets_vault import SecretsVault
    clean_sid = _validate_safe_id(session_id, "session_id")
    if not get_db_path(clean_sid).exists():
        raise HTTPException(status_code=404, detail="Session not found")
    vault = SecretsVault(get_session_dir(clean_sid))
    try:
        deleted = vault.delete_secret(secret_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    if not deleted:
        raise HTTPException(status_code=404, detail=f"Secret '{secret_name}' not found.")
    return {"status": "deleted", "name": secret_name}


@app.get("/api/sessions/{session_id}/tools")
async def list_tools(session_id: str) -> Dict[str, Any]:
    """List autopoietic tools in /shared/tools/ and MCP stubs."""
    sdir = get_session_dir(session_id)
    tools_dir = sdir / "shared" / "tools"
    manifest_file = tools_dir / "index.json"
    manifest = {}
    if manifest_file.exists():
        try:
            manifest = json.loads(manifest_file.read_text())
        except Exception:
            manifest = {}

    stubs_dir = sdir / "bridge_stubs"
    stubs = []
    if stubs_dir.exists():
        for p in stubs_dir.glob("*.py"):
            stubs.append({"name": p.stem, "path": p.name})

    return {
        "council_tools": manifest,
        "mcp_stubs": stubs,
    }


# ==============================================================================
# REST API: Git Ledger & Diffs
# ==============================================================================

@app.get("/api/sessions/{session_id}/git/log")
async def get_git_log(session_id: str, limit: int = Query(30, ge=1, le=100)) -> List[Dict[str, Any]]:
    """List git commits in /shared/."""
    shared_dir = get_session_dir(session_id) / "shared"
    if not (shared_dir / ".git").exists():
        return []

    def _run_git_log() -> List[Dict[str, Any]]:
        try:
            res = subprocess.run(
                ["git", "log", f"-n{limit}", "--pretty=format:%H%x09%an%x09%at%x09%s"],
                cwd=shared_dir,
                capture_output=True,
                text=True,
                check=True,
            )
            commits = []
            for line in res.stdout.strip().split("\n"):
                if not line:
                    continue
                parts = line.split("\t")
                if len(parts) >= 4:
                    sha, author, ts, msg = parts[0], parts[1], parts[2], parts[3]
                    commits.append({
                        "sha": sha,
                        "author": author,
                        "timestamp": datetime.datetime.fromtimestamp(int(ts), datetime.timezone.utc).isoformat(),
                        "message": msg,
                    })
            return commits
        except Exception as e:
            print(f"Git log failed: {e}")
            return []

    return await asyncio.to_thread(_run_git_log)


@app.get("/api/sessions/{session_id}/git/diff")
async def get_git_diff(session_id: str, commit_sha: Optional[str] = None) -> Dict[str, Any]:
    """Retrieve git diff for a validated hex commit SHA or uncommitted working tree."""
    if commit_sha is not None:
        clean_sha = commit_sha.strip()
        if not clean_sha or not re.fullmatch(r"[0-9a-fA-F]{4,64}", clean_sha):
            raise HTTPException(status_code=400, detail="Invalid commit SHA")
        commit_sha = clean_sha

    shared_dir = get_session_dir(session_id) / "shared"
    if not (shared_dir / ".git").exists():
        return {"diff": "", "files_changed": []}

    def _run_git_diff() -> Dict[str, Any]:
        try:
            if commit_sha:
                cmd = ["git", "show", "--patch", commit_sha]
            else:
                head_check = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=shared_dir, capture_output=True)
                if head_check.returncode == 0:
                    cmd = ["git", "diff", "HEAD"]
                else:
                    cmd = ["git", "diff"]

            res = subprocess.run(cmd, cwd=shared_dir, capture_output=True, text=True)
            diff_text = res.stdout

            files_changed = []
            for line in diff_text.split("\n"):
                if line.startswith("+++ b/"):
                    files_changed.append(line.replace("+++ b/", ""))

            return {"diff": diff_text, "files_changed": files_changed}
        except Exception as e:
            return {"diff": f"Failed to generate diff: {e}", "files_changed": []}

    return await asyncio.to_thread(_run_git_diff)


# ==============================================================================
# REST API: IPC Firewall Approvals & Audit Log
# ==============================================================================

@app.get("/api/sessions/{session_id}/firewall/pending")
async def get_pending_firewall_actions(session_id: str) -> List[Dict[str, Any]]:
    """Get all IPC calls in PENDING_OBSERVER status."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        return []

    def _query_pending() -> List[Dict[str, Any]]:
        with open_db_conn(db_path) as conn:
            rows = conn.execute("""
                SELECT * FROM ipc_audit_log
                WHERE session_id = ? AND firewall_decision = 'PENDING_OBSERVER'
                ORDER BY id ASC
            """, (session_id,)).fetchall()
            return [dict(r) for r in rows]

    rows = await asyncio.to_thread(_query_pending)

    mgr = get_council_manager()
    runtime = mgr.get_council(session_id)
    fw = getattr(getattr(runtime, "ipc_broker", None), "firewall", None) if runtime else None
    live_pending = dict(getattr(fw, "pending_actions", {}) or {}) if fw else {}

    pending = []
    for r in rows:
        req_summary = _safe_json_loads(r["request_summary_json"], {})
        if not isinstance(req_summary, dict):
            req_summary = {}
        req_id = str(req_summary.get("request_id") or req_summary.get("id") or "")
        reason = req_summary.get("reason")
        if not reason and live_pending:
            matched_info = live_pending.get(req_id) if req_id else None
            if matched_info is None:
                for p_id, p_info in live_pending.items():
                    p_data = p_info.get("data", {}) if isinstance(p_info, dict) else {}
                    if str(p_data.get("audit_id") or "") == str(r["id"]) or str(p_id) == str(r["id"]):
                        matched_info = p_info
                        break
            if isinstance(matched_info, dict):
                reason = (matched_info.get("data") or {}).get("reason")
        if not reason:
            reason = f"{r['bridge_module']}.{r['action']} requires Observer approval."
        pending.append({
            "id": r["id"],
            "seq_id": r["seq_id"],
            "seat_id": r["seat_id"],
            "bridge_module": r["bridge_module"],
            "action": r["action"],
            "reason": str(reason),
            "request_summary": req_summary,
            "created_at": r["created_at"],
        })
    return pending


@app.post("/api/sessions/{session_id}/firewall/{call_id}/decision")
async def resolve_firewall_decision(session_id: str, call_id: int, req: FirewallDecisionRequest) -> Dict[str, Any]:
    """1-Click Approve / Reject for gated firewall action."""
    if req.decision not in ("APPROVED", "REJECTED"):
        raise HTTPException(status_code=400, detail="Decision must be APPROVED or REJECTED")

    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    def _update_db() -> Optional[Dict[str, Any]]:
        with open_db_conn(db_path, immediate=True) as conn:
            cur = conn.cursor()
            row = cur.execute("SELECT * FROM ipc_audit_log WHERE session_id = ? AND id = ?", (session_id, call_id)).fetchone()
            if not row:
                return None
            cur.execute("""
                UPDATE ipc_audit_log
                SET firewall_decision = ?
                WHERE session_id = ? AND id = ?
            """, (req.decision, session_id, call_id))
            conn.commit()
            return dict(row)

    row = await asyncio.to_thread(_update_db)
    if not row:
        raise HTTPException(status_code=404, detail="Firewall audit entry not found")

    # If runtime IPC broker firewall is waiting on this pending action, resolve the exact matching future
    resolved_in_memory = False
    mgr = get_council_manager()
    runtime = mgr.get_council(session_id)
    if runtime and hasattr(runtime, "ipc_broker") and runtime.ipc_broker and hasattr(runtime.ipc_broker, "firewall"):
        fw = runtime.ipc_broker.firewall
        req_summary = _safe_json_loads(row["request_summary_json"], {})
        if not isinstance(req_summary, dict):
            req_summary = {}
        target_req_id = str(req_summary.get("request_id") or req_summary.get("id") or call_id)
        decision_reason = req.reason or ("Approved by Observer" if req.decision == "APPROVED" else "Rejected by Observer")
        if target_req_id in fw.pending_futures:
            resolved_in_memory = (
                fw.approve_action(target_req_id, decision_reason)
                if req.decision == "APPROVED"
                else fw.reject_action(target_req_id, decision_reason)
            )
        else:
            for p_id, p_info in list(fw.pending_actions.items()):
                p_data = p_info.get("data", {}) if isinstance(p_info, dict) else {}
                p_audit_id = p_data.get("audit_id")
                if (p_audit_id is not None and str(p_audit_id) == str(call_id)) or str(p_id) == str(call_id):
                    resolved_in_memory = (
                        fw.approve_action(p_id, decision_reason)
                        if req.decision == "APPROVED"
                        else fw.reject_action(p_id, decision_reason)
                    )
                    break

    await hub.broadcast_to_session(session_id, {
        "type": "FIREWALL_RESOLVED",
        "session_id": session_id,
        "call_id": call_id,
        "decision": req.decision,
        "reason": req.reason or "",
    })
    return {
        "status": "ok",
        "call_id": call_id,
        "decision": req.decision,
        "reason": req.reason,
        "resolved_in_memory": resolved_in_memory,
    }


@app.get("/api/sessions/{session_id}/firewall/audit")
async def get_firewall_audit_log(session_id: str, limit: int = Query(100, ge=1, le=500)) -> List[Dict[str, Any]]:
    """List recent IPC audit logs."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        return []

    with open_db_conn(db_path) as conn:
        rows = conn.execute("""
            SELECT * FROM ipc_audit_log
            WHERE session_id = ?
            ORDER BY id DESC LIMIT ?
        """, (session_id, limit)).fetchall()

        logs = []
        for r in rows:
            logs.append({
                "id": r["id"],
                "seq_id": r["seq_id"],
                "seat_id": r["seat_id"],
                "bridge_module": r["bridge_module"],
                "action": r["action"],
                "request_summary": _safe_json_loads(r["request_summary_json"], {}),
                "firewall_decision": r["firewall_decision"],
                "latency_ms": r["latency_ms"],
                "created_at": r["created_at"],
            })
        return logs


# ==============================================================================
# REST API: Telemetry & Stats
# ==============================================================================

@app.get("/api/sessions/{session_id}/stats")
async def get_session_stats(session_id: str) -> Dict[str, Any]:
    """Retrieve live USD spend, token accounting, and active seats."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        s_row = cur.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()
        if not s_row:
            raise HTTPException(status_code=404, detail="Session not found")

        seats = cur.execute("SELECT id, display_name, state, total_cost_usd FROM seats WHERE session_id = ?", (session_id,)).fetchall()
        toks = cur.execute("""
            SELECT SUM(input_tokens), SUM(cached_tokens), SUM(output_tokens), SUM(cost_usd)
            FROM events WHERE session_id = ?
        """, (session_id,)).fetchone()

        active_executing = sum(1 for s in seats if s["state"] in ("THINKING", "EXECUTING"))

        return {
            "session_id": session_id,
            "status": s_row["status"],
            "budget_limit_usd": s_row["budget_limit_usd"],
            "total_cost_usd": s_row["total_cost_usd"],
            "active_executing_seats": active_executing,
            "total_input_tokens": toks[0] or 0,
            "total_cached_tokens": toks[1] or 0,
            "total_output_tokens": toks[2] or 0,
            "events_cost_usd": toks[3] or 0.0,
            "seats": [
                {
                    "id": s["id"],
                    "display_name": s["display_name"],
                    "state": s["state"],
                    "cost_usd": s["total_cost_usd"],
                }
                for s in seats
            ]
        }


# ==============================================================================
# Live Playground Stage Proxy (/stage/<session_id>/)
# ==============================================================================

_STAGE_CSP = "sandbox allow-scripts allow-forms allow-modals allow-popups; frame-ancestors 'self'"


def _apply_stage_headers(response: Response) -> Response:
    response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    response.headers["Pragma"] = "no-cache"
    response.headers["Content-Security-Policy"] = _STAGE_CSP
    return response


@app.get("/stage/{session_id}")
@app.get("/stage/{session_id}/")
@app.get("/stage/{session_id}/{filepath:path}")
async def serve_live_stage(session_id: str, filepath: str = "") -> Response:
    """Live Playground Stage proxy serving /shared/web/index.html and assets in a sandboxed CSP."""
    shared_web_dir = (get_session_dir(session_id) / "shared" / "web").resolve()

    if not filepath or filepath == "/":
        filepath = "index.html"

    target_file = (shared_web_dir / filepath).resolve()
    if target_file.is_dir():
        target_file = (target_file / "index.html").resolve()

    # Directory traversal prevention
    try:
        rel_stage = target_file.relative_to(shared_web_dir)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")
    if ".git" in rel_stage.parts:
        raise HTTPException(status_code=403, detail="Access to .git internals forbidden")

    if not target_file.exists():
        if filepath == "index.html":
            # Fallback informative HTML if index.html doesn't exist yet
            fallback_html = f"""<!DOCTYPE html>
<html>
<head>
    <meta charset="utf-8">
    <title>Council Live Stage Preview</title>
    <style>
        body {{
            background: #0a0e17;
            color: #94a3b8;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, monospace;
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            height: 90vh;
            margin: 0;
            text-align: center;
        }}
        .card {{
            background: #111827;
            border: 1px solid #1e293b;
            border-radius: 12px;
            padding: 2.5rem;
            max-width: 520px;
            box-shadow: 0 10px 30px rgba(0,0,0,0.5);
        }}
        h3 {{ color: #38bdf8; margin-top: 0; }}
        code {{ background: #1e293b; padding: 2px 6px; border-radius: 4px; color: #f43f5e; }}
        .pulse {{
            display: inline-block;
            width: 10px;
            height: 10px;
            border-radius: 50%;
            background: #38bdf8;
            margin-right: 8px;
            animation: blink 1.5s infinite;
        }}
        @keyframes blink {{ 0%, 100% {{ opacity: 0.3; }} 50% {{ opacity: 1; }} }}
    </style>
</head>
<body>
    <div class="card">
        <div class="pulse"></div>
        <h3>Stage Live Playground Ready</h3>
        <p>Waiting for council seats to write web content into:</p>
        <p><code>/workspace/shared/web/index.html</code></p>
        <p style="font-size: 0.85rem; color: #64748b;">This frame will auto-reload the millisecond changes are saved.</p>
    </div>
</body>
</html>"""
            return _apply_stage_headers(HTMLResponse(content=fallback_html, status_code=200))
        raise HTTPException(status_code=404, detail="File not found")

    content_type, _ = mimetypes.guess_type(str(target_file))
    content_type = content_type or "text/plain"
    return _apply_stage_headers(FileResponse(path=str(target_file), media_type=content_type))


# ==============================================================================
# WebSocket Real-Time Endpoints
# ==============================================================================

@app.websocket("/ws/coordinator")
async def coordinator_websocket_endpoint(websocket: WebSocket) -> None:
    """Real-time WebSocket for streaming Coordinator messages, Launch Cards, mutation badges, non-blocking petitions, and Handoff Cards."""
    if not _validate_ws_origin(websocket):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return
    await hub.connect_coordinator(websocket)
    try:
        await websocket.send_text(json.dumps({
            "type": "CONNECTED_COORDINATOR",
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }))
        while True:
            text = await websocket.receive_text()
            if text == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
                continue
            try:
                msg = json.loads(text)
                action = msg.get("action")
                if action == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))
                elif action == "message":
                    user_msg = msg.get("message", "")
                    active_sid = msg.get("active_session_id")
                    await _run_coordinator_turn(user_msg, active_sid)
            except Exception as e:
                await websocket.send_text(json.dumps({"type": "ERROR", "message": getattr(e, "detail", None) or str(e)}))
    except WebSocketDisconnect:
        await hub.disconnect_coordinator(websocket)
    except Exception:
        await hub.disconnect_coordinator(websocket)


@app.websocket("/ws")
async def global_websocket_endpoint(websocket: WebSocket) -> None:
    """Global WebSocket connection for overall session list monitoring."""
    if not _validate_ws_origin(websocket):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return
    await hub.connect(websocket, None)
    try:
        await websocket.send_text(json.dumps({
            "type": "CONNECTED_GLOBAL",
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
        }))
        while True:
            text = await websocket.receive_text()
            if text == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
                continue
            try:
                msg = json.loads(text)
                if msg.get("action") == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))
            except Exception:
                pass
    except WebSocketDisconnect:
        await hub.disconnect(websocket, None)
    except Exception:
        await hub.disconnect(websocket, None)


@app.websocket("/ws/{session_id}")
@app.websocket("/ws/sessions/{session_id}")
async def session_websocket_endpoint(websocket: WebSocket, session_id: str) -> None:
    """WebSocket stream for real-time events, chat, thoughts, and approvals."""
    if not _validate_ws_origin(websocket):
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return
    try:
        get_session_dir(session_id, create=False)
    except HTTPException:
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    await hub.connect(websocket, session_id)
    try:
        # Send initial connection ack
        await websocket.send_text(json.dumps({
            "type": "CONNECTED",
            "session_id": session_id,
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat()
        }))

        while True:
            text = await websocket.receive_text()
            if text == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))
                continue
            try:
                msg = json.loads(text)
                action = msg.get("action")

                if action == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))

                elif action == "observer_post":
                    req = ObserverBroadcastRequest(
                        content=msg.get("content", ""),
                        mentions=msg.get("mentions", []),
                    )
                    await post_observer_broadcast(session_id, req)

                elif action == "user_dm":
                    req = UserDMRequest(
                        seat_id=msg.get("seat_id", ""),
                        content=msg.get("content", ""),
                    )
                    await post_user_dm(session_id, req)

                elif action == "firewall_decision":
                    call_id = int(msg.get("call_id", 0))
                    decision = msg.get("decision", "REJECTED")
                    req = FirewallDecisionRequest(decision=decision, reason=msg.get("reason"))
                    await resolve_firewall_decision(session_id, call_id, req)

                elif action == "pause":
                    await pause_session(session_id)

                elif action == "resume":
                    await resume_session(session_id)

                elif action == "step":
                    await step_session(session_id)

            except Exception as e:
                await websocket.send_text(json.dumps({"type": "ERROR", "message": getattr(e, "detail", None) or str(e)}))

    except WebSocketDisconnect:
        await hub.disconnect(websocket, session_id)
    except Exception:
        await hub.disconnect(websocket, session_id)


# ==============================================================================
# Static UI Mount & Root Observer SPA Entry Point
# ==============================================================================

if WEB_UI_DIR.exists():
    app.mount("/ui", StaticFiles(directory=str(WEB_UI_DIR)), name="ui")


@app.middleware("http")
async def add_ui_no_cache_headers(request: Request, call_next):
    response = await call_next(request)
    path = request.url.path
    if path == "/" or path.startswith("/ui/"):
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
    elif path == "/stage" or path.startswith("/stage/"):
        _apply_stage_headers(response)
    return response


@app.get("/")
async def root() -> Response:
    """Serve the Observer God-View Single-Page Application."""
    index_file = WEB_UI_DIR / "index.html"
    if index_file.exists():
        return FileResponse(str(index_file), media_type="text/html")
    return HTMLResponse("<h2>Sovereign Council Observer UI Loading...</h2>")
