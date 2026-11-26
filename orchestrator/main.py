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
import json
import mimetypes
import os
import shutil
import sqlite3
import subprocess
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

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
    title: str = "New Sovereign Council"
    objective: str = "Collaborate and solve objectives autonomously."
    arena_id: Optional[str] = None
    budget_limit_usd: float = 10.0
    config: Dict[str, Any] = Field(default_factory=dict)
    seats: List[SeatConfig] = Field(default_factory=list)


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


def get_session_dir(session_id: str, create: bool = False) -> Path:
    if not session_id or ".." in session_id or "/" in session_id or "\\" in session_id:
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


def open_db_conn(db_path: Path) -> sqlite3.Connection:
    """Open a WAL-configured ManagedConnection that auto-closes on context exit."""
    from orchestrator.storage import ManagedConnection

    conn = sqlite3.connect(
        str(db_path),
        timeout=10.0,
        check_same_thread=False,
        factory=ManagedConnection,
    )
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA busy_timeout=5000;")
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


def _should_trigger_stage_reload(ev: Dict[str, Any]) -> bool:
    """Return True if a tool/commit event modified content under /shared/web/."""
    etype = ev.get("event_type") or ev.get("type")
    if etype not in ("TOOL_RESULT", "TOOL_CALL", "GIT_COMMIT", "OBSERVER_FILE_DROP"):
        return False
    payload = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    result = payload.get("result") if isinstance(payload.get("result"), dict) else {}
    args = payload.get("arguments") if isinstance(payload.get("arguments"), dict) else {}

    if etype == "TOOL_RESULT" and result.get("status") == "error":
        return False

    for scope_obj in (result, args, payload):
        scope = scope_obj.get("scope")
        path = str(scope_obj.get("path") or scope_obj.get("filename") or "")
        if scope == "shared" and (path.startswith("web/") or path.startswith("/web/") or path == "web"):
            return True
        if "/shared/web/" in path or path.startswith("shared/web/"):
            return True

    serialized = json.dumps(payload, default=str)
    return "/shared/web/" in serialized or "web/index.html" in serialized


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

    # 8. Coordinator-only cards/badges + fallback forwarding
    if ev_type in ("MUTATION_BADGE", "HANDOFF_CARD", "ASSISTANCE_PETITION", "LAUNCH_CARD", "COORDINATOR_MESSAGE"):
        await hub.broadcast_coordinator(event)
        return

    if session_id:
        await hub.broadcast_to_session(session_id, event)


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
    # Shutdown: graceful teardown of all active councils
    global council_manager
    if council_manager is not None:
        try:
            await council_manager.shutdown_all()
        except Exception as e:
            print(f"[Warning] CouncilManager shutdown failed: {e}")


app = FastAPI(
    title="Sovereign Multi-Seat AI Council — Observer God-View API",
    description="Observer God-View server, real-time WebSocket hub, and Live Playground Stage proxy.",
    version="1.0.0",
    lifespan=app_lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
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
        raise HTTPException(status_code=404, detail=str(ve))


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
        if configured.get(prov) or prov in ("mock", "test", "ollama", "ollama_cloud", "ollama-cloud", "local"):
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
    """Create a new session, initializing workspace and seats."""
    session_id = f"council_{uuid.uuid4().hex[:8]}"
    init_workspace_dirs(session_id)
    init_session_db(session_id)
    db_path = get_db_path(session_id)

    seats_to_insert = req.seats
    initial_files: Dict[str, str] = {}

    # If arena_id specified, populate seats and initial files from arena if not explicitly provided
    if req.arena_id:
        arena_file = ARENAS_DIR / f"{req.arena_id}.json"
        if arena_file.exists():
            try:
                arena_data = json.loads(arena_file.read_text())
                if not seats_to_insert:
                    seats_to_insert = [SeatConfig(**s) for s in arena_data.get("seats", [])]
                if not req.title or req.title == "New Sovereign Council":
                    req.title = arena_data.get("title", req.title)
                if not req.objective or req.objective == "Collaborate and solve objectives autonomously.":
                    req.objective = arena_data.get("objective", req.objective)
                initial_files = arena_data.get("initial_files", {})
            except Exception as e:
                print(f"Failed to load arena {req.arena_id}: {e}")

    # Fallback default seats if still empty
    if not seats_to_insert:
        seats_to_insert = _default_seats_for_configured_providers()

    # Write initial files into workspace
    sdir = get_session_dir(session_id, create=True)
    for rel_path, content in initial_files.items():
        fpath = sdir / rel_path
        fpath.parent.mkdir(parents=True, exist_ok=True)
        fpath.write_text(content)

    with open_db_conn(db_path) as conn:
        cursor = conn.cursor()
        cursor.execute("""
            INSERT INTO sessions (id, title, objective, status, config_json, budget_limit_usd, total_cost_usd)
            VALUES (?, ?, ?, 'PAUSED', ?, ?, 0.0)
        """, (
            session_id,
            req.title,
            req.objective,
            json.dumps(req.config),
            req.budget_limit_usd,
        ))

        for seat in seats_to_insert:
            # Create private workspace directory for this seat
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

        # Log initial SYSTEM_NOTE event
        cursor.execute("""
            INSERT INTO events (session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json)
            VALUES (?, 1, NULL, 'SYSTEM_NOTE', 'PUBLIC', '[]', ?)
        """, (
            session_id,
            json.dumps({"message": f"Council session initialized with objective: {req.objective}"}),
        ))
        conn.commit()

    return {"status": "ok", "session_id": session_id, "title": req.title}


@app.get("/api/sessions/{session_id}")
async def get_session(session_id: str) -> Dict[str, Any]:
    """Get complete session metadata, status, seats, and live spend."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    summary = _build_session_summary(db_path, session_id, include_extra=True)
    if not summary:
        raise HTTPException(status_code=404, detail="Session not found")
    return summary


@app.post("/api/sessions/{session_id}/pause")
async def pause_session(session_id: str) -> Dict[str, Any]:
    """Pause session autonomous event loop."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if runtime:
        await mgr.pause_council(session_id)
    else:
        with open_db_conn(db_path) as conn:
            conn.execute("UPDATE sessions SET status = 'PAUSED' WHERE id = ?", (session_id,))
            conn.commit()

    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STATE",
        "session_id": session_id,
        "status": "PAUSED",
    })
    return {"status": "ok", "session_status": "PAUSED"}


@app.post("/api/sessions/{session_id}/resume")
async def resume_session(session_id: str) -> Dict[str, Any]:
    """Resume session autonomous event loop."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    actual_status = "RUNNING"
    if runtime:
        resumed = await mgr.resume_council(session_id)
        actual_status = runtime.status if not resumed else "RUNNING"
    else:
        with open_db_conn(db_path) as conn:
            conn.execute("UPDATE sessions SET status = 'RUNNING' WHERE id = ?", (session_id,))
            conn.commit()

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
        await mgr.step_council(session_id)
        post_status = runtime.status

    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STEP",
        "session_id": session_id,
    })
    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STATE",
        "session_id": session_id,
        "status": post_status,
    })
    return {"status": "ok", "message": "Step triggered", "session_status": post_status}


@app.post("/api/sessions/{session_id}/fork")
async def fork_session(session_id: str, req: ForkSessionRequest) -> Dict[str, Any]:
    """Time-travel fork at target_seq_id."""
    new_sid = execute_fork_session(
        parent_session_id=session_id,
        target_seq_id=req.target_seq_id,
        new_session_id=req.new_session_id,
        title=req.title,
    )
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
    if req.action == "accept":
        res = await mgr.end_council(session_id, mode="graceful", generate_debrief=True)
        await hub.broadcast_to_session(session_id, {
            "type": "SESSION_STATE",
            "session_id": session_id,
            "status": "COMPLETED",
        })
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "control",
            "text": f"Council {session_id} accepted & archived (COMPLETED).",
            "session_id": session_id,
        })
        return {"status": "ok", "session_status": "COMPLETED", "debrief": res}
    elif req.action == "reopen":
        await mgr.control_council(session_id, "reopen")
        if req.note:
            await mgr.broadcast_message(session_id, f"[OBSERVER NOTE] Council reopened: {req.note}")
        await hub.broadcast_to_session(session_id, {
            "type": "SESSION_STATE",
            "session_id": session_id,
            "status": "RUNNING",
        })
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "control",
            "text": f"Council {session_id} reopened with note: {req.note or 'No note'}",
            "session_id": session_id,
        })
        return {"status": "ok", "session_status": "RUNNING", "note": req.note}
    else:
        raise HTTPException(status_code=400, detail="Action must be 'accept' or 'reopen'")


@app.post("/api/sessions/{session_id}/seats/hot-add")
async def hot_add_seat(session_id: str, req: HotAddSeatRequest) -> Dict[str, Any]:
    """Hot-add a seat dynamically to a running or active council."""
    mgr = get_council_manager()
    try:
        await mgr.ensure_runtime(session_id)
        seat_info = await mgr.add_seat(
            session_id=session_id,
            display_name=req.display_name,
            provider=req.provider,
            model_id=req.model_id,
            role_brief=req.role_brief,
            config=req.config,
            onboarding_mode=req.onboarding_mode,
        )
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "add",
            "text": f"Hot-added Seat '{req.display_name}' ({seat_info.get('seat_id', '')}) to council {session_id}",
            "seat_id": seat_info.get("seat_id"),
            "session_id": session_id,
        })
        return {"status": "ok", "seat": seat_info}
    except ValueError as ve:
        raise HTTPException(status_code=400, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to hot-add seat: {e}")


@app.post("/api/sessions/{session_id}/seats/{seat_id}/hot-remove")
async def hot_remove_seat(session_id: str, seat_id: str, req: HotRemoveSeatRequest = HotRemoveSeatRequest()) -> Dict[str, Any]:
    """Hot-remove (retire) a seat dynamically from an active council."""
    mgr = get_council_manager()
    try:
        res = await mgr.remove_seat(session_id=session_id, seat_id=seat_id, reason=req.reason or "")
        await hub.broadcast_coordinator({
            "type": "MUTATION_BADGE",
            "type_name": "remove",
            "text": f"Retired Seat '{seat_id}' from council {session_id}",
            "seat_id": seat_id,
            "session_id": session_id,
        })
        return {"status": "ok", "result": res}
    except ValueError as ve:
        raise HTTPException(status_code=404, detail=str(ve))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to remove seat: {e}")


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
        if tname == "create_council":
            rich_card = await _build_launch_card_from_tool_call(tc, mgr, new_sids)
            launch_cards.append(rich_card)
            if rich_card.get("session_id"):
                created_session_ids.append(rich_card["session_id"])
        elif tname in ("add_seat", "remove_seat", "control_council", "end_council"):
            mutation_badges.append({
                "type": "MUTATION_BADGE",
                "type_name": "add" if tname == "add_seat" else ("remove" if tname == "remove_seat" else "control"),
                "text": f"Executed tool: {tname}",
                "session_id": targs.get("session_id") or active_session_id,
                "details": targs,
                "result": tc.get("result"),
                "timestamp": now_iso,
            })

    created_sid = created_session_ids[-1] if created_session_ids else None
    result["created_session_id"] = created_sid
    result["launch_cards"] = launch_cards

    # Broadcast coordinator message to WebSocket listeners
    await hub.broadcast_coordinator({
        "type": "COORDINATOR_MESSAGE",
        "role": "coordinator",
        "content": result.get("response", ""),
        "tool_calls": result.get("tool_calls", []),
        "cost_usd": result.get("cost_usd", 0.0),
        "active_session_id": active_session_id,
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
            arenas.append({
                "id": data.get("id", p.stem),
                "name": data.get("name", p.stem),
                "title": data.get("title", ""),
                "description": data.get("description", ""),
                "objective": data.get("objective", ""),
                "budget_limit_usd": data.get("budget_limit_usd", 10.0),
                "seat_count": len(data.get("seats", [])),
                "seats": data.get("seats", []),
            })
        except Exception as e:
            print(f"Error loading arena {p}: {e}")
    return arenas


@app.get("/api/arenas/{arena_id}")
async def get_arena(arena_id: str) -> Dict[str, Any]:
    """Get full arena configuration by id."""
    arena_file = ARENAS_DIR / f"{arena_id}.json"
    if not arena_file.exists():
        raise HTTPException(status_code=404, detail="Arena not found")
    try:
        return json.loads(arena_file.read_text())
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to parse arena config: {e}")


@app.get("/api/models")
async def list_models_endpoint() -> Dict[str, Any]:
    """Return configured providers, available models (including Ollama Cloud), and coordinator target."""
    from orchestrator.coordinator import list_available_models
    from orchestrator.providers import get_configured_providers

    coord = get_coordinator()
    return {
        "configured_providers": get_configured_providers(),
        "coordinator": {
            "provider": coord.provider_name,
            "model_id": coord.model_id,
        },
        "models": list_available_models(),
    }


@app.post("/api/arenas/{arena_id}/launch")
async def launch_arena(arena_id: str, adapt: bool = Query(True)) -> Dict[str, Any]:
    """Launch a new session pre-configured with the arena."""
    arena = await get_arena(arena_id)
    seats = [SeatConfig(**s) for s in arena.get("seats", [])]
    if adapt and not os.environ.get("PYTEST_CURRENT_TEST"):
        seats = _adapt_arena_seats_to_configured_providers(seats)
    req = CreateSessionRequest(
        title=arena.get("title", f"Arena {arena_id}"),
        objective=arena.get("objective", ""),
        arena_id=arena_id,
        budget_limit_usd=arena.get("budget_limit_usd", 15.0),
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
) -> List[Dict[str, Any]]:
    """Query events with visibility projection."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        query = "SELECT * FROM events WHERE session_id = ? AND seq_id > ?"
        params: List[Any] = [session_id, since_seq]

        if not include_thoughts:
            query += " AND event_type != 'THOUGHT'"

        query += " ORDER BY seq_id ASC LIMIT ?"
        params.append(limit)

        rows = cur.execute(query, params).fetchall()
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


@app.post("/api/sessions/{session_id}/broadcast")
async def post_observer_broadcast(session_id: str, req: ObserverBroadcastRequest) -> Dict[str, Any]:
    """Post an Observer message to the shared board (waking all or @mentioned seats)."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    payload = {"content": req.content, "message": req.content, "mentions": req.mentions}
    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        # Find current wave_id
        last_wave = cur.execute("SELECT MAX(wave_id) FROM events WHERE session_id = ?", (session_id,)).fetchone()[0] or 1
        cur.execute("""
            INSERT INTO events (session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json)
            VALUES (?, ?, NULL, 'OBSERVER_POST', 'PUBLIC', ?, ?)
        """, (
            session_id,
            last_wave,
            json.dumps(req.mentions),
            json.dumps(payload),
        ))
        seq_id = cur.lastrowid
        conn.commit()

    # Wake engine seats if council runtime is actively managed
    mgr = get_council_manager()
    runtime = mgr.get_council(session_id)
    if runtime and hasattr(runtime, "engine") and runtime.engine:
        runtime.engine.queue_seat_wake(session_id, req.mentions if req.mentions else None)

    event_payload = {
        "type": "EVENT",
        "session_id": session_id,
        "event": {
            "seq_id": seq_id,
            "wave_id": last_wave,
            "seat_id": None,
            "event_type": "OBSERVER_POST",
            "visibility": "PUBLIC",
            "target_seats": req.mentions,
            "payload": payload,
            "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
    }
    await hub.broadcast_to_session(session_id, event_payload)
    return {"status": "ok", "seq_id": seq_id}


@app.post("/api/sessions/{session_id}/dm")
async def post_user_dm(session_id: str, req: UserDMRequest) -> Dict[str, Any]:
    """Send a private 1-on-1 off-board DM to a specific seat without posting to the public board."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    clean_seat_id = req.seat_id.lstrip("@")
    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        # Verify seat exists
        seat = cur.execute("SELECT id FROM seats WHERE session_id = ? AND id = ?", (session_id, clean_seat_id)).fetchone()
        if not seat:
            raise HTTPException(status_code=404, detail=f"Seat {req.seat_id} not found in session")

        last_wave = cur.execute("SELECT MAX(wave_id) FROM events WHERE session_id = ?", (session_id,)).fetchone()[0] or 1
        dm_payload = {"seat_id": clean_seat_id, "content": req.content, "message": req.content, "from": "Observer"}
        cur.execute("""
            INSERT INTO events (session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json)
            VALUES (?, ?, NULL, 'USER_DM', 'USER_DM', ?, ?)
        """, (
            session_id,
            last_wave,
            json.dumps([clean_seat_id]),
            json.dumps(dm_payload),
        ))
        seq_id = cur.lastrowid
        conn.commit()

    # Wake target seat in engine if runtime is active
    mgr = get_council_manager()
    runtime = mgr.get_council(session_id)
    if runtime and hasattr(runtime, "engine") and runtime.engine:
        runtime.engine.queue_seat_wake(session_id, [clean_seat_id])

    event_payload = {
        "type": "EVENT",
        "session_id": session_id,
        "event": {
            "seq_id": seq_id,
            "wave_id": last_wave,
            "seat_id": None,
            "event_type": "USER_DM",
            "visibility": "USER_DM",
            "target_seats": [clean_seat_id],
            "payload": dm_payload,
            "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
    }
    await hub.broadcast_to_session(session_id, event_payload)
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
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        seat = cur.execute("SELECT * FROM seats WHERE session_id = ? AND id = ?", (session_id, seat_id)).fetchone()
        if not seat:
            raise HTTPException(status_code=404, detail=f"Seat {seat_id} not found")

        # Thoughts by this seat
        thought_rows = cur.execute("""
            SELECT seq_id, wave_id, payload_json, created_at
            FROM events
            WHERE session_id = ? AND seat_id = ? AND event_type = 'THOUGHT'
            ORDER BY seq_id DESC LIMIT 50
        """, (session_id, seat_id)).fetchall()

        # DMs targeting this seat
        dm_rows = cur.execute("""
            SELECT seq_id, wave_id, payload_json, created_at
            FROM events
            WHERE session_id = ? AND event_type = 'USER_DM' AND target_seats_json LIKE ?
            ORDER BY seq_id DESC LIMIT 50
        """, (session_id, f'%"{seat_id}"%')).fetchall()

    return {
        "seat_id": seat_id,
        "display_name": seat["display_name"],
        "model_id": seat["model_id"],
        "state": seat["state"],
        "thoughts": [
            {
                "seq_id": r["seq_id"],
                "wave_id": r["wave_id"],
                "content": json.loads(r["payload_json"] or "{}").get("thought") or json.loads(r["payload_json"] or "{}").get("content", ""),
                "created_at": r["created_at"],
            }
            for r in thought_rows
        ],
        "dms": [
            {
                "seq_id": r["seq_id"],
                "wave_id": r["wave_id"],
                "content": json.loads(r["payload_json"] or "{}").get("content") or json.loads(r["payload_json"] or "{}").get("message", ""),
                "created_at": r["created_at"],
            }
            for r in dm_rows
        ],
    }


@app.get("/api/sessions/{session_id}/seats/{seat_id}/files")
async def list_seat_private_files(session_id: str, seat_id: str) -> Dict[str, Any]:
    """List private files in /private/<seat_id>/."""
    seat_private_dir = get_session_dir(session_id) / "private" / seat_id
    if not seat_private_dir.exists():
        return {"seat_id": seat_id, "files": []}

    files = []
    for root, _, filenames in os.walk(seat_private_dir):
        for fn in filenames:
            full_p = Path(root) / fn
            rel_p = str(full_p.relative_to(seat_private_dir))
            files.append({
                "path": rel_p,
                "size_bytes": full_p.stat().st_size,
                "modified_at": datetime.datetime.fromtimestamp(full_p.stat().st_mtime, datetime.timezone.utc).isoformat(),
            })
    return {"seat_id": seat_id, "files": sorted(files, key=lambda x: x["path"])}


@app.get("/api/sessions/{session_id}/seats/{seat_id}/files/{file_path:path}")
async def read_seat_private_file(session_id: str, seat_id: str, file_path: str) -> Response:
    """Read contents of a private file inside /private/<seat_id>/ with directory traversal protection."""
    if not seat_id or ".." in seat_id or "/" in seat_id or "\\" in seat_id:
        raise HTTPException(status_code=400, detail="Invalid seat ID")
    seat_private_dir = (get_session_dir(session_id) / "private" / seat_id).resolve()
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
        data = target_path.read_bytes()
        return Response(content=data, media_type=content_type)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read file: {e}")


# ==============================================================================
# REST API: Shared Workspace & Tool Explorer
# ==============================================================================

@app.get("/api/sessions/{session_id}/shared/tree")
async def list_shared_tree(session_id: str) -> List[Dict[str, Any]]:
    """List directory tree of /shared/ workspace."""
    shared_dir = (get_session_dir(session_id) / "shared").resolve()
    if not shared_dir.exists():
        return []

    tree: List[Dict[str, Any]] = []
    for root, dirs, files in os.walk(shared_dir):
        if ".git" in dirs:
            dirs.remove(".git")  # Skip git internal metadata
        for fn in files:
            full_p = Path(root) / fn
            rel_p = str(full_p.relative_to(shared_dir))
            tree.append({
                "path": rel_p,
                "size_bytes": full_p.stat().st_size,
                "modified_at": datetime.datetime.fromtimestamp(full_p.stat().st_mtime, datetime.timezone.utc).isoformat(),
            })
    return sorted(tree, key=lambda x: x["path"])


@app.get("/api/sessions/{session_id}/shared/file")
async def read_shared_file(session_id: str, path: str = Query(...)) -> Response:
    """Read contents of a file in /shared/."""
    shared_dir = (get_session_dir(session_id) / "shared").resolve()
    target_path = (shared_dir / path).resolve()

    try:
        target_path.relative_to(shared_dir)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")
    if not target_path.exists() or not target_path.is_file():
        raise HTTPException(status_code=404, detail="File not found")

    content_type, _ = mimetypes.guess_type(str(target_path))
    content_type = content_type or "text/plain"
    try:
        data = target_path.read_bytes()
        return Response(content=data, media_type=content_type)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to read file: {e}")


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


@app.get("/api/sessions/{session_id}/git/diff")
async def get_git_diff(session_id: str, commit_sha: Optional[str] = None) -> Dict[str, Any]:
    """Retrieve git diff for a commit or uncommitted working tree."""
    shared_dir = get_session_dir(session_id) / "shared"
    if not (shared_dir / ".git").exists():
        return {"diff": "", "files_changed": []}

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

        # Extract file names changed
        files_changed = []
        for line in diff_text.split("\n"):
            if line.startswith("+++ b/"):
                files_changed.append(line.replace("+++ b/", ""))

        return {"diff": diff_text, "files_changed": files_changed}
    except Exception as e:
        return {"diff": f"Failed to generate diff: {e}", "files_changed": []}


# ==============================================================================
# REST API: IPC Firewall Approvals & Audit Log
# ==============================================================================

@app.get("/api/sessions/{session_id}/firewall/pending")
async def get_pending_firewall_actions(session_id: str) -> List[Dict[str, Any]]:
    """Get all IPC calls in PENDING_OBSERVER status."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        return []

    with open_db_conn(db_path) as conn:
        rows = conn.execute("""
            SELECT * FROM ipc_audit_log
            WHERE session_id = ? AND firewall_decision = 'PENDING_OBSERVER'
            ORDER BY id ASC
        """, (session_id,)).fetchall()

        pending = []
        for r in rows:
            pending.append({
                "id": r["id"],
                "seq_id": r["seq_id"],
                "seat_id": r["seat_id"],
                "bridge_module": r["bridge_module"],
                "action": r["action"],
                "request_summary": _safe_json_loads(r["request_summary_json"], {}),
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

    with open_db_conn(db_path) as conn:
        cur = conn.cursor()
        row = cur.execute("SELECT * FROM ipc_audit_log WHERE session_id = ? AND id = ?", (session_id, call_id)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Firewall audit entry not found")

        cur.execute("""
            UPDATE ipc_audit_log
            SET firewall_decision = ?
            WHERE session_id = ? AND id = ?
        """, (req.decision, session_id, call_id))
        conn.commit()

    # If runtime IPC broker firewall is waiting on this pending action, resolve the future immediately
    mgr = get_council_manager()
    runtime = mgr.get_council(session_id)
    if runtime and hasattr(runtime, "ipc_broker") and runtime.ipc_broker and hasattr(runtime.ipc_broker, "firewall"):
        fw = runtime.ipc_broker.firewall
        req_summary = json.loads(row["request_summary_json"] or "{}")
        target_req_id = req_summary.get("request_id") or req_summary.get("id") or str(call_id)
        if target_req_id in fw.pending_futures:
            if req.decision == "APPROVED":
                fw.approve_action(target_req_id, req.reason or "Approved by Observer")
            else:
                fw.reject_action(target_req_id, req.reason or "Rejected by Observer")
        else:
            seat_id = row["seat_id"]
            for p_id, p_info in list(fw.pending_actions.items()):
                if p_info.get("seat_id") == seat_id:
                    if req.decision == "APPROVED":
                        fw.approve_action(p_id, req.reason or "Approved by Observer")
                    else:
                        fw.reject_action(p_id, req.reason or "Rejected by Observer")
                    break

    await hub.broadcast_to_session(session_id, {
        "type": "FIREWALL_RESOLVED",
        "session_id": session_id,
        "call_id": call_id,
        "decision": req.decision,
    })
    return {"status": "ok", "call_id": call_id, "decision": req.decision}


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

@app.get("/stage/{session_id}")
@app.get("/stage/{session_id}/")
@app.get("/stage/{session_id}/{filepath:path}")
async def serve_live_stage(session_id: str, filepath: str = "") -> Response:
    """Live Playground Stage proxy serving /shared/web/index.html and assets."""
    shared_web_dir = (get_session_dir(session_id) / "shared" / "web").resolve()

    if not filepath or filepath == "/":
        filepath = "index.html"

    target_file = (shared_web_dir / filepath).resolve()
    if target_file.is_dir():
        target_file = (target_file / "index.html").resolve()

    # Directory traversal prevention
    try:
        target_file.relative_to(shared_web_dir)
    except ValueError:
        raise HTTPException(status_code=403, detail="Directory traversal forbidden")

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
            return HTMLResponse(content=fallback_html, status_code=200)
        raise HTTPException(status_code=404, detail="File not found")

    content_type, _ = mimetypes.guess_type(str(target_file))
    content_type = content_type or "text/plain"
    return FileResponse(path=str(target_file), media_type=content_type)


# ==============================================================================
# WebSocket Real-Time Endpoints
# ==============================================================================

@app.websocket("/ws/coordinator")
async def coordinator_websocket_endpoint(websocket: WebSocket) -> None:
    """Real-time WebSocket for streaming Coordinator messages, Launch Cards, mutation badges, non-blocking petitions, and Handoff Cards."""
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
                await websocket.send_text(json.dumps({"type": "ERROR", "message": str(e)}))
    except WebSocketDisconnect:
        await hub.disconnect_coordinator(websocket)
    except Exception:
        await hub.disconnect_coordinator(websocket)


@app.websocket("/ws")
async def global_websocket_endpoint(websocket: WebSocket) -> None:
    """Global WebSocket connection for overall session list monitoring."""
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
                    req = FirewallDecisionRequest(decision=decision)
                    await resolve_firewall_decision(session_id, call_id, req)

                elif action == "pause":
                    await pause_session(session_id)

                elif action == "resume":
                    await resume_session(session_id)

                elif action == "step":
                    await step_session(session_id)

            except Exception as e:
                await websocket.send_text(json.dumps({"type": "ERROR", "message": str(e)}))

    except WebSocketDisconnect:
        await hub.disconnect(websocket, session_id)
    except Exception as e:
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
    return response


@app.get("/")
async def root() -> Response:
    """Serve the Observer God-View Single-Page Application."""
    index_file = WEB_UI_DIR / "index.html"
    if index_file.exists():
        return FileResponse(str(index_file), media_type="text/html")
    return HTMLResponse("<h2>Sovereign Council Observer UI Loading...</h2>")
