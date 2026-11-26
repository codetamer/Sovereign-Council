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
from typing import Any, Dict, List, Optional, Set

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

def get_session_dir(session_id: str) -> Path:
    if not session_id or ".." in session_id or "/" in session_id or "\\" in session_id:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    sdir = (WORKSPACES_DIR / session_id).resolve()
    try:
        sdir.relative_to(WORKSPACES_DIR.resolve())
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid session ID")
    sdir.mkdir(parents=True, exist_ok=True)
    return sdir


def get_db_path(session_id: str) -> Path:
    return get_session_dir(session_id) / "council.db"


def init_session_db(session_id: str) -> Path:
    """Initialize SQLite WAL database with Section 7 schema if not already initialized."""
    db_path = get_db_path(session_id)
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        cursor = conn.cursor()

        cursor.executescript("""
        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            parent_session_id TEXT,
            forked_from_seq_id INTEGER,
            title TEXT NOT NULL,
            objective TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PAUSED',
            config_json TEXT NOT NULL,
            budget_limit_usd REAL NOT NULL DEFAULT 10.0,
            total_cost_usd REAL NOT NULL DEFAULT 0.0,
            created_at TEXT NOT NULL DEFAULT (datetime('now')),
            auto_close_on_handoff INTEGER NOT NULL DEFAULT 0,
            closing_initiator_seat_id TEXT
        );

        CREATE TABLE IF NOT EXISTS seats (
            id TEXT NOT NULL,
            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            display_name TEXT NOT NULL,
            provider TEXT NOT NULL,
            model_id TEXT NOT NULL,
            role_brief TEXT NOT NULL,
            state TEXT NOT NULL DEFAULT 'PARKED',
            last_seen_seq_id INTEGER NOT NULL DEFAULT 0,
            context_checkpoint_seq_id INTEGER NOT NULL DEFAULT 0,
            memory_checkpoint_text TEXT,
            total_cost_usd REAL NOT NULL DEFAULT 0.0,
            config_json TEXT NOT NULL DEFAULT '{}',
            PRIMARY KEY (session_id, id)
        );

        CREATE TABLE IF NOT EXISTS events (
            seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            wave_id INTEGER NOT NULL DEFAULT 1,
            seat_id TEXT,
            event_type TEXT NOT NULL,
            visibility TEXT NOT NULL,
            target_seats_json TEXT NOT NULL DEFAULT '[]',
            payload_json TEXT NOT NULL,
            git_commit_sha TEXT,
            input_tokens INTEGER NOT NULL DEFAULT 0,
            cached_tokens INTEGER NOT NULL DEFAULT 0,
            output_tokens INTEGER NOT NULL DEFAULT 0,
            cost_usd REAL NOT NULL DEFAULT 0.0,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS ipc_audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            seq_id INTEGER REFERENCES events(seq_id),
            seat_id TEXT NOT NULL,
            bridge_module TEXT NOT NULL,
            action TEXT NOT NULL,
            request_summary_json TEXT NOT NULL,
            firewall_decision TEXT NOT NULL,
            latency_ms INTEGER DEFAULT 0,
            created_at TEXT NOT NULL DEFAULT (datetime('now'))
        );

        CREATE INDEX IF NOT EXISTS idx_events_session_seq ON events(session_id, seq_id);
        CREATE INDEX IF NOT EXISTS idx_events_visibility ON events(session_id, visibility, seq_id);
        CREATE INDEX IF NOT EXISTS idx_ipc_session ON ipc_audit_log(session_id, id);
        """)
        # Ensure v2.1 session columns exist if database was created under previous schema
        cur = conn.execute("PRAGMA table_info(sessions);")
        existing_cols = {row[1] for row in cur.fetchall()}
        if "auto_close_on_handoff" not in existing_cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN auto_close_on_handoff INTEGER NOT NULL DEFAULT 0;")
        if "closing_initiator_seat_id" not in existing_cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN closing_initiator_seat_id TEXT;")
        conn.commit()
    return db_path


def init_workspace_dirs(session_id: str) -> None:
    """Create directory structure matching Section 2 topology."""
    sdir = get_session_dir(session_id)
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


async def handle_manager_event(event: Dict[str, Any]) -> None:
    """Callback for CouncilManager events."""
    session_id = event.get("session_id")
    if session_id:
        await hub.broadcast_to_session(session_id, event)
    ev_type = event.get("type") or event.get("event_type")
    if ev_type in (
        "CLOSING_WINDOW",
        "AWAITING_REVIEW",
        "COORDINATOR_PETITION",
        "MUTATION_BADGE",
        "HANDOFF_CARD",
        "SEAT_JOINED",
        "SEAT_REMOVED",
    ):
        await hub.broadcast_coordinator(event)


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
    parent_db_path = get_db_path(parent_session_id)
    if not parent_db_path.exists():
        raise HTTPException(status_code=404, detail=f"Parent session {parent_session_id} not found")

    new_sid = new_session_id or f"{parent_session_id}_fork_{target_seq_id}_{uuid.uuid4().hex[:6]}"
    new_sdir = get_session_dir(new_sid)
    init_workspace_dirs(new_sid)
    init_session_db(new_sid)
    new_db_path = get_db_path(new_sid)

    # 1. Copy rows where seq_id <= target_seq_id
    with sqlite3.connect(str(parent_db_path)) as p_conn:
        p_conn.row_factory = sqlite3.Row
        parent_row = p_conn.execute("SELECT * FROM sessions WHERE id = ?", (parent_session_id,)).fetchone()
        if not parent_row:
            raise HTTPException(status_code=404, detail="Parent session row missing in database")

        seat_rows = p_conn.execute("SELECT * FROM seats WHERE session_id = ?", (parent_session_id,)).fetchall()
        event_rows = p_conn.execute("SELECT * FROM events WHERE session_id = ? AND seq_id <= ? ORDER BY seq_id ASC", (parent_session_id, target_seq_id)).fetchall()
        ipc_rows = p_conn.execute("SELECT * FROM ipc_audit_log WHERE session_id = ? AND (seq_id IS NULL OR seq_id <= ?) ORDER BY id ASC", (parent_session_id, target_seq_id)).fetchall()

    with sqlite3.connect(str(new_db_path)) as n_conn:
        n_cursor = n_conn.cursor()
        new_title = title or f"{parent_row['title']} (Fork @ seq {target_seq_id})"
        # Insert cloned session row in PAUSED state
        n_cursor.execute("""
            INSERT INTO sessions (id, parent_session_id, forked_from_seq_id, title, objective, status, config_json, budget_limit_usd, total_cost_usd)
            VALUES (?, ?, ?, ?, ?, 'PAUSED', ?, ?, ?)
        """, (
            new_sid,
            parent_session_id,
            target_seq_id,
            new_title,
            parent_row["objective"],
            parent_row["config_json"],
            parent_row["budget_limit_usd"],
            sum(r["cost_usd"] for r in event_rows),
        ))

        # Insert seats
        for seat in seat_rows:
            n_cursor.execute("""
                INSERT INTO seats (id, session_id, display_name, provider, model_id, role_brief, state, last_seen_seq_id, context_checkpoint_seq_id, memory_checkpoint_text, total_cost_usd, config_json)
                VALUES (?, ?, ?, ?, ?, ?, 'PARKED', ?, ?, ?, ?, ?)
            """, (
                seat["id"],
                new_sid,
                seat["display_name"],
                seat["provider"],
                seat["model_id"],
                seat["role_brief"],
                min(seat["last_seen_seq_id"], target_seq_id),
                min(seat["context_checkpoint_seq_id"], target_seq_id),
                seat["memory_checkpoint_text"],
                seat["total_cost_usd"],
                seat["config_json"],
            ))

        # Insert events
        latest_git_sha = None
        for ev in event_rows:
            if ev["git_commit_sha"]:
                latest_git_sha = ev["git_commit_sha"]
            n_cursor.execute("""
                INSERT INTO events (seq_id, session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json, git_commit_sha, input_tokens, cached_tokens, output_tokens, cost_usd, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                ev["seq_id"],
                new_sid,
                ev["wave_id"],
                ev["seat_id"],
                ev["event_type"],
                ev["visibility"],
                ev["target_seats_json"],
                ev["payload_json"],
                ev["git_commit_sha"],
                ev["input_tokens"],
                ev["cached_tokens"],
                ev["output_tokens"],
                ev["cost_usd"],
                ev["created_at"],
            ))

        # Insert IPC audit logs
        for ipc in ipc_rows:
            n_cursor.execute("""
                INSERT INTO ipc_audit_log (id, session_id, seq_id, seat_id, bridge_module, action, request_summary_json, firewall_decision, latency_ms, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                ipc["id"],
                new_sid,
                ipc["seq_id"],
                ipc["seat_id"],
                ipc["bridge_module"],
                ipc["action"],
                ipc["request_summary_json"],
                ipc["firewall_decision"],
                ipc["latency_ms"],
                ipc["created_at"],
            ))

        n_conn.commit()

    # 2. Clone /shared/ and checkout latest git commit at or before target_seq_id
    parent_shared = get_session_dir(parent_session_id) / "shared"
    new_shared = new_sdir / "shared"
    if parent_shared.exists():
        if new_shared.exists():
            shutil.rmtree(new_shared)
        shutil.copytree(parent_shared, new_shared, symlinks=True)

        if latest_git_sha and (new_shared / ".git").exists():
            try:
                subprocess.run(["git", "checkout", latest_git_sha], cwd=new_shared, check=True, capture_output=True)
            except Exception as e:
                print(f"[Warning] Git checkout {latest_git_sha} during fork failed: {e}")

    # 3. Snapshot private directories
    parent_private = get_session_dir(parent_session_id) / "private"
    new_private = new_sdir / "private"
    if parent_private.exists():
        for seat_dir in parent_private.iterdir():
            if seat_dir.is_dir():
                target_private_seat = new_private / seat_dir.name
                if not target_private_seat.exists():
                    shutil.copytree(seat_dir, target_private_seat, symlinks=True)

    return new_sid


# ==============================================================================
# REST API: Sessions Management
# ==============================================================================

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
                    with sqlite3.connect(str(db_path)) as conn:
                        conn.row_factory = sqlite3.Row
                        cur = conn.cursor()
                        s_row = cur.execute("SELECT * FROM sessions WHERE id = ?", (item.name,)).fetchone()
                        if s_row:
                            seat_count = cur.execute("SELECT COUNT(*) FROM seats WHERE session_id = ?", (item.name,)).fetchone()[0]
                            event_count = cur.execute("SELECT COUNT(*) FROM events WHERE session_id = ?", (item.name,)).fetchone()[0]
                            closing_initiator = s_row["closing_initiator_seat_id"] if "closing_initiator_seat_id" in s_row.keys() else None
                            sessions.append({
                                "id": s_row["id"],
                                "parent_session_id": s_row["parent_session_id"],
                                "forked_from_seq_id": s_row["forked_from_seq_id"],
                                "title": s_row["title"],
                                "objective": s_row["objective"],
                                "status": s_row["status"],
                                "budget_limit_usd": s_row["budget_limit_usd"],
                                "total_cost_usd": s_row["total_cost_usd"],
                                "seat_count": seat_count,
                                "event_count": event_count,
                                "created_at": s_row["created_at"],
                                "closing_initiator_seat_id": closing_initiator,
                            })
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
    sdir = get_session_dir(session_id)
    for rel_path, content in initial_files.items():
        fpath = sdir / rel_path
        fpath.parent.mkdir(parents=True, exist_ok=True)
        fpath.write_text(content)

    with sqlite3.connect(str(db_path)) as conn:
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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        s_row = cur.execute("SELECT * FROM sessions WHERE id = ?", (session_id,)).fetchone()
        if not s_row:
            raise HTTPException(status_code=404, detail="Session not found")

        seats_rows = cur.execute("SELECT * FROM seats WHERE session_id = ?", (session_id,)).fetchall()
        event_count = cur.execute("SELECT COUNT(*) FROM events WHERE session_id = ?", (session_id,)).fetchone()[0]
        pending_fw_count = cur.execute("SELECT COUNT(*) FROM ipc_audit_log WHERE session_id = ? AND firewall_decision = 'PENDING_OBSERVER'", (session_id,)).fetchone()[0]

        closing_initiator = s_row["closing_initiator_seat_id"] if "closing_initiator_seat_id" in s_row.keys() else None
        agreed_count = None
        total_active = len(seats_rows)
        agreed_seats = []
        pending_seats = []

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

        if agreed_count is None:
            if s_row["status"] == "AWAITING_REVIEW":
                agreed_count = total_active
                agreed_seats = [r["id"] for r in seats_rows]
                pending_seats = []
            elif s_row["status"] == "CLOSING_WINDOW":
                agreed_count = 1
                agreed_seats = [closing_initiator] if closing_initiator else []
                pending_seats = [r["id"] for r in seats_rows if r["id"] != closing_initiator]

        return {
            "id": s_row["id"],
            "parent_session_id": s_row["parent_session_id"],
            "forked_from_seq_id": s_row["forked_from_seq_id"],
            "title": s_row["title"],
            "objective": s_row["objective"],
            "status": s_row["status"],
            "budget_limit_usd": s_row["budget_limit_usd"],
            "total_cost_usd": s_row["total_cost_usd"],
            "created_at": s_row["created_at"],
            "event_count": event_count,
            "pending_firewall_count": pending_fw_count,
            "closing_initiator_seat_id": closing_initiator,
            "agreed_count": agreed_count,
            "total_active": total_active,
            "agreed_seats": agreed_seats,
            "pending_seats": pending_seats,
            "seats": [
                {
                    "id": r["id"],
                    "display_name": r["display_name"],
                    "provider": r["provider"],
                    "model_id": r["model_id"],
                    "role_brief": r["role_brief"],
                    "state": r["state"],
                    "total_cost_usd": r["total_cost_usd"],
                    "last_seen_seq_id": r["last_seen_seq_id"],
                }
                for r in seats_rows
            ],
        }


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
        with sqlite3.connect(str(db_path)) as conn:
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
    if runtime:
        await mgr.resume_council(session_id)
    else:
        with sqlite3.connect(str(db_path)) as conn:
            conn.execute("UPDATE sessions SET status = 'RUNNING' WHERE id = ?", (session_id,))
            conn.commit()

    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STATE",
        "session_id": session_id,
        "status": "RUNNING",
    })
    return {"status": "ok", "session_status": "RUNNING"}


@app.post("/api/sessions/{session_id}/step")
async def step_session(session_id: str) -> Dict[str, Any]:
    """Execute a single wave / step."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    mgr = get_council_manager()
    runtime = await mgr.ensure_runtime(session_id)
    if runtime:
        await mgr.step_council(session_id)

    await hub.broadcast_to_session(session_id, {
        "type": "SESSION_STEP",
        "session_id": session_id,
    })
    return {"status": "ok", "message": "Step triggered"}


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

@app.post("/api/coordinator/message")
async def post_coordinator_message(req: CoordinatorMessageRequest) -> Dict[str, Any]:
    """Process message through ControlPlaneCoordinator."""
    coord = get_coordinator()
    result = await coord.process_user_message(req.message, req.active_session_id)

    # Broadcast coordinator message to WebSocket
    await hub.broadcast_coordinator({
        "type": "COORDINATOR_MESSAGE",
        "role": "coordinator",
        "content": result.get("response", ""),
        "tool_calls": result.get("tool_calls", []),
        "cost_usd": result.get("cost_usd", 0.0),
        "active_session_id": req.active_session_id,
        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    })

    # Broadcast launch card or mutation badges if tools were invoked
    for tc in result.get("tool_calls", []):
        tname = tc.get("name")
        targs = tc.get("arguments", {})
        if tname == "create_council":
            await hub.broadcast_coordinator({
                "type": "LAUNCH_CARD",
                "card": targs,
                "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            })
        elif tname in ("add_seat", "remove_seat", "control_council", "end_council"):
            await hub.broadcast_coordinator({
                "type": "MUTATION_BADGE",
                "type_name": "add" if tname == "add_seat" else ("remove" if tname == "remove_seat" else "control"),
                "text": f"Executed tool: {tname}",
                "details": targs,
                "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            })

    return result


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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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
                "wave_id": r["wave_id"],
                "seat_id": r["seat_id"],
                "event_type": r["event_type"],
                "visibility": r["visibility"],
                "target_seats": json.loads(r["target_seats_json"] or "[]"),
                "payload": json.loads(r["payload_json"] or "{}"),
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
    with sqlite3.connect(str(db_path)) as conn:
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
    with sqlite3.connect(str(db_path)) as conn:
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
async def list_seats(session_id: str) -> List[Dict[str, Any]]:
    """List all council seats with status and USD spend."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM seats WHERE session_id = ?", (session_id,)).fetchall()
        return [
            {
                "id": r["id"],
                "display_name": r["display_name"],
                "provider": r["provider"],
                "model_id": r["model_id"],
                "role_brief": r["role_brief"],
                "state": r["state"],
                "total_cost_usd": r["total_cost_usd"],
                "last_seen_seq_id": r["last_seen_seq_id"],
                "config": json.loads(r["config_json"] or "{}"),
            }
            for r in rows
        ]


@app.get("/api/sessions/{session_id}/seats/{seat_id}/mind")
async def get_seat_mind(session_id: str, seat_id: str) -> Dict[str, Any]:
    """Retrieve unfiltered thoughts, private scratchpad outputs, and DMs for a seat."""
    db_path = get_db_path(session_id)
    if not db_path.exists():
        raise HTTPException(status_code=404, detail="Session not found")

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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
                "request_summary": json.loads(r["request_summary_json"] or "{}"),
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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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
                "request_summary": json.loads(r["request_summary_json"] or "{}"),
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

    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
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
                    coord = get_coordinator()
                    res = await coord.process_user_message(user_msg, active_sid)
                    await websocket.send_text(json.dumps({
                        "type": "COORDINATOR_MESSAGE",
                        "role": "coordinator",
                        "content": res.get("response", ""),
                        "tool_calls": res.get("tool_calls", []),
                        "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    }))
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


@app.get("/")
async def root() -> Response:
    """Serve the Observer God-View Single-Page Application."""
    index_file = WEB_UI_DIR / "index.html"
    if index_file.exists():
        return FileResponse(str(index_file), media_type="text/html")
    return HTMLResponse("<h2>Sovereign Council Observer UI Loading...</h2>")
