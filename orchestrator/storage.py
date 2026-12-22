"""Sovereign Multi-Seat AI Council — SQLite WAL Storage & Time-Travel Engine.

This module implements the complete persistence layer specified in Section 7 of
the Master Architecture Plan:
- Full SQLite WAL schema with tables: sessions, seats, events, ipc_audit_log.
- Performance PRAGMAs: journal_mode=WAL, synchronous=NORMAL, foreign_keys=ON, busy_timeout=5000.
- Atomic transactional event logging with sequence ID incrementation.
- Strict visibility projection (PUBLIC, PRIVATE, WHISPER, USER_DM).
- Cumulative USD cost accounting and automatic BUDGET_PAUSED threshold triggers.
- Exact Time-Travel Forking (`fork_session`) preserving timeline snapshots and Git HEAD commits.
- Dual Synchronous & Asynchronous interface for flexible engine and UI consumption.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import threading
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

logger = logging.getLogger("council.storage")


# =====================================================================
# Data Records (Typed Models)
# =====================================================================

VALID_LIFECYCLE_MODES = ("mission", "continuous", "bounded")


def normalize_lifecycle_mode(raw: Optional[str]) -> Optional[str]:
    """Normalize lifecycle_mode string or return None when unset."""
    if raw is None:
        return None
    val = str(raw).strip().lower()
    if not val:
        return None
    if val not in VALID_LIFECYCLE_MODES:
        raise ValueError(
            f"Invalid lifecycle_mode '{raw}'. Must be one of: {', '.join(VALID_LIFECYCLE_MODES)}."
        )
    return val


def validate_lifecycle_config(
    lifecycle_mode: Optional[str],
    *,
    max_waves: Optional[int] = None,
    cycle_budget_usd: Optional[float] = None,
    max_waves_per_cycle: Optional[int] = None,
    require_mode: bool = True,
) -> Dict[str, Any]:
    """Validate explicit lifecycle_mode and optional/required wave/budget caps."""
    mode = normalize_lifecycle_mode(lifecycle_mode)
    if require_mode and mode is None:
        raise ValueError(
            "lifecycle_mode is required (no static default). Choose one of: mission, continuous, bounded."
        )

    def _pos_int(val: Any, name: str) -> Optional[int]:
        if val is None or val == "":
            return None
        try:
            iv = int(val)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a positive integer.") from exc
        if iv < 1:
            raise ValueError(f"{name} must be >= 1.")
        return iv

    def _pos_float(val: Any, name: str) -> Optional[float]:
        if val is None or val == "":
            return None
        try:
            fv = float(val)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a positive number.") from exc
        if fv <= 0.0:
            raise ValueError(f"{name} must be > 0.")
        return round(fv, 4)

    n_max_waves = _pos_int(max_waves, "max_waves")
    n_max_waves_per_cycle = _pos_int(max_waves_per_cycle, "max_waves_per_cycle")
    n_cycle_budget = _pos_float(cycle_budget_usd, "cycle_budget_usd")

    if mode == "bounded" and n_max_waves is None and n_cycle_budget is None:
        raise ValueError(
            "bounded lifecycle_mode requires at least one explicit cap: max_waves and/or cycle_budget_usd."
        )

    return {
        "lifecycle_mode": mode,
        "max_waves": n_max_waves,
        "max_waves_per_cycle": n_max_waves_per_cycle,
        "cycle_budget_usd": n_cycle_budget,
    }


@dataclass
class SessionRecord:
    """Represents a session record in the council database."""
    id: str
    title: str
    objective: str
    parent_session_id: Optional[str] = None
    forked_from_seq_id: Optional[int] = None
    status: str = "PAUSED"  # RUNNING | PAUSED | QUIET_PARKED | BUDGET_PAUSED | COMPLETED | CLOSING_WINDOW | AWAITING_REVIEW | TERMINATED
    config_json: str = "{}"
    budget_limit_usd: float = 10.0
    total_cost_usd: float = 0.0
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    auto_close_on_handoff: int = 0
    closing_initiator_seat_id: Optional[str] = None
    lifecycle_mode: Optional[str] = None  # mission | continuous | bounded | None (legacy unspecified)
    max_waves_per_cycle: Optional[int] = None
    cycle_budget_usd: Optional[float] = None
    max_waves: Optional[int] = None
    cycle_start_wave: int = 0
    cycle_start_cost_usd: float = 0.0

    @property
    def config(self) -> Dict[str, Any]:
        """Parsed configuration dictionary."""
        try:
            return json.loads(self.config_json)
        except Exception:
            return {}

    @property
    def is_budget_exceeded(self) -> bool:
        """Whether session total cost has exceeded budget limit (<= 0.0 is unlimited)."""
        if self.budget_limit_usd <= 0.0:
            return False
        return self.total_cost_usd >= self.budget_limit_usd


@dataclass
class SeatRecord:
    """Represents an agent seat in a council session."""
    id: str
    session_id: str
    display_name: str
    provider: str
    model_id: str
    role_brief: str
    state: str = "PARKED"  # PARKED | QUEUED | THINKING | EXECUTING | ERROR
    last_seen_seq_id: int = 0
    context_checkpoint_seq_id: int = 0
    memory_checkpoint_text: Optional[str] = None
    total_cost_usd: float = 0.0
    config_json: str = "{}"
    status: str = "ACTIVE"  # ACTIVE | REMOVED
    joined_at_seq_id: int = 0
    removed_at_seq_id: Optional[int] = None
    onboarding_mode: str = "full_public"

    def __post_init__(self) -> None:
        if self.onboarding_mode == "full_public":
            cfg = self.config
            if cfg.get("onboarding_mode"):
                self.onboarding_mode = str(cfg["onboarding_mode"])
        self.onboarding_mode = (self.onboarding_mode or "full_public").lower()

    @property
    def is_active(self) -> bool:
        """Whether seat is currently active in the council."""
        return self.status == "ACTIVE"

    @property
    def config(self) -> Dict[str, Any]:
        """Parsed configuration dictionary."""
        try:
            return json.loads(self.config_json)
        except Exception:
            return {}


@dataclass
class CoordinatorMessageRecord:
    """Represents a coordinator message record."""
    role: str
    content: str
    id: Optional[int] = None
    active_session_id: Optional[str] = None
    tool_calls_json: str = "[]"
    cost_usd: float = 0.0
    created_at: Optional[str] = None

    @property
    def tool_calls(self) -> List[Dict[str, Any]]:
        """Parsed tool calls list."""
        try:
            return json.loads(self.tool_calls_json)
        except Exception:
            return []


# Type alias for convenience
CoordinatorMessage = CoordinatorMessageRecord


@dataclass
class EventRecord:
    """Represents an event log record in a council session."""
    session_id: str
    wave_id: int
    event_type: str  # THOUGHT | BOARD_POST | WHISPER | USER_DM | OBSERVER_POST | TOOL_CALL | TOOL_RESULT | GIT_COMMIT | PASS | SYSTEM_NOTE
    visibility: str  # PUBLIC | PRIVATE | WHISPER | USER_DM
    seq_id: Optional[int] = None
    seat_id: Optional[str] = None  # None for Observer broadcasts / system events
    target_seats: List[str] = field(default_factory=list)
    payload: Any = field(default_factory=dict)
    git_commit_sha: Optional[str] = None
    input_tokens: int = 0
    cached_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    created_at: Optional[str] = None

    @property
    def target_seats_json(self) -> str:
        """JSON serialized target seats."""
        return json.dumps(self.target_seats)

    @property
    def payload_json(self) -> str:
        """JSON serialized payload."""
        if isinstance(self.payload, str):
            return self.payload
        try:
            return json.dumps(self.payload)
        except Exception:
            return json.dumps(str(self.payload))


@dataclass
class IPCAuditRecord:
    """Represents an IPC / Host Broker audit log entry."""
    session_id: str
    seat_id: str
    bridge_module: str  # search | fetch | papers | browser | market | mcp
    action: str
    firewall_decision: str  # ALLOWED | BLOCKED | PENDING_OBSERVER | APPROVED | REJECTED
    id: Optional[int] = None
    seq_id: Optional[int] = None
    request_summary: Any = field(default_factory=dict)
    latency_ms: int = 0
    created_at: Optional[str] = None

    @property
    def request_summary_json(self) -> str:
        """JSON serialized request summary."""
        if isinstance(self.request_summary, str):
            return self.request_summary
        try:
            return json.dumps(self.request_summary)
        except Exception:
            return json.dumps(str(self.request_summary))


# =====================================================================
# Database Schema Definitions
# =====================================================================

SQL_SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA busy_timeout = 5000;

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
    closing_initiator_seat_id TEXT,
    lifecycle_mode TEXT,
    max_waves_per_cycle INTEGER,
    cycle_budget_usd REAL,
    max_waves INTEGER,
    cycle_start_wave INTEGER NOT NULL DEFAULT 0,
    cycle_start_cost_usd REAL NOT NULL DEFAULT 0.0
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
    status TEXT NOT NULL DEFAULT 'ACTIVE',
    joined_at_seq_id INTEGER NOT NULL DEFAULT 0,
    removed_at_seq_id INTEGER,
    onboarding_mode TEXT NOT NULL DEFAULT 'full_public',
    PRIMARY KEY (session_id, id)
);

CREATE TABLE IF NOT EXISTS coordinator_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    role TEXT NOT NULL,
    active_session_id TEXT,
    content TEXT NOT NULL,
    tool_calls_json TEXT DEFAULT '[]',
    cost_usd REAL DEFAULT 0.0,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS events (
    seq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    wave_id INTEGER NOT NULL,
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
CREATE INDEX IF NOT EXISTS idx_events_wave ON events(session_id, wave_id);
CREATE INDEX IF NOT EXISTS idx_ipc_session ON ipc_audit_log(session_id, id);
CREATE INDEX IF NOT EXISTS idx_seats_session ON seats(session_id, id);
CREATE INDEX IF NOT EXISTS idx_coordinator_messages_session ON coordinator_messages(active_session_id);
CREATE INDEX IF NOT EXISTS idx_events_seat ON events(session_id, seat_id, seq_id);
"""


# =====================================================================
# Synchronous Storage Engine
# =====================================================================

class ManagedConnection(sqlite3.Connection):
    """SQLite connection context manager that cleanly closes on __exit__."""

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            if exc_type is not None and self.in_transaction:
                try:
                    self.rollback()
                except Exception:
                    pass
            super().__exit__(exc_type, exc_val, exc_tb)
        finally:
            self.close()


class Storage:
    """Production SQLite WAL Storage Engine for Sovereign Multi-Seat Council.
    
    Provides ACID event logging, strict visibility projection, cost tracking,
    and exact time-travel cloning logic.
    """

    def __init__(self, db_path: Union[str, Path], session_id: Optional[str] = None):
        """Initialize the storage engine.
        
        Args:
            db_path: Path to the SQLite database file (e.g. `workspaces/<sid>/council.db`).
            session_id: Optional default session ID for scoped queries.
        """
        self.db_path = Path(db_path)
        self.session_id = session_id
        self._lock = threading.RLock()
        
        # Ensure parent directory exists
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.init_db()

    def get_connection(self) -> sqlite3.Connection:
        """Create and configure a SQLite connection with WAL PRAGMAs."""
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=10.0,
            check_same_thread=False,
            isolation_level=None,  # Explicit transaction management
            factory=ManagedConnection,
        )
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("PRAGMA busy_timeout = 5000;")
            return conn
        except Exception:
            conn.close()
            raise

    def init_db(self) -> None:
        """Initialize SQLite database with complete WAL schema, indices, and v2.1 automatic migrations."""
        with self._lock:
            with sqlite3.connect(str(self.db_path), timeout=10.0, factory=ManagedConnection) as conn:
                conn.execute("PRAGMA journal_mode = WAL;")
                conn.execute("PRAGMA synchronous = NORMAL;")
                conn.execute("PRAGMA foreign_keys = ON;")
                conn.execute("PRAGMA busy_timeout = 5000;")
                conn.executescript(SQL_SCHEMA)
                self._run_migrations(conn)

    def _run_migrations(self, conn: sqlite3.Connection) -> None:
        """Execute non-destructive schema migrations for existing databases."""
        # 1. Sessions table migrations
        cur = conn.execute("PRAGMA table_info(sessions);")
        session_cols = {row[1] for row in cur.fetchall()}
        if session_cols:
            if "auto_close_on_handoff" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN auto_close_on_handoff INTEGER NOT NULL DEFAULT 0;")
            if "closing_initiator_seat_id" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN closing_initiator_seat_id TEXT;")
            if "lifecycle_mode" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN lifecycle_mode TEXT;")
            if "max_waves_per_cycle" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN max_waves_per_cycle INTEGER;")
            if "cycle_budget_usd" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN cycle_budget_usd REAL;")
            if "max_waves" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN max_waves INTEGER;")
            if "cycle_start_wave" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN cycle_start_wave INTEGER NOT NULL DEFAULT 0;")
            if "cycle_start_cost_usd" not in session_cols:
                conn.execute("ALTER TABLE sessions ADD COLUMN cycle_start_cost_usd REAL NOT NULL DEFAULT 0.0;")

        # 2. Seats table migrations
        cur = conn.execute("PRAGMA table_info(seats);")
        seat_cols = {row[1] for row in cur.fetchall()}
        if seat_cols:
            if "status" not in seat_cols:
                conn.execute("ALTER TABLE seats ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE';")
            if "joined_at_seq_id" not in seat_cols:
                conn.execute("ALTER TABLE seats ADD COLUMN joined_at_seq_id INTEGER NOT NULL DEFAULT 0;")
            if "removed_at_seq_id" not in seat_cols:
                conn.execute("ALTER TABLE seats ADD COLUMN removed_at_seq_id INTEGER;")
            if "onboarding_mode" not in seat_cols:
                conn.execute("ALTER TABLE seats ADD COLUMN onboarding_mode TEXT NOT NULL DEFAULT 'full_public';")

        # 3. Coordinator messages table & index check
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS coordinator_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                role TEXT NOT NULL,
                active_session_id TEXT,
                content TEXT NOT NULL,
                tool_calls_json TEXT DEFAULT '[]',
                cost_usd REAL DEFAULT 0.0,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_coordinator_messages_session ON coordinator_messages(active_session_id);"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_seat ON events(session_id, seat_id, seq_id);"
        )

    # -----------------------------------------------------------------
    # Session Operations
    # -----------------------------------------------------------------

    @staticmethod
    def _row_to_session(row: sqlite3.Row) -> SessionRecord:
        """Convert a sqlite3.Row to SessionRecord."""
        keys = row.keys()
        auto_close = int(row["auto_close_on_handoff"]) if "auto_close_on_handoff" in keys and row["auto_close_on_handoff"] is not None else 0
        closing_initiator = row["closing_initiator_seat_id"] if "closing_initiator_seat_id" in keys else None
        lifecycle_mode = row["lifecycle_mode"] if "lifecycle_mode" in keys else None
        max_waves_per_cycle = int(row["max_waves_per_cycle"]) if "max_waves_per_cycle" in keys and row["max_waves_per_cycle"] is not None else None
        cycle_budget_usd = float(row["cycle_budget_usd"]) if "cycle_budget_usd" in keys and row["cycle_budget_usd"] is not None else None
        max_waves = int(row["max_waves"]) if "max_waves" in keys and row["max_waves"] is not None else None
        cycle_start_wave = int(row["cycle_start_wave"]) if "cycle_start_wave" in keys and row["cycle_start_wave"] is not None else 0
        cycle_start_cost_usd = float(row["cycle_start_cost_usd"]) if "cycle_start_cost_usd" in keys and row["cycle_start_cost_usd"] is not None else 0.0

        return SessionRecord(
            id=row["id"],
            parent_session_id=row["parent_session_id"],
            forked_from_seq_id=row["forked_from_seq_id"],
            title=row["title"],
            objective=row["objective"],
            status=row["status"],
            config_json=row["config_json"],
            budget_limit_usd=float(row["budget_limit_usd"]),
            total_cost_usd=float(row["total_cost_usd"]),
            created_at=row["created_at"],
            auto_close_on_handoff=auto_close,
            closing_initiator_seat_id=closing_initiator,
            lifecycle_mode=lifecycle_mode,
            max_waves_per_cycle=max_waves_per_cycle,
            cycle_budget_usd=cycle_budget_usd,
            max_waves=max_waves,
            cycle_start_wave=cycle_start_wave,
            cycle_start_cost_usd=cycle_start_cost_usd,
        )

    def create_session(
        self,
        id: Optional[str] = None,
        title: str = "",
        objective: str = "",
        config: Optional[Dict[str, Any]] = None,
        budget_limit_usd: float = 10.0,
        parent_session_id: Optional[str] = None,
        forked_from_seq_id: Optional[int] = None,
        status: str = "PAUSED",
        session_id: Optional[str] = None,
        auto_close_on_handoff: Union[bool, int] = 0,
        closing_initiator_seat_id: Optional[str] = None,
        lifecycle_mode: Optional[str] = None,
        max_waves_per_cycle: Optional[int] = None,
        cycle_budget_usd: Optional[float] = None,
        max_waves: Optional[int] = None,
        cycle_start_wave: int = 0,
        cycle_start_cost_usd: float = 0.0,
    ) -> SessionRecord:
        """Create a new council session."""
        sess_id = id or session_id or self.session_id
        if not sess_id:
            raise ValueError("session_id or id must be provided")
        norm_mode = normalize_lifecycle_mode(lifecycle_mode)
        config_json = json.dumps(config or {})
        auto_close_int = 1 if auto_close_on_handoff else 0
        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO sessions (
                    id, parent_session_id, forked_from_seq_id, title, objective,
                    status, config_json, budget_limit_usd, total_cost_usd, created_at,
                    auto_close_on_handoff, closing_initiator_seat_id,
                    lifecycle_mode, max_waves_per_cycle, cycle_budget_usd, max_waves,
                    cycle_start_wave, cycle_start_cost_usd
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0.0, datetime('now'), ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sess_id,
                    parent_session_id,
                    forked_from_seq_id,
                    title,
                    objective,
                    status,
                    config_json,
                    budget_limit_usd,
                    auto_close_int,
                    closing_initiator_seat_id,
                    norm_mode,
                    max_waves_per_cycle,
                    cycle_budget_usd,
                    max_waves,
                    int(cycle_start_wave or 0),
                    float(cycle_start_cost_usd or 0.0),
                )
            )
            conn.execute("COMMIT;")
        
        if self.session_id is None:
            self.session_id = sess_id
            
        record = self.get_session(sess_id)
        if not record:
            raise RuntimeError(f"Failed to create session {sess_id}")
        return record

    def get_session(self, session_id: Optional[str] = None) -> Optional[SessionRecord]:
        """Retrieve a session by ID."""
        sid = session_id or self.session_id
        if not sid:
            return None
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute("SELECT * FROM sessions WHERE id = ?", (sid,))
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_session(row)

    def list_sessions(self) -> List[SessionRecord]:
        """List all sessions in the database."""
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute("SELECT * FROM sessions ORDER BY created_at DESC")
            return [self._row_to_session(row) for row in cursor.fetchall()]

    def update_session(
        self,
        session_id: Optional[str] = None,
        status: Optional[str] = None,
        title: Optional[str] = None,
        objective: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        budget_limit_usd: Optional[float] = None,
        auto_close_on_handoff: Optional[Union[bool, int]] = None,
        closing_initiator_seat_id: Optional[str] = None,
        lifecycle_mode: Optional[str] = None,
        max_waves_per_cycle: Optional[int] = None,
        cycle_budget_usd: Optional[float] = None,
        max_waves: Optional[int] = None,
        cycle_start_wave: Optional[int] = None,
        cycle_start_cost_usd: Optional[float] = None,
        clear_cycle_caps: bool = False,
    ) -> Optional[SessionRecord]:
        """Update session parameters."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        updates = []
        params = []
        if status is not None:
            updates.append("status = ?")
            params.append(status)
        if title is not None:
            updates.append("title = ?")
            params.append(title)
        if objective is not None:
            updates.append("objective = ?")
            params.append(objective)
        if config is not None:
            updates.append("config_json = ?")
            params.append(json.dumps(config))
        if budget_limit_usd is not None:
            updates.append("budget_limit_usd = ?")
            params.append(budget_limit_usd)
        if auto_close_on_handoff is not None:
            updates.append("auto_close_on_handoff = ?")
            params.append(1 if auto_close_on_handoff else 0)
        if closing_initiator_seat_id is not None:
            updates.append("closing_initiator_seat_id = ?")
            params.append(closing_initiator_seat_id)
        if lifecycle_mode is not None:
            if not str(lifecycle_mode).strip():
                raise ValueError("lifecycle_mode cannot be empty or whitespace.")
            updates.append("lifecycle_mode = ?")
            params.append(normalize_lifecycle_mode(lifecycle_mode))
        if clear_cycle_caps:
            if max_waves_per_cycle is None:
                updates.append("max_waves_per_cycle = NULL")
            if cycle_budget_usd is None:
                updates.append("cycle_budget_usd = NULL")
            if max_waves is None:
                updates.append("max_waves = NULL")
        if max_waves_per_cycle is not None:
            updates.append("max_waves_per_cycle = ?")
            params.append(int(max_waves_per_cycle))
        if cycle_budget_usd is not None:
            updates.append("cycle_budget_usd = ?")
            params.append(float(cycle_budget_usd))
        if max_waves is not None:
            updates.append("max_waves = ?")
            params.append(int(max_waves))
        if cycle_start_wave is not None:
            updates.append("cycle_start_wave = ?")
            params.append(int(cycle_start_wave))
        if cycle_start_cost_usd is not None:
            updates.append("cycle_start_cost_usd = ?")
            params.append(float(cycle_start_cost_usd))

        if not updates:
            return self.get_session(sid)

        params.append(sid)
        sql = f"UPDATE sessions SET {', '.join(updates)} WHERE id = ?"
        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(sql, tuple(params))
            conn.execute("COMMIT;")

        return self.get_session(sid)

    def update_session_status(
        self,
        status: str,
        session_id: Optional[str] = None,
        closing_initiator_seat_id: Optional[str] = None,
    ) -> Optional[SessionRecord]:
        """Update session status and optionally closing initiator seat."""
        return self.update_session(
            session_id=session_id,
            status=status,
            closing_initiator_seat_id=closing_initiator_seat_id,
        )

    def set_closing_window(
        self,
        session_id: Optional[str] = None,
        closing_initiator_seat_id: Optional[str] = None,
        initiator_seat_id: Optional[str] = None,
    ) -> Optional[SessionRecord]:
        """Set session status to CLOSING_WINDOW and record closing initiator."""
        sid = session_id or self.session_id
        initiator = closing_initiator_seat_id or initiator_seat_id
        return self.update_session(
            session_id=sid,
            status="CLOSING_WINDOW",
            closing_initiator_seat_id=initiator,
        )

    def set_awaiting_review(self, session_id: Optional[str] = None) -> Optional[SessionRecord]:
        """Set session status to AWAITING_REVIEW."""
        return self.update_session(session_id=session_id, status="AWAITING_REVIEW")

    def set_completed(self, session_id: Optional[str] = None) -> Optional[SessionRecord]:
        """Set session status to COMPLETED."""
        return self.update_session(session_id=session_id, status="COMPLETED")

    def set_terminated(self, session_id: Optional[str] = None) -> Optional[SessionRecord]:
        """Set session status to TERMINATED."""
        return self.update_session(session_id=session_id, status="TERMINATED")

    # -----------------------------------------------------------------
    # Seat Operations
    # -----------------------------------------------------------------

    @staticmethod
    def _row_to_seat(row: sqlite3.Row) -> SeatRecord:
        """Convert a sqlite3.Row to SeatRecord."""
        keys = row.keys()
        status = row["status"] if "status" in keys and row["status"] is not None else "ACTIVE"
        joined_at_seq_id = int(row["joined_at_seq_id"]) if "joined_at_seq_id" in keys and row["joined_at_seq_id"] is not None else 0
        removed_at_seq_id = int(row["removed_at_seq_id"]) if "removed_at_seq_id" in keys and row["removed_at_seq_id"] is not None else None
        raw_onboarding = row["onboarding_mode"] if "onboarding_mode" in keys and row["onboarding_mode"] is not None else None
        if not raw_onboarding or raw_onboarding == "full_public":
            try:
                cfg = json.loads(row["config_json"] or "{}")
                if isinstance(cfg, dict) and cfg.get("onboarding_mode"):
                    raw_onboarding = str(cfg["onboarding_mode"])
            except Exception:
                pass
        onboarding_mode = (raw_onboarding or "full_public").lower()

        return SeatRecord(
            id=row["id"],
            session_id=row["session_id"],
            display_name=row["display_name"],
            provider=row["provider"],
            model_id=row["model_id"],
            role_brief=row["role_brief"],
            state=row["state"],
            last_seen_seq_id=int(row["last_seen_seq_id"]),
            context_checkpoint_seq_id=int(row["context_checkpoint_seq_id"]),
            memory_checkpoint_text=row["memory_checkpoint_text"],
            total_cost_usd=float(row["total_cost_usd"]),
            config_json=row["config_json"],
            status=status,
            joined_at_seq_id=joined_at_seq_id,
            removed_at_seq_id=removed_at_seq_id,
            onboarding_mode=onboarding_mode,
        )

    def upsert_seat(
        self,
        seat: Union[SeatRecord, str],
        display_name: Optional[str] = None,
        provider: Optional[str] = None,
        model_id: Optional[str] = None,
        role_brief: Optional[str] = None,
        session_id: Optional[str] = None,
        state: str = "PARKED",
        config: Optional[Dict[str, Any]] = None,
        status: Optional[str] = None,
        joined_at_seq_id: Optional[int] = None,
        removed_at_seq_id: Optional[int] = None,
        onboarding_mode: Optional[str] = None,
        reset_cost: bool = False,
        **kwargs: Any,
    ) -> SeatRecord:
        """Insert or update a seat record."""
        kw_joined = kwargs.get("joined_at_seq_id")
        kw_onboarding = kwargs.get("onboarding_mode")
        explicit_joined = (joined_at_seq_id is not None) or ("joined_at_seq_id" in kwargs and kw_joined is not None)
        explicit_onboarding = (onboarding_mode is not None) or ("onboarding_mode" in kwargs and kw_onboarding is not None)

        if isinstance(seat, str):
            sid = session_id or self.session_id
            cfg_dict = config if isinstance(config, dict) else {}
            resolved_onboarding = (
                onboarding_mode
                or kw_onboarding
                or cfg_dict.get("onboarding_mode")
                or "full_public"
            )
            if not explicit_onboarding and cfg_dict.get("onboarding_mode"):
                explicit_onboarding = True
            seat_record = SeatRecord(
                id=seat,
                session_id=sid or "",
                display_name=display_name or seat,
                provider=provider or "openai",
                model_id=model_id or "gpt-4o",
                role_brief=role_brief or "",
                state=state,
                config_json=json.dumps(config) if isinstance(config, dict) else (config or "{}"),
                status=status or kwargs.get("status", "ACTIVE"),
                joined_at_seq_id=joined_at_seq_id if joined_at_seq_id is not None else (kw_joined if kw_joined is not None else 0),
                removed_at_seq_id=removed_at_seq_id if removed_at_seq_id is not None else kwargs.get("removed_at_seq_id", None),
                onboarding_mode=str(resolved_onboarding).lower(),
            )
        else:
            seat_record = seat
            if status is not None:
                seat_record.status = status
            if joined_at_seq_id is not None:
                seat_record.joined_at_seq_id = joined_at_seq_id
            elif seat_record.joined_at_seq_id > 0:
                explicit_joined = True
            if removed_at_seq_id is not None:
                seat_record.removed_at_seq_id = removed_at_seq_id
            if onboarding_mode is not None:
                seat_record.onboarding_mode = str(onboarding_mode).lower()
            elif seat_record.onboarding_mode and seat_record.onboarding_mode != "full_public":
                explicit_onboarding = True

        sid = seat_record.session_id or self.session_id
        if not sid:
            raise ValueError("Seat must have a session_id")

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO seats (
                    id, session_id, display_name, provider, model_id, role_brief,
                    state, last_seen_seq_id, context_checkpoint_seq_id, memory_checkpoint_text,
                    total_cost_usd, config_json, status, joined_at_seq_id, removed_at_seq_id,
                    onboarding_mode
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id, id) DO UPDATE SET
                    display_name = excluded.display_name,
                    provider = excluded.provider,
                    model_id = excluded.model_id,
                    role_brief = excluded.role_brief,
                    state = excluded.state,
                    last_seen_seq_id = MAX(seats.last_seen_seq_id, excluded.last_seen_seq_id),
                    context_checkpoint_seq_id = MAX(seats.context_checkpoint_seq_id, excluded.context_checkpoint_seq_id),
                    memory_checkpoint_text = COALESCE(excluded.memory_checkpoint_text, seats.memory_checkpoint_text),
                    total_cost_usd = CASE
                        WHEN ? THEN excluded.total_cost_usd
                        ELSE MAX(seats.total_cost_usd, excluded.total_cost_usd)
                    END,
                    config_json = CASE WHEN excluded.config_json IS NOT NULL AND excluded.config_json != '{}' THEN excluded.config_json ELSE seats.config_json END,
                    status = excluded.status,
                    joined_at_seq_id = CASE
                        WHEN ? THEN excluded.joined_at_seq_id
                        WHEN seats.status = 'REMOVED' AND excluded.status = 'ACTIVE' THEN excluded.joined_at_seq_id
                        WHEN seats.joined_at_seq_id = 0 AND excluded.joined_at_seq_id > 0 THEN excluded.joined_at_seq_id
                        ELSE seats.joined_at_seq_id
                    END,
                    removed_at_seq_id = excluded.removed_at_seq_id,
                    onboarding_mode = CASE
                        WHEN ? THEN excluded.onboarding_mode
                        WHEN seats.status = 'REMOVED' AND excluded.status = 'ACTIVE' THEN excluded.onboarding_mode
                        ELSE seats.onboarding_mode
                    END
                """,
                (
                    seat_record.id,
                    sid,
                    seat_record.display_name,
                    seat_record.provider,
                    seat_record.model_id,
                    seat_record.role_brief,
                    seat_record.state,
                    seat_record.last_seen_seq_id,
                    seat_record.context_checkpoint_seq_id,
                    seat_record.memory_checkpoint_text,
                    seat_record.total_cost_usd,
                    seat_record.config_json,
                    seat_record.status,
                    seat_record.joined_at_seq_id,
                    seat_record.removed_at_seq_id,
                    seat_record.onboarding_mode,
                    1 if reset_cost else 0,
                    1 if explicit_joined else 0,
                    1 if explicit_onboarding else 0,
                )
            )
            conn.execute("COMMIT;")
        
        record = self.get_seat(seat_record.id, sid)
        if not record:
            raise RuntimeError(f"Failed to upsert seat {seat_record.id}")
        return record

    def add_seat_record(
        self,
        seat: Union[SeatRecord, str],
        display_name: Optional[str] = None,
        provider: Optional[str] = None,
        model_id: Optional[str] = None,
        role_brief: Optional[str] = None,
        session_id: Optional[str] = None,
        joined_at_seq_id: Optional[int] = None,
        config: Optional[Dict[str, Any]] = None,
        state: str = "PARKED",
        status: str = "ACTIVE",
        onboarding_mode: Optional[str] = None,
        **kwargs: Any,
    ) -> SeatRecord:
        """Hot-add an active seat to a council session."""
        sid = (seat.session_id if isinstance(seat, SeatRecord) else None) or session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        if joined_at_seq_id is None:
            joined_at_seq_id = self.get_latest_seq_id(sid)

        if isinstance(seat, str):
            return self.upsert_seat(
                seat=seat,
                display_name=display_name,
                provider=provider,
                model_id=model_id,
                role_brief=role_brief,
                session_id=sid,
                state=state,
                config=config,
                status=status,
                joined_at_seq_id=joined_at_seq_id,
                removed_at_seq_id=None,
                onboarding_mode=onboarding_mode,
                **kwargs,
            )
        else:
            seat.session_id = sid
            seat.status = status
            seat.joined_at_seq_id = joined_at_seq_id
            seat.removed_at_seq_id = None
            if onboarding_mode is not None:
                seat.onboarding_mode = str(onboarding_mode).lower()
            return self.upsert_seat(
                seat,
                joined_at_seq_id=joined_at_seq_id,
                onboarding_mode=seat.onboarding_mode,
            )

    def soft_remove_seat(
        self,
        seat_id: str,
        session_id: Optional[str] = None,
        removed_at_seq_id: Optional[int] = None,
    ) -> Optional[SeatRecord]:
        """Hot-remove (soft delete) a seat by setting status='REMOVED' and removed_at_seq_id."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        if removed_at_seq_id is None:
            removed_at_seq_id = self.get_latest_seq_id(sid)

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE seats
                SET status = 'REMOVED', removed_at_seq_id = ?, state = 'PARKED'
                WHERE session_id = ? AND id = ?
                """,
                (removed_at_seq_id, sid, seat_id)
            )
            conn.execute("COMMIT;")

        return self.get_seat(seat_id, sid)

    def get_seat(
        self,
        seat_id: str,
        session_id: Optional[str] = None,
        active_only: bool = False,
    ) -> Optional[SeatRecord]:
        """Retrieve a specific seat by ID."""
        sid = session_id or self.session_id
        if not sid:
            return None
        with self._lock, self.get_connection() as conn:
            if active_only:
                cursor = conn.execute(
                    "SELECT * FROM seats WHERE session_id = ? AND id = ? AND status = 'ACTIVE'",
                    (sid, seat_id)
                )
            else:
                cursor = conn.execute(
                    "SELECT * FROM seats WHERE session_id = ? AND id = ?",
                    (sid, seat_id)
                )
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_seat(row)

    def list_seats(
        self,
        session_id: Optional[str] = None,
        active_only: bool = False,
        status: Optional[str] = None,
    ) -> List[SeatRecord]:
        """List seats in a session, with optional filtering for active seats."""
        sid = session_id or self.session_id
        if not sid:
            return []
        conditions = ["session_id = ?"]
        params: List[Any] = [sid]

        if status is not None:
            conditions.append("status = ?")
            params.append(status)
        elif active_only:
            conditions.append("status = 'ACTIVE'")

        sql = f"SELECT * FROM seats WHERE {' AND '.join(conditions)} ORDER BY id ASC"
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(sql, tuple(params))
            return [self._row_to_seat(row) for row in cursor.fetchall()]

    def get_seats(
        self,
        session_id: Optional[str] = None,
        active_only: bool = False,
        status: Optional[str] = None,
    ) -> List[SeatRecord]:
        """Alias for list_seats."""
        return self.list_seats(session_id=session_id, active_only=active_only, status=status)

    def get_active_seats(self, session_id: Optional[str] = None) -> List[SeatRecord]:
        """Retrieve only ACTIVE seats for a session."""
        return self.list_seats(session_id=session_id, active_only=True)

    def update_seat_state(self, seat_id: str, state: str, session_id: Optional[str] = None) -> None:
        """Update a seat's operational state (PARKED, QUEUED, THINKING, EXECUTING, ERROR)."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")
        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE seats SET state = ? WHERE session_id = ? AND id = ?",
                (state, sid, seat_id)
            )
            conn.execute("COMMIT;")

    def update_seat_checkpoint(
        self,
        seat_id: str,
        checkpoint_seq_id: int,
        memory_checkpoint_text: str,
        session_id: Optional[str] = None
    ) -> None:
        """Update seat rolling memory distillation checkpoint."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")
        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE seats SET
                    context_checkpoint_seq_id = ?,
                    memory_checkpoint_text = ?
                WHERE session_id = ? AND id = ?
                """,
                (checkpoint_seq_id, memory_checkpoint_text, sid, seat_id)
            )
            conn.execute("COMMIT;")

    # -----------------------------------------------------------------
    # Event Store & Visibility Projection
    # -----------------------------------------------------------------

    def log_event(
        self,
        session_id: Optional[str] = None,
        wave_id: int = 0,
        seat_id: Optional[str] = None,
        event_type: str = "SYSTEM_NOTE",
        visibility: str = "PUBLIC",
        target_seats: Optional[List[str]] = None,
        payload: Any = None,
        git_commit_sha: Optional[str] = None,
        input_tokens: int = 0,
        cached_tokens: int = 0,
        output_tokens: int = 0,
        cost_usd: float = 0.0,
        charge_cost: bool = True,
    ) -> EventRecord:
        """Log an event atomically, update costs (when charge_cost=True), and enforce budget thresholds.
        
        Returns:
            The committed EventRecord with its generated seq_id.
        """
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        target_seats = target_seats or []
        target_seats_json = json.dumps(target_seats)
        if isinstance(payload, str):
            payload_json = payload
        else:
            try:
                payload_json = json.dumps(payload if payload is not None else {})
            except Exception:
                payload_json = json.dumps(str(payload))

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")

            # 1. Insert Event
            cursor = conn.execute(
                """
                INSERT INTO events (
                    session_id, wave_id, seat_id, event_type, visibility,
                    target_seats_json, payload_json, git_commit_sha,
                    input_tokens, cached_tokens, output_tokens, cost_usd, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
                """,
                (
                    sid,
                    wave_id,
                    seat_id,
                    event_type,
                    visibility,
                    target_seats_json,
                    payload_json,
                    git_commit_sha,
                    input_tokens,
                    cached_tokens,
                    output_tokens,
                    cost_usd,
                )
            )
            seq_id = cursor.lastrowid

            # 2. Update costs if cost_usd > 0 and charge_cost is True
            if cost_usd > 0 and charge_cost:
                if seat_id:
                    conn.execute(
                        """
                        UPDATE seats
                        SET total_cost_usd = total_cost_usd + ?
                        WHERE session_id = ? AND id = ?
                        """,
                        (cost_usd, sid, seat_id)
                    )
                
                conn.execute(
                    """
                    UPDATE sessions
                    SET total_cost_usd = total_cost_usd + ?
                    WHERE id = ?
                    """,
                    (cost_usd, sid)
                )

                # Check budget threshold (budget_limit_usd <= 0.0 is unlimited)
                sess_cur = conn.execute(
                    "SELECT budget_limit_usd, total_cost_usd, status FROM sessions WHERE id = ?",
                    (sid,)
                )
                sess_row = sess_cur.fetchone()
                if sess_row and sess_row["status"] not in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW", "BUDGET_PAUSED"):
                    lim = float(sess_row["budget_limit_usd"])
                    tot = float(sess_row["total_cost_usd"])
                    if lim > 0.0 and tot >= lim:
                        logger.warning(
                            "Session %s reached budget cap ($%.2f >= $%.2f). Transitioning to BUDGET_PAUSED.",
                            sid, tot, lim
                        )
                        conn.execute(
                            "UPDATE sessions SET status = 'BUDGET_PAUSED' WHERE id = ?",
                            (sid,)
                        )

            # 3. Update last_seen_seq_id for active seat
            if seat_id:
                conn.execute(
                    """
                    UPDATE seats
                    SET last_seen_seq_id = MAX(last_seen_seq_id, ?)
                    WHERE session_id = ? AND id = ?
                    """,
                    (seq_id, sid, seat_id)
                )

            # Commit transaction
            conn.execute("COMMIT;")

        # Fetch created event record
        event = self.get_event(seq_id, sid)
        if not event:
            raise RuntimeError(f"Failed to retrieve logged event seq_id={seq_id}")
        return event

    def get_event(self, seq_id: int, session_id: Optional[str] = None) -> Optional[EventRecord]:
        """Retrieve a specific event by sequence ID."""
        sid = session_id or self.session_id
        if not sid:
            return None
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(
                "SELECT * FROM events WHERE session_id = ? AND seq_id = ?",
                (sid, seq_id)
            )
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_event(row)

    def get_events(
        self,
        session_id: Optional[str] = None,
        since_seq_id: int = 0,
        until_seq_id: Optional[int] = None,
        wave_id: Optional[int] = None,
        event_types: Optional[List[str]] = None,
        limit: Optional[int] = None,
    ) -> List[EventRecord]:
        """Fetch raw event stream without visibility filtering."""
        sid = session_id or self.session_id
        if not sid:
            return []

        conditions = ["session_id = ?", "seq_id > ?"]
        params: List[Any] = [sid, since_seq_id]

        if until_seq_id is not None:
            conditions.append("seq_id <= ?")
            params.append(until_seq_id)
        if wave_id is not None:
            conditions.append("wave_id = ?")
            params.append(wave_id)
        if event_types:
            placeholders = ",".join(["?"] * len(event_types))
            conditions.append(f"event_type IN ({placeholders})")
            params.extend(event_types)

        sql = f"SELECT * FROM events WHERE {' AND '.join(conditions)} ORDER BY seq_id ASC"
        if limit is not None:
            sql += f" LIMIT {int(limit)}"

        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(sql, tuple(params))
            return [self._row_to_event(row) for row in cursor.fetchall()]

    def get_visible_events(
        self,
        session_id: Optional[str] = None,
        seat_id: Optional[str] = None,
        since_seq_id: int = 0,
        until_seq_id: Optional[int] = None,
        limit: Optional[int] = None,
    ) -> List[EventRecord]:
        """Strict Visibility Projection for a specific seat or Observer.
        
        Section 5 & 7 Axioms:
        Visible(seat_id) = { e in Events | e.visibility == 'PUBLIC' 
                                         or e.seat_id == seat_id 
                                         or seat_id in e.target_seats }
        When seat onboarding_mode == 'minimal' and joined_at_seq_id > 0, also
        restricts events to seq_id >= joined_at_seq_id.
        Observer view (seat_id=None): Sees all events.
        """
        sid = session_id or self.session_id
        if not sid:
            return []

        conditions = ["session_id = ?", "seq_id > ?"]
        params: List[Any] = [sid, since_seq_id]

        if until_seq_id is not None:
            conditions.append("seq_id <= ?")
            params.append(until_seq_id)

        min_seq_id: Optional[int] = None

        with self._lock, self.get_connection() as conn:
            if seat_id is not None:
                seat_cur = conn.execute(
                    "SELECT joined_at_seq_id, onboarding_mode, config_json FROM seats WHERE session_id = ? AND id = ?",
                    (sid, seat_id),
                )
                seat_row = seat_cur.fetchone()
                if seat_row is not None:
                    joined_seq = int(seat_row["joined_at_seq_id"] or 0)
                    keys = seat_row.keys()
                    ob_mode = (seat_row["onboarding_mode"] if "onboarding_mode" in keys and seat_row["onboarding_mode"] else "full_public").lower()
                    if ob_mode == "full_public":
                        try:
                            cfg = json.loads(seat_row["config_json"] or "{}")
                            if isinstance(cfg, dict) and cfg.get("onboarding_mode"):
                                ob_mode = str(cfg["onboarding_mode"]).lower()
                        except Exception:
                            pass
                    if ob_mode == "minimal" and joined_seq > 0:
                        min_seq_id = joined_seq
                        conditions.append("seq_id >= ?")
                        params.append(joined_seq)

                # Check visibility using SQLite json_each or fallback
                vis_clause = """
                    (
                        visibility = 'PUBLIC'
                        OR seat_id = ?
                        OR EXISTS (
                            SELECT 1 FROM json_each(CASE WHEN json_valid(target_seats_json) THEN target_seats_json ELSE '[]' END)
                            WHERE value = ?
                        )
                    )
                """
                conditions.append(vis_clause)
                params.extend([seat_id, seat_id])

            sql = f"SELECT * FROM events WHERE {' AND '.join(conditions)} ORDER BY seq_id ASC"
            if limit is not None:
                sql += f" LIMIT {int(limit)}"

            try:
                cursor = conn.execute(sql, tuple(params))
                return [self._row_to_event(row) for row in cursor.fetchall()]
            except sqlite3.OperationalError:
                # Fallback if json_each is not supported
                return self._fallback_filter_visible_events(
                    sid, seat_id, since_seq_id, until_seq_id, limit, min_seq_id=min_seq_id
                )

    def _fallback_filter_visible_events(
        self,
        sid: str,
        seat_id: Optional[str],
        since_seq_id: int,
        until_seq_id: Optional[int],
        limit: Optional[int],
        min_seq_id: Optional[int] = None,
    ) -> List[EventRecord]:
        """Python-level fallback for visibility filtering."""
        all_events = self.get_events(sid, since_seq_id=since_seq_id, until_seq_id=until_seq_id)
        if seat_id is None:
            return all_events[:limit] if limit else all_events

        visible = []
        for e in all_events:
            if min_seq_id is not None and e.seq_id < min_seq_id:
                continue
            if e.visibility == "PUBLIC" or e.seat_id == seat_id or seat_id in e.target_seats:
                visible.append(e)
                if limit and len(visible) >= limit:
                    break
        return visible

    def get_latest_seq_id(self, session_id: Optional[str] = None) -> int:
        """Get the latest event sequence ID for a session."""
        sid = session_id or self.session_id
        if not sid:
            return 0
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(
                "SELECT COALESCE(MAX(seq_id), 0) AS max_seq FROM events WHERE session_id = ?",
                (sid,)
            )
            row = cursor.fetchone()
            return int(row["max_seq"]) if row else 0

    def get_latest_git_commit(self, session_id: Optional[str] = None, up_to_seq_id: Optional[int] = None) -> Optional[str]:
        """Get the latest recorded Git commit SHA up to a given sequence ID."""
        sid = session_id or self.session_id
        if not sid:
            return None

        sql = "SELECT git_commit_sha FROM events WHERE session_id = ? AND git_commit_sha IS NOT NULL AND git_commit_sha != ''"
        params: List[Any] = [sid]
        if up_to_seq_id is not None:
            sql += " AND seq_id <= ?"
            params.append(up_to_seq_id)
        sql += " ORDER BY seq_id DESC LIMIT 1"

        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(sql, tuple(params))
            row = cursor.fetchone()
            return row["git_commit_sha"] if row else None

    # -----------------------------------------------------------------
    # IPC Audit Log
    # -----------------------------------------------------------------

    def log_ipc_audit(
        self,
        session_id: Optional[str] = None,
        seat_id: str = "",
        bridge_module: str = "",
        action: str = "",
        request_summary: Any = None,
        firewall_decision: str = "ALLOWED",
        seq_id: Optional[int] = None,
        latency_ms: int = 0,
    ) -> int:
        """Log an external IPC / Host Broker call to the audit trail."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        if isinstance(request_summary, str):
            summary_json = request_summary
        else:
            try:
                summary_json = json.dumps(request_summary if request_summary is not None else {})
            except Exception:
                summary_json = json.dumps(str(request_summary))

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            cursor = conn.execute(
                """
                INSERT INTO ipc_audit_log (
                    session_id, seq_id, seat_id, bridge_module, action,
                    request_summary_json, firewall_decision, latency_ms, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
                """,
                (sid, seq_id, seat_id, bridge_module, action, summary_json, firewall_decision, latency_ms)
            )
            audit_id = cursor.lastrowid
            conn.execute("COMMIT;")
            return audit_id

    def update_ipc_audit(
        self,
        audit_id: int,
        firewall_decision: str,
        latency_ms: Optional[int] = None
    ) -> None:
        """Update firewall decision (e.g. from PENDING_OBSERVER to APPROVED/REJECTED)."""
        updates = ["firewall_decision = ?"]
        params: List[Any] = [firewall_decision]
        if latency_ms is not None:
            updates.append("latency_ms = ?")
            params.append(latency_ms)
        params.append(audit_id)

        sql = f"UPDATE ipc_audit_log SET {', '.join(updates)} WHERE id = ?"
        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(sql, tuple(params))
            conn.execute("COMMIT;")

    def get_ipc_audit_logs(
        self,
        session_id: Optional[str] = None,
        seat_id: Optional[str] = None,
        firewall_decision: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[IPCAuditRecord]:
        """Fetch IPC audit logs with optional filters."""
        sid = session_id or self.session_id
        if not sid:
            return []

        conditions = ["session_id = ?"]
        params: List[Any] = [sid]
        if seat_id is not None:
            conditions.append("seat_id = ?")
            params.append(seat_id)
        if firewall_decision is not None:
            conditions.append("firewall_decision = ?")
            params.append(firewall_decision)

        sql = f"SELECT * FROM ipc_audit_log WHERE {' AND '.join(conditions)} ORDER BY id DESC"
        if limit is not None:
            sql += f" LIMIT {int(limit)}"

        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(sql, tuple(params))
            records = []
            for row in cursor.fetchall():
                try:
                    summary = json.loads(row["request_summary_json"])
                except Exception:
                    summary = row["request_summary_json"]
                records.append(
                    IPCAuditRecord(
                        id=row["id"],
                        session_id=row["session_id"],
                        seq_id=row["seq_id"],
                        seat_id=row["seat_id"],
                        bridge_module=row["bridge_module"],
                        action=row["action"],
                        request_summary=summary,
                        firewall_decision=row["firewall_decision"],
                        latency_ms=int(row["latency_ms"] or 0),
                        created_at=row["created_at"],
                    )
                )
            return records

    # -----------------------------------------------------------------
    # Coordinator Messages Operations
    # -----------------------------------------------------------------

    def record_coordinator_message(
        self,
        role: str,
        content: str,
        active_session_id: Optional[str] = None,
        tool_calls: Optional[Union[List[Any], str]] = None,
        cost_usd: float = 0.0,
        session_id: Optional[str] = None,
    ) -> CoordinatorMessageRecord:
        """Record a coordinator message into the coordinator_messages table."""
        sess_id = active_session_id or session_id or self.session_id

        if isinstance(tool_calls, str):
            tool_calls_json = tool_calls
        elif tool_calls is not None:
            try:
                tool_calls_json = json.dumps(tool_calls)
            except Exception:
                tool_calls_json = json.dumps(str(tool_calls))
        else:
            tool_calls_json = "[]"

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            cursor = conn.execute(
                """
                INSERT INTO coordinator_messages (
                    role, active_session_id, content, tool_calls_json, cost_usd, created_at
                ) VALUES (?, ?, ?, ?, ?, datetime('now'))
                """,
                (role, sess_id, content, tool_calls_json, cost_usd)
            )
            msg_id = cursor.lastrowid
            if cost_usd > 0 and sess_id:
                conn.execute(
                    "UPDATE sessions SET total_cost_usd = total_cost_usd + ? WHERE id = ?",
                    (cost_usd, sess_id)
                )
                sess_cur = conn.execute(
                    "SELECT budget_limit_usd, total_cost_usd, status FROM sessions WHERE id = ?",
                    (sess_id,)
                )
                sess_row = sess_cur.fetchone()
                if sess_row and sess_row["status"] not in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW", "BUDGET_PAUSED"):
                    lim = float(sess_row["budget_limit_usd"])
                    tot = float(sess_row["total_cost_usd"])
                    if lim > 0.0 and tot >= lim:
                        logger.warning(
                            "Session %s reached budget cap ($%.2f >= $%.2f) during coordinator message. Transitioning to BUDGET_PAUSED.",
                            sess_id, tot, lim
                        )
                        conn.execute(
                            "UPDATE sessions SET status = 'BUDGET_PAUSED' WHERE id = ?",
                            (sess_id,)
                        )
            conn.execute("COMMIT;")

        msg = self.get_coordinator_message(msg_id)
        if not msg:
            raise RuntimeError(f"Failed to retrieve coordinator message id={msg_id}")
        return msg

    def get_coordinator_message(self, message_id: int) -> Optional[CoordinatorMessageRecord]:
        """Retrieve a specific coordinator message by its primary key ID."""
        with self._lock, self.get_connection() as conn:
            cursor = conn.execute("SELECT * FROM coordinator_messages WHERE id = ?", (message_id,))
            row = cursor.fetchone()
            if not row:
                return None
            return self._row_to_coordinator_message(row)

    def get_coordinator_messages(
        self,
        active_session_id: Optional[str] = None,
        session_id: Optional[str] = None,
        limit: Optional[int] = None,
        since_id: Optional[int] = None,
        all_sessions: bool = False,
    ) -> List[CoordinatorMessageRecord]:
        """Retrieve coordinator messages in chronological order (newest N when limit is set)."""
        conditions = []
        params: List[Any] = []

        if not all_sessions:
            sid = active_session_id or session_id or self.session_id
            if sid is not None:
                conditions.append("(active_session_id = ? OR active_session_id IS NULL)")
                params.append(sid)

        if since_id is not None:
            conditions.append("id > ?")
            params.append(since_id)

        sql = "SELECT * FROM coordinator_messages"
        if conditions:
            sql += f" WHERE {' AND '.join(conditions)}"
        sql += " ORDER BY id DESC"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(max(0, int(limit)))

        with self._lock, self.get_connection() as conn:
            cursor = conn.execute(sql, tuple(params))
            rows = cursor.fetchall()
            rows.reverse()
            return [self._row_to_coordinator_message(row) for row in rows]

    @staticmethod
    def _row_to_coordinator_message(row: sqlite3.Row) -> CoordinatorMessageRecord:
        """Convert a sqlite3.Row to CoordinatorMessageRecord."""
        return CoordinatorMessageRecord(
            id=int(row["id"]),
            role=row["role"],
            active_session_id=row["active_session_id"],
            content=row["content"],
            tool_calls_json=row["tool_calls_json"] or "[]",
            cost_usd=float(row["cost_usd"] or 0.0),
            created_at=row["created_at"],
        )

    # -----------------------------------------------------------------
    # Cost Accounting & Budget Metrics
    # -----------------------------------------------------------------

    def record_cost(
        self,
        session_id: Optional[str] = None,
        seat_id: Optional[str] = None,
        cost_usd: float = 0.0,
        input_tokens: int = 0,
        cached_tokens: int = 0,
        output_tokens: int = 0,
    ) -> Dict[str, Any]:
        """Record explicit token usage and USD cost for a seat/session."""
        sid = session_id or self.session_id
        if not sid:
            raise ValueError("session_id must be provided")

        with self._lock, self.get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            if seat_id:
                conn.execute(
                    "UPDATE seats SET total_cost_usd = total_cost_usd + ? WHERE session_id = ? AND id = ?",
                    (cost_usd, sid, seat_id)
                )
            conn.execute(
                "UPDATE sessions SET total_cost_usd = total_cost_usd + ? WHERE id = ?",
                (cost_usd, sid)
            )

            sess_cur = conn.execute(
                "SELECT budget_limit_usd, total_cost_usd, status FROM sessions WHERE id = ?",
                (sid,)
            )
            sess_row = sess_cur.fetchone()
            is_budget_exceeded = False
            if sess_row:
                tot = float(sess_row["total_cost_usd"])
                lim = float(sess_row["budget_limit_usd"])
                if lim > 0.0 and tot >= lim:
                    is_budget_exceeded = True
                    if sess_row["status"] not in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW", "BUDGET_PAUSED"):
                        conn.execute("UPDATE sessions SET status = 'BUDGET_PAUSED' WHERE id = ?", (sid,))

            conn.execute("COMMIT;")

        return {
            "total_cost_usd": tot if sess_row else 0.0,
            "budget_limit_usd": lim if sess_row else 10.0,
            "is_budget_exceeded": is_budget_exceeded,
        }

    def get_cost_summary(self, session_id: Optional[str] = None) -> Dict[str, Any]:
        """Get aggregate session spend and per-seat cost breakdown."""
        sid = session_id or self.session_id
        if not sid:
            return {"total_cost_usd": 0.0, "budget_limit_usd": 10.0, "is_budget_exceeded": False, "seats": {}}

        session = self.get_session(sid)
        seats = self.list_seats(sid)
        seat_costs = {s.id: s.total_cost_usd for s in seats}

        return {
            "total_cost_usd": session.total_cost_usd if session else 0.0,
            "budget_limit_usd": session.budget_limit_usd if session else 10.0,
            "is_budget_exceeded": session.is_budget_exceeded if session else False,
            "seats": seat_costs,
        }

    # -----------------------------------------------------------------
    # Exact Time-Travel Forking (Section 7)
    # -----------------------------------------------------------------

    @staticmethod
    def _clean_git_env() -> Dict[str, str]:
        env = os.environ.copy()
        env["GIT_CONFIG_NOSYSTEM"] = "1"
        env["LC_ALL"] = "C"
        env["GIT_TERMINAL_PROMPT"] = "0"
        env.pop("GIT_DIR", None)
        env.pop("GIT_WORK_TREE", None)
        env.pop("GIT_INDEX_FILE", None)
        return env

    def fork_session(
        self,
        session_id: str,
        target_seq_id: int,
        new_session_id: Optional[str] = None,
        new_title: Optional[str] = None,
        base_workspace_dir: Optional[Union[str, Path]] = None,
        target_db_path: Optional[Union[str, Path]] = None,
    ) -> str:
        """Fork a session timeline at target_seq_id cleanly without touching parent.
        
        Preserves exact history <= target_seq_id, checks out Git commit at that point,
        snapshots unversioned current private folders (excluding seats joined after target_seq_id),
        and initializes new council.db with status PAUSED.
        
        Returns:
            The newly created session_id.
        """
        source_session = self.get_session(session_id)
        if not source_session:
            raise ValueError(f"Source session {session_id} not found.")

        # Determine workspace directories
        if base_workspace_dir:
            base_dir = Path(base_workspace_dir)
        elif self.db_path.parent.name == session_id:
            base_dir = self.db_path.parent.parent
        else:
            base_dir = Path("workspaces")

        if new_session_id is not None:
            clean_new_sid = str(new_session_id).strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", clean_new_sid):
                raise ValueError(
                    f"Invalid new_session_id '{new_session_id}': must match ^[A-Za-z0-9_-]{{1,64}}$ with no path traversal."
                )
            new_sid = clean_new_sid
        else:
            new_sid = f"{session_id}_fork_{target_seq_id}_{uuid.uuid4().hex[:6]}"

        if new_sid == session_id:
            raise ValueError(f"Target fork session_id '{new_sid}' cannot overwrite source session.")

        base_resolved = base_dir.resolve()
        src_ws = (base_resolved / session_id).resolve()
        new_ws = (base_resolved / new_sid).resolve()
        try:
            new_ws.relative_to(base_resolved)
        except ValueError as exc:
            raise ValueError(f"Invalid new_session_id '{new_sid}': escapes base workspace directory.") from exc

        new_db_file = Path(target_db_path) if target_db_path else (new_ws / "council.db")
        if new_db_file.exists():
            raise ValueError(f"Target fork database already exists for session '{new_sid}'.")

        # 1. Create workspace structure
        new_ws.mkdir(parents=True, exist_ok=True)
        (new_ws / "shared").mkdir(parents=True, exist_ok=True)
        (new_ws / "shared" / "web").mkdir(parents=True, exist_ok=True)
        (new_ws / "shared" / "papers").mkdir(parents=True, exist_ok=True)
        (new_ws / "shared" / "tools").mkdir(parents=True, exist_ok=True)
        (new_ws / "private").mkdir(parents=True, exist_ok=True)
        (new_ws / "run").mkdir(parents=True, exist_ok=True)
        (new_ws / "bridge_stubs").mkdir(parents=True, exist_ok=True)

        # 2. Database preparation (Storage.__init__ already runs init_db())
        new_storage = Storage(new_db_file, session_id=new_sid)

        # 3. Read parent session slice up to target_seq_id
        with self._lock, self.get_connection() as conn:
            # Events
            ev_cursor = conn.execute(
                "SELECT * FROM events WHERE session_id = ? AND seq_id <= ? ORDER BY seq_id ASC",
                (session_id, target_seq_id)
            )
            copied_events = [self._row_to_event(r) for r in ev_cursor.fetchall()]

            # Check whether parent session has ANY event-level git_commit_sha tracking
            git_tracked_row = conn.execute(
                "SELECT COUNT(*) AS cnt FROM events WHERE session_id = ? AND git_commit_sha IS NOT NULL AND git_commit_sha != ''",
                (session_id,)
            ).fetchone()
            parent_has_git_event_shas = bool(git_tracked_row and int(git_tracked_row["cnt"]) > 0)

            # Seats
            st_cursor = conn.execute("SELECT * FROM seats WHERE session_id = ?", (session_id,))
            copied_seats = st_cursor.fetchall()

            # IPC logs
            ipc_cursor = conn.execute(
                "SELECT * FROM ipc_audit_log WHERE session_id = ? AND (seq_id <= ? OR seq_id IS NULL)",
                (session_id, target_seq_id)
            )
            copied_ipc = ipc_cursor.fetchall()

            # Coordinator messages (filtered by fork timestamp for time-travel isolation)
            if copied_events and copied_events[-1].created_at:
                cutoff_ts = copied_events[-1].created_at
                coord_cursor = conn.execute(
                    "SELECT * FROM coordinator_messages WHERE active_session_id = ? AND created_at <= ? ORDER BY id ASC",
                    (session_id, cutoff_ts)
                )
                copied_cmsgs = coord_cursor.fetchall()
            else:
                copied_cmsgs = []

        # Calculate exact cumulative costs & max wave up to target_seq_id
        total_fork_cost = sum(e.cost_usd for e in copied_events)
        max_fork_wave = max((int(e.wave_id or 0) for e in copied_events), default=0)
        fork_cycle_start_wave = min(int(getattr(source_session, "cycle_start_wave", 0) or 0), max_fork_wave)
        fork_cycle_start_cost = min(float(getattr(source_session, "cycle_start_cost_usd", 0.0) or 0.0), float(total_fork_cost))
        seat_fork_costs: Dict[str, float] = {}
        for e in copied_events:
            if e.seat_id:
                seat_fork_costs[e.seat_id] = seat_fork_costs.get(e.seat_id, 0.0) + e.cost_usd

        excluded_seat_ids: set[str] = set()

        # Write to new council database
        with new_storage._lock, new_storage.get_connection() as new_conn:
            new_conn.execute("BEGIN IMMEDIATE;")

            # Insert forked session
            fork_title = new_title or f"Fork of {source_session.title} @ seq {target_seq_id}"
            new_conn.execute(
                """
                INSERT INTO sessions (
                    id, parent_session_id, forked_from_seq_id, title, objective,
                    status, config_json, budget_limit_usd, total_cost_usd, created_at,
                    auto_close_on_handoff, closing_initiator_seat_id,
                    lifecycle_mode, max_waves_per_cycle, cycle_budget_usd, max_waves,
                    cycle_start_wave, cycle_start_cost_usd
                ) VALUES (?, ?, ?, ?, ?, 'PAUSED', ?, ?, ?, datetime('now'), ?, NULL, ?, ?, ?, ?, ?, ?)
                """,
                (
                    new_sid,
                    session_id,
                    target_seq_id,
                    fork_title,
                    source_session.objective,
                    source_session.config_json,
                    source_session.budget_limit_usd,
                    total_fork_cost,
                    source_session.auto_close_on_handoff,
                    source_session.lifecycle_mode,
                    source_session.max_waves_per_cycle,
                    source_session.cycle_budget_usd,
                    source_session.max_waves,
                    fork_cycle_start_wave,
                    fork_cycle_start_cost,
                )
            )

            # Insert seats with PARKED state and adjusted costs
            for st in copied_seats:
                seat_id = st["id"]
                st_keys = st.keys()
                st_joined = int(st["joined_at_seq_id"]) if "joined_at_seq_id" in st_keys and st["joined_at_seq_id"] is not None else 0
                st_removed = int(st["removed_at_seq_id"]) if "removed_at_seq_id" in st_keys and st["removed_at_seq_id"] is not None else None
                st_status = st["status"] if "status" in st_keys and st["status"] is not None else "ACTIVE"
                st_onboarding = st["onboarding_mode"] if "onboarding_mode" in st_keys and st["onboarding_mode"] is not None else "full_public"

                # If seat joined after target_seq_id, it did not exist yet at fork point
                if st_joined > target_seq_id:
                    excluded_seat_ids.add(seat_id)
                    continue

                # If seat was removed after target_seq_id, at fork point it was still ACTIVE
                if st_removed is not None and st_removed > target_seq_id:
                    seat_fork_status = "ACTIVE"
                    seat_fork_removed = None
                else:
                    seat_fork_status = st_status
                    seat_fork_removed = st_removed

                st_cost = seat_fork_costs.get(seat_id, 0.0)
                last_seen = min(int(st["last_seen_seq_id"]), target_seq_id)
                raw_ckpt_seq = int(st["context_checkpoint_seq_id"] or 0)
                if raw_ckpt_seq > target_seq_id:
                    fork_ckpt_seq = 0
                    fork_ckpt_text = None
                else:
                    fork_ckpt_seq = raw_ckpt_seq
                    fork_ckpt_text = st["memory_checkpoint_text"]
                new_conn.execute(
                    """
                    INSERT INTO seats (
                        id, session_id, display_name, provider, model_id, role_brief,
                        state, last_seen_seq_id, context_checkpoint_seq_id, memory_checkpoint_text,
                        total_cost_usd, config_json, status, joined_at_seq_id, removed_at_seq_id,
                        onboarding_mode
                    ) VALUES (?, ?, ?, ?, ?, ?, 'PARKED', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        seat_id,
                        new_sid,
                        st["display_name"],
                        st["provider"],
                        st["model_id"],
                        st["role_brief"],
                        last_seen,
                        fork_ckpt_seq,
                        fork_ckpt_text,
                        st_cost,
                        st["config_json"],
                        seat_fork_status,
                        st_joined,
                        seat_fork_removed,
                        st_onboarding,
                    )
                )

            # Insert cloned events
            for e in copied_events:
                new_conn.execute(
                    """
                    INSERT INTO events (
                        seq_id, session_id, wave_id, seat_id, event_type, visibility,
                        target_seats_json, payload_json, git_commit_sha,
                        input_tokens, cached_tokens, output_tokens, cost_usd, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        e.seq_id,
                        new_sid,
                        e.wave_id,
                        e.seat_id,
                        e.event_type,
                        e.visibility,
                        e.target_seats_json,
                        e.payload_json,
                        e.git_commit_sha,
                        e.input_tokens,
                        e.cached_tokens,
                        e.output_tokens,
                        e.cost_usd,
                        e.created_at,
                    )
                )

            # Insert cloned IPC logs
            for r in copied_ipc:
                new_conn.execute(
                    """
                    INSERT INTO ipc_audit_log (
                        session_id, seq_id, seat_id, bridge_module, action,
                        request_summary_json, firewall_decision, latency_ms, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_sid,
                        r["seq_id"],
                        r["seat_id"],
                        r["bridge_module"],
                        r["action"],
                        r["request_summary_json"],
                        r["firewall_decision"],
                        r["latency_ms"],
                        r["created_at"],
                    )
                )

            # Insert cloned coordinator messages for this session
            for cmsg in copied_cmsgs:
                new_conn.execute(
                    """
                    INSERT INTO coordinator_messages (
                        role, active_session_id, content, tool_calls_json, cost_usd, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        cmsg["role"],
                        new_sid,
                        cmsg["content"],
                        cmsg["tool_calls_json"],
                        cmsg["cost_usd"],
                        cmsg["created_at"],
                    )
                )

            new_conn.execute("COMMIT;")

        # 4. Clone Git repository in /shared/ and checkout target commit on master
        latest_git_sha: Optional[str] = None
        for e in reversed(copied_events):
            sha_cand = e.git_commit_sha
            if not sha_cand and isinstance(e.payload, dict):
                sha_cand = e.payload.get("git_commit_sha")
            if sha_cand:
                latest_git_sha = str(sha_cand)
                break

        src_shared = src_ws / "shared"
        new_shared = new_ws / "shared"
        if (src_shared / ".git").is_dir():
            if new_shared.exists():
                shutil.rmtree(new_shared, ignore_errors=True)
            git_env = self._clean_git_env()
            try:
                # Clone local repo cleanly with full object copy independence
                subprocess.run(
                    ["git", "clone", "--no-hardlinks", str(src_shared), str(new_shared)],
                    check=True,
                    capture_output=True,
                    text=True,
                    env=git_env,
                )
                # Disconnect remote origin to guarantee timeline divergence and zero upstream contamination
                subprocess.run(
                    ["git", "remote", "remove", "origin"],
                    cwd=str(new_shared),
                    capture_output=True,
                    text=True,
                    env=git_env,
                )

                target_checkout_sha: Optional[str] = latest_git_sha
                if target_seq_id <= 0:
                    # Reset master to the initial root commit (or clean empty orphan tree)
                    root_res = subprocess.run(
                        ["git", "rev-list", "--max-parents=0", "HEAD"],
                        cwd=str(new_shared),
                        capture_output=True,
                        text=True,
                        env=git_env,
                    )
                    root_lines = [ln.strip() for ln in root_res.stdout.splitlines() if ln.strip()]
                    if root_res.returncode == 0 and root_lines:
                        target_checkout_sha = root_lines[0]
                    else:
                        subprocess.run(
                            ["git", "checkout", "--orphan", "master"],
                            cwd=str(new_shared),
                            check=True,
                            capture_output=True,
                            text=True,
                            env=git_env,
                        )
                        subprocess.run(
                            ["git", "rm", "-rf", "--ignore-unmatch", "."],
                            cwd=str(new_shared),
                            capture_output=True,
                            text=True,
                            env=git_env,
                        )
                        subprocess.run(
                            ["git", "commit", "--allow-empty", "-m", "chore: initial council workspace commit"],
                            cwd=str(new_shared),
                            check=True,
                            capture_output=True,
                            text=True,
                            env=git_env,
                        )
                        target_checkout_sha = None
                elif not target_checkout_sha:
                    # No commit SHA recorded in copied_events (<= target_seq_id).
                    # If later events recorded SHAs, rewind to root commit; else consult git log by target timestamp.
                    if not parent_has_git_event_shas and copied_events and copied_events[-1].created_at:
                        ts_raw = copied_events[-1].created_at.strip()
                        ts_iso = ts_raw.replace(" ", "T") + "Z" if ("T" not in ts_raw and "Z" not in ts_raw and "+" not in ts_raw) else ts_raw
                        log_res = subprocess.run(
                            ["git", "log", "-n", "1", "--format=%H", f"--before={ts_iso}"],
                            cwd=str(new_shared),
                            capture_output=True,
                            text=True,
                            env=git_env,
                        )
                        if log_res.returncode == 0 and log_res.stdout.strip():
                            target_checkout_sha = log_res.stdout.strip()
                    if not target_checkout_sha:
                        root_res = subprocess.run(
                            ["git", "rev-list", "--max-parents=0", "HEAD"],
                            cwd=str(new_shared),
                            capture_output=True,
                            text=True,
                            env=git_env,
                        )
                        root_lines = [ln.strip() for ln in root_res.stdout.splitlines() if ln.strip()]
                        if root_res.returncode == 0 and root_lines:
                            target_checkout_sha = root_lines[0]

                if target_checkout_sha:
                    subprocess.run(
                        ["git", "checkout", "-B", "master", target_checkout_sha],
                        cwd=str(new_shared),
                        check=True,
                        capture_output=True,
                        text=True,
                        env=git_env,
                    )
            except Exception as exc:
                logger.error("Git clone/checkout failed during fork of %s @ seq %d: %s", session_id, target_seq_id, exc)
                shutil.rmtree(new_ws, ignore_errors=True)
                raise RuntimeError(
                    f"Fork aborted to preserve time-travel isolation: git clone/checkout failed ({exc})"
                ) from exc
        elif src_shared.is_dir():
            shutil.copytree(src_shared, new_shared, dirs_exist_ok=True)

        # Ensure standard shared subdirectories exist
        (new_shared / "web").mkdir(parents=True, exist_ok=True)
        (new_shared / "papers").mkdir(parents=True, exist_ok=True)
        (new_shared / "tools").mkdir(parents=True, exist_ok=True)

        # 5. Restore private scratchpad snapshots (excluding seats joined after target_seq_id)
        src_private = src_ws / "private"
        new_private = new_ws / "private"
        if src_private.is_dir():
            for seat_dir in src_private.iterdir():
                if seat_dir.is_dir():
                    if seat_dir.name in excluded_seat_ids:
                        continue
                    dst_seat_dir = new_private / seat_dir.name
                    dst_seat_dir.mkdir(parents=True, exist_ok=True)
                    (dst_seat_dir / ".logs").mkdir(parents=True, exist_ok=True)
                    for item in seat_dir.iterdir():
                        if item.name == ".logs":
                            continue
                        # Skip socket files, FIFOs, and special devices that cannot be copied via copy2
                        try:
                            if item.is_socket() or item.is_fifo():
                                continue
                        except Exception:
                            pass
                        dst_item = dst_seat_dir / item.name
                        try:
                            if item.is_dir():
                                shutil.copytree(item, dst_item, dirs_exist_ok=True, symlinks=True)
                            else:
                                shutil.copy2(item, dst_item, follow_symlinks=False)
                        except Exception as e:
                            logger.warning("Failed to copy private scratchpad item %s: %s", item, e)

        logger.info(
            "Time-Travel Fork complete: parent=%s, target_seq=%d, new_session=%s",
            session_id, target_seq_id, new_sid
        )
        return new_sid

    # -----------------------------------------------------------------
    # Helper Serialization
    # -----------------------------------------------------------------

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> EventRecord:
        """Convert a sqlite3.Row to an EventRecord dataclass."""
        try:
            target_seats = json.loads(row["target_seats_json"])
        except Exception:
            target_seats = []

        try:
            payload = json.loads(row["payload_json"])
        except Exception:
            payload = row["payload_json"]

        return EventRecord(
            seq_id=int(row["seq_id"]),
            session_id=row["session_id"],
            wave_id=int(row["wave_id"]),
            seat_id=row["seat_id"],
            event_type=row["event_type"],
            visibility=row["visibility"],
            target_seats=target_seats,
            payload=payload,
            git_commit_sha=row["git_commit_sha"],
            input_tokens=int(row["input_tokens"]),
            cached_tokens=int(row["cached_tokens"]),
            output_tokens=int(row["output_tokens"]),
            cost_usd=float(row["cost_usd"]),
            created_at=row["created_at"],
        )

    # -----------------------------------------------------------------
    # Async Methods (Non-blocking wrappers using asyncio.to_thread)
    # -----------------------------------------------------------------

    async def async_init_db(self) -> None:
        """Asynchronously initialize the database."""
        await asyncio.to_thread(self.init_db)

    async def async_create_session(self, *args, **kwargs) -> SessionRecord:
        """Asynchronously create a session."""
        return await asyncio.to_thread(self.create_session, *args, **kwargs)

    async def async_get_session(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously get a session."""
        return await asyncio.to_thread(self.get_session, *args, **kwargs)

    async def async_update_session(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously update a session."""
        return await asyncio.to_thread(self.update_session, *args, **kwargs)

    async def async_list_sessions(self) -> List[SessionRecord]:
        """Asynchronously list all sessions."""
        return await asyncio.to_thread(self.list_sessions)

    async def async_upsert_seat(self, *args, **kwargs) -> SeatRecord:
        """Asynchronously upsert a seat."""
        return await asyncio.to_thread(self.upsert_seat, *args, **kwargs)

    async def async_get_seat(self, *args, **kwargs) -> Optional[SeatRecord]:
        """Asynchronously get a seat."""
        return await asyncio.to_thread(self.get_seat, *args, **kwargs)

    async def async_list_seats(self, *args, **kwargs) -> List[SeatRecord]:
        """Asynchronously list seats."""
        return await asyncio.to_thread(self.list_seats, *args, **kwargs)

    async def async_get_seats(self, *args, **kwargs) -> List[SeatRecord]:
        """Asynchronously list seats (alias for async_list_seats)."""
        return await asyncio.to_thread(self.get_seats, *args, **kwargs)

    async def async_update_seat_state(self, *args, **kwargs) -> None:
        """Asynchronously update seat state."""
        await asyncio.to_thread(self.update_seat_state, *args, **kwargs)

    async def async_update_seat_checkpoint(self, *args, **kwargs) -> None:
        """Asynchronously update seat checkpoint."""
        await asyncio.to_thread(self.update_seat_checkpoint, *args, **kwargs)

    async def async_log_event(self, *args, **kwargs) -> EventRecord:
        """Asynchronously log an event."""
        return await asyncio.to_thread(self.log_event, *args, **kwargs)

    async def async_get_event(self, *args, **kwargs) -> Optional[EventRecord]:
        """Asynchronously get an event."""
        return await asyncio.to_thread(self.get_event, *args, **kwargs)

    async def async_get_events(self, *args, **kwargs) -> List[EventRecord]:
        """Asynchronously get raw events."""
        return await asyncio.to_thread(self.get_events, *args, **kwargs)

    async def async_get_visible_events(self, *args, **kwargs) -> List[EventRecord]:
        """Asynchronously get visibility projected events."""
        return await asyncio.to_thread(self.get_visible_events, *args, **kwargs)

    async def async_get_latest_seq_id(self, *args, **kwargs) -> int:
        """Asynchronously get latest sequence ID."""
        return await asyncio.to_thread(self.get_latest_seq_id, *args, **kwargs)

    async def async_get_latest_git_commit(self, *args, **kwargs) -> Optional[str]:
        """Asynchronously get latest Git commit SHA."""
        return await asyncio.to_thread(self.get_latest_git_commit, *args, **kwargs)

    async def async_log_ipc_audit(self, *args, **kwargs) -> int:
        """Asynchronously log an IPC audit entry."""
        return await asyncio.to_thread(self.log_ipc_audit, *args, **kwargs)

    async def async_update_ipc_audit(self, *args, **kwargs) -> None:
        """Asynchronously update an IPC audit entry."""
        await asyncio.to_thread(self.update_ipc_audit, *args, **kwargs)

    async def async_get_ipc_audit_logs(self, *args, **kwargs) -> List[IPCAuditRecord]:
        """Asynchronously get IPC audit logs."""
        return await asyncio.to_thread(self.get_ipc_audit_logs, *args, **kwargs)

    async def async_record_cost(self, *args, **kwargs) -> Dict[str, Any]:
        """Asynchronously record costs."""
        return await asyncio.to_thread(self.record_cost, *args, **kwargs)

    async def async_get_cost_summary(self, *args, **kwargs) -> Dict[str, Any]:
        """Asynchronously get cost summary."""
        return await asyncio.to_thread(self.get_cost_summary, *args, **kwargs)

    async def async_fork_session(self, *args, **kwargs) -> str:
        """Asynchronously fork a session."""
        return await asyncio.to_thread(self.fork_session, *args, **kwargs)

    async def async_update_session_status(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously update session status."""
        return await asyncio.to_thread(self.update_session_status, *args, **kwargs)

    async def async_set_closing_window(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously set session closing window."""
        return await asyncio.to_thread(self.set_closing_window, *args, **kwargs)

    async def async_set_awaiting_review(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously set session awaiting review."""
        return await asyncio.to_thread(self.set_awaiting_review, *args, **kwargs)

    async def async_set_completed(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously set session completed."""
        return await asyncio.to_thread(self.set_completed, *args, **kwargs)

    async def async_set_terminated(self, *args, **kwargs) -> Optional[SessionRecord]:
        """Asynchronously set session terminated."""
        return await asyncio.to_thread(self.set_terminated, *args, **kwargs)

    async def async_add_seat_record(self, *args, **kwargs) -> SeatRecord:
        """Asynchronously hot-add a seat."""
        return await asyncio.to_thread(self.add_seat_record, *args, **kwargs)

    async def async_soft_remove_seat(self, *args, **kwargs) -> Optional[SeatRecord]:
        """Asynchronously soft-remove a seat."""
        return await asyncio.to_thread(self.soft_remove_seat, *args, **kwargs)

    async def async_get_active_seats(self, *args, **kwargs) -> List[SeatRecord]:
        """Asynchronously get active seats."""
        return await asyncio.to_thread(self.get_active_seats, *args, **kwargs)

    async def async_record_coordinator_message(self, *args, **kwargs) -> CoordinatorMessageRecord:
        """Asynchronously record a coordinator message."""
        return await asyncio.to_thread(self.record_coordinator_message, *args, **kwargs)

    async def async_get_coordinator_message(self, *args, **kwargs) -> Optional[CoordinatorMessageRecord]:
        """Asynchronously get a coordinator message by ID."""
        return await asyncio.to_thread(self.get_coordinator_message, *args, **kwargs)

    async def async_get_coordinator_messages(self, *args, **kwargs) -> List[CoordinatorMessageRecord]:
        """Asynchronously get coordinator messages."""
        return await asyncio.to_thread(self.get_coordinator_messages, *args, **kwargs)


# =====================================================================
# Dedicated Asynchronous Facade
# =====================================================================

class AsyncStorage:
    """Asynchronous facade over Storage for clean `await storage.log_event(...)` ergonomics."""

    def __init__(
        self,
        db_path: Union[str, Path],
        session_id: Optional[str] = None,
        on_event_logged: Optional[Any] = None,
    ):
        self._sync_storage = Storage(db_path, session_id=session_id)
        self._on_event_logged = on_event_logged

    def set_on_event_logged(self, callback: Optional[Any]) -> None:
        """Attach or clear an async/sync callback invoked after log_event commits."""
        self._on_event_logged = callback

    @property
    def sync(self) -> Storage:
        """Direct access to underlying synchronous Storage."""
        return self._sync_storage

    @property
    def session_id(self) -> Optional[str]:
        return self._sync_storage.session_id

    @session_id.setter
    def session_id(self, val: Optional[str]) -> None:
        self._sync_storage.session_id = val

    async def init_db(self) -> None:
        await self._sync_storage.async_init_db()

    async def create_session(self, *args, **kwargs) -> SessionRecord:
        return await self._sync_storage.async_create_session(*args, **kwargs)

    async def get_session(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_get_session(*args, **kwargs)

    async def update_session(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_update_session(*args, **kwargs)

    async def list_sessions(self) -> List[SessionRecord]:
        return await self._sync_storage.async_list_sessions()

    async def upsert_seat(self, *args, **kwargs) -> SeatRecord:
        return await self._sync_storage.async_upsert_seat(*args, **kwargs)

    async def get_seat(self, *args, **kwargs) -> Optional[SeatRecord]:
        return await self._sync_storage.async_get_seat(*args, **kwargs)

    async def list_seats(self, *args, **kwargs) -> List[SeatRecord]:
        return await self._sync_storage.async_list_seats(*args, **kwargs)

    async def get_seats(self, *args, **kwargs) -> List[SeatRecord]:
        return await self._sync_storage.async_get_seats(*args, **kwargs)

    async def update_seat_state(self, *args, **kwargs) -> None:
        await self._sync_storage.async_update_seat_state(*args, **kwargs)

    async def update_seat_checkpoint(self, *args, **kwargs) -> None:
        await self._sync_storage.async_update_seat_checkpoint(*args, **kwargs)

    async def log_event(self, *args, **kwargs) -> EventRecord:
        event = await self._sync_storage.async_log_event(*args, **kwargs)
        if self._on_event_logged is not None:
            try:
                res = self._on_event_logged(event)
                if asyncio.iscoroutine(res):
                    await res
            except Exception as exc:
                logger.debug(f"on_event_logged callback error: {exc}")
        return event

    async def get_event(self, *args, **kwargs) -> Optional[EventRecord]:
        return await self._sync_storage.async_get_event(*args, **kwargs)

    async def get_events(self, *args, **kwargs) -> List[EventRecord]:
        return await self._sync_storage.async_get_events(*args, **kwargs)

    async def get_visible_events(self, *args, **kwargs) -> List[EventRecord]:
        return await self._sync_storage.async_get_visible_events(*args, **kwargs)

    async def get_latest_seq_id(self, *args, **kwargs) -> int:
        return await self._sync_storage.async_get_latest_seq_id(*args, **kwargs)

    async def get_latest_git_commit(self, *args, **kwargs) -> Optional[str]:
        return await self._sync_storage.async_get_latest_git_commit(*args, **kwargs)

    async def log_ipc_audit(self, *args, **kwargs) -> int:
        return await self._sync_storage.async_log_ipc_audit(*args, **kwargs)

    async def update_ipc_audit(self, *args, **kwargs) -> None:
        await self._sync_storage.async_update_ipc_audit(*args, **kwargs)

    async def get_ipc_audit_logs(self, *args, **kwargs) -> List[IPCAuditRecord]:
        return await self._sync_storage.async_get_ipc_audit_logs(*args, **kwargs)

    async def record_cost(self, *args, **kwargs) -> Dict[str, Any]:
        return await self._sync_storage.async_record_cost(*args, **kwargs)

    async def get_cost_summary(self, *args, **kwargs) -> Dict[str, Any]:
        return await self._sync_storage.async_get_cost_summary(*args, **kwargs)

    async def fork_session(self, *args, **kwargs) -> str:
        return await self._sync_storage.async_fork_session(*args, **kwargs)

    async def update_session_status(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_update_session_status(*args, **kwargs)

    async def set_closing_window(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_set_closing_window(*args, **kwargs)

    async def set_awaiting_review(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_set_awaiting_review(*args, **kwargs)

    async def set_completed(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_set_completed(*args, **kwargs)

    async def set_terminated(self, *args, **kwargs) -> Optional[SessionRecord]:
        return await self._sync_storage.async_set_terminated(*args, **kwargs)

    async def add_seat_record(self, *args, **kwargs) -> SeatRecord:
        return await self._sync_storage.async_add_seat_record(*args, **kwargs)

    async def soft_remove_seat(self, *args, **kwargs) -> Optional[SeatRecord]:
        return await self._sync_storage.async_soft_remove_seat(*args, **kwargs)

    async def get_active_seats(self, *args, **kwargs) -> List[SeatRecord]:
        return await self._sync_storage.async_get_active_seats(*args, **kwargs)

    async def record_coordinator_message(self, *args, **kwargs) -> CoordinatorMessageRecord:
        return await self._sync_storage.async_record_coordinator_message(*args, **kwargs)

    async def get_coordinator_message(self, *args, **kwargs) -> Optional[CoordinatorMessageRecord]:
        return await self._sync_storage.async_get_coordinator_message(*args, **kwargs)

    async def get_coordinator_messages(self, *args, **kwargs) -> List[CoordinatorMessageRecord]:
        return await self._sync_storage.async_get_coordinator_messages(*args, **kwargs)


# =====================================================================
# Standalone Helper Functions
# =====================================================================

def fork_session(
    session_id: str,
    target_seq_id: int,
    db_path: Union[str, Path] = "council.db",
    new_session_id: Optional[str] = None,
    new_title: Optional[str] = None,
    base_workspace_dir: Optional[Union[str, Path]] = None,
    target_db_path: Optional[Union[str, Path]] = None,
) -> str:
    """Convenience standalone wrapper for Time-Travel Forking."""
    storage = Storage(db_path, session_id=session_id)
    return storage.fork_session(
        session_id=session_id,
        target_seq_id=target_seq_id,
        new_session_id=new_session_id,
        new_title=new_title,
        base_workspace_dir=base_workspace_dir,
        target_db_path=target_db_path,
    )
