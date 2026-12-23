"""Sovereign Multi-Seat AI Council — Multi-Council Manager (v2.1).

Orchestrates concurrent sovereign councils within a single FastAPI process:
1. CouncilRuntime lifecycle container with strict workspace, WAL, and socket isolation.
2. CouncilManager multi-room registry with dynamic hot-seat management.
3. Upward handoff resolution, graceful/immediate termination, and debrief generation.
4. Auto-committed file drops to /shared/ authored by OBSERVER_DATA.
5. Crash-safe startup recovery and SIGINT/SIGTERM shutdown.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import math
import os
import re
import shutil
import sqlite3
import tempfile
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
)

from orchestrator.engine import CouncilEngine
from orchestrator.git_ledger import GitLedger
from orchestrator.ipc_broker import IPCBroker
from orchestrator.mcp_gateway import mcp_gateway
from orchestrator.providers import normalize_thinking_level
from orchestrator.sandbox import SandboxRunner
from orchestrator.storage import (
    validate_lifecycle_config,
    normalize_lifecycle_mode,
    AsyncStorage,
    EventRecord,
    SeatRecord,
    SessionRecord,
    Storage,
)
from orchestrator.watchdog import Watchdog

logger = logging.getLogger("council.manager")

# Type aliases matching system specifications
StorageManager = AsyncStorage
DeterministicWatchdog = Watchdog

_SAFE_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

FIREWALL_POLICY_PRESETS: Dict[str, Dict[str, Any]] = {
    "observer_gated": {
        "require_observer_approval_live": True,
        "require_observer_approval_preview": True,
        "require_observer_approval_mcp_write": False,
        "allow_live_trading": False,
        "allow_preview_server": True,
    },
    "strict_observer_approval": {
        "require_observer_approval_live": True,
        "require_observer_approval_preview": True,
        "require_observer_approval_mcp_write": True,
        "allow_live_trading": False,
        "allow_preview_server": True,
        "max_position_size_usd": 5000.0,
        "max_daily_drawdown_pct": 0.03,
    },
    "permissive": {
        "require_observer_approval_live": True,
        "require_observer_approval_preview": False,
        "require_observer_approval_mcp_write": False,
        "allow_live_trading": False,
        "allow_preview_server": True,
    },
}


def validate_safe_identifier(value: str, label: str = "id") -> str:
    """Validate that an identifier contains only [A-Za-z0-9_-] with no path traversal."""
    if not isinstance(value, str):
        raise ValueError(f"Invalid {label}: expected string.")
    clean = value.strip()
    if label == "seat_id":
        clean = clean.lstrip("@")
    if not clean or not _SAFE_IDENTIFIER_RE.fullmatch(clean):
        raise ValueError(
            f"Invalid {label} '{value}': must match ^[A-Za-z0-9_-]{{1,64}}$ with no path traversal."
        )
    return clean


def normalize_session_config(raw_config: Any) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Normalize session/arena config and extract resolved firewall_policy dict.

    Returns (normalized_session_config, firewall_policy_dict).
    """
    if isinstance(raw_config, str):
        try:
            parsed = json.loads(raw_config)
            cfg = dict(parsed) if isinstance(parsed, dict) else {}
        except Exception:
            cfg = {}
    elif isinstance(raw_config, dict):
        cfg = dict(raw_config)
    else:
        cfg = {}

    raw_fw = cfg.get("firewall_policy")
    fw_dict: Dict[str, Any] = {}
    if isinstance(raw_fw, str):
        preset_key = raw_fw.strip().lower()
        cfg["firewall_preset"] = raw_fw
        fw_dict = dict(FIREWALL_POLICY_PRESETS.get(preset_key, FIREWALL_POLICY_PRESETS["observer_gated"]))
        cfg["firewall_policy"] = fw_dict
    elif isinstance(raw_fw, dict):
        fw_dict = dict(raw_fw)
        cfg["firewall_policy"] = fw_dict
    elif raw_fw is not None:
        cfg["firewall_policy"] = {}

    if "thinking_level" in cfg or cfg.get("reasoning_effort"):
        cfg["thinking_level"] = normalize_thinking_level(
            cfg.get("thinking_level") if "thinking_level" in cfg else cfg.get("reasoning_effort")
        )

    return cfg, fw_dict


def _make_ipc_broker(
    session_id: str,
    ws_dir: Path,
    db_path: Path,
    fw_policy: Dict[str, Any],
    session_cfg: Dict[str, Any],
    event_callback: Callable[[Dict[str, Any]], Any],
) -> IPCBroker:
    """Instantiate IPCBroker compatible with both legacy and extended IPCBroker signatures."""
    params = inspect.signature(IPCBroker.__init__).parameters
    kwargs: Dict[str, Any] = {
        "session_id": session_id,
        "workspace_dir": ws_dir,
        "db_path": db_path,
    }
    if "firewall_policy" in params:
        kwargs["firewall_policy"] = fw_policy or None
    if "event_callback" in params:
        kwargs["event_callback"] = event_callback
    if "session_config" in params:
        kwargs["session_config"] = session_cfg
    broker = IPCBroker(**kwargs)
    if "event_callback" not in params and hasattr(broker, "set_event_callback"):
        broker.set_event_callback(event_callback)
    return broker


# ==============================================================================
# Council Runtime
# ==============================================================================

@dataclass
class CouncilRuntime:
    """Runtime container encapsulating all isolated components of an active council."""

    session_id: str
    storage: StorageManager
    engine: CouncilEngine
    ipc_broker: IPCBroker
    watchdog: DeterministicWatchdog
    roster_lock: asyncio.Lock
    workspace_dir: Path
    shared_dir: Path
    private_dir: Path
    run_dir: Path
    git_ledger: GitLedger
    sandbox_runner: SandboxRunner
    metadata: Dict[str, Any] = field(default_factory=dict)
    active_seat_tasks: Dict[str, asyncio.Task] = field(default_factory=dict)
    is_shutting_down: bool = False

    @property
    def name(self) -> str:
        """Display name/title of this council session."""
        return str(
            self.metadata.get("title")
            or self.metadata.get("name")
            or self.session_id
        )

    @property
    def status(self) -> str:
        """Non-blocking cached operational status of this council session."""
        return str(self.metadata.get("status", "PAUSED"))

    async def get_status(self) -> str:
        """Asynchronously refresh and return session status from storage."""
        try:
            sess = await self.storage.get_session(self.session_id)
            if sess and getattr(sess, "status", None):
                self.metadata["status"] = str(sess.status)
                return str(sess.status)
        except Exception:
            pass
        return self.status

    @property
    def objective(self) -> str:
        """Primary goal or prompt objective of this council."""
        return str(self.metadata.get("objective", ""))

    @property
    def budget_usd(self) -> float:
        """Non-blocking cached dollar budget limit allocated to this council."""
        return float(self.metadata.get("budget_limit_usd", 10.0))

    async def get_budget_usd(self) -> float:
        """Asynchronously refresh and return dollar budget limit from storage."""
        try:
            sess = await self.storage.get_session(self.session_id)
            if sess and getattr(sess, "budget_limit_usd", None) is not None:
                val = float(sess.budget_limit_usd)
                self.metadata["budget_limit_usd"] = val
                return val
        except Exception:
            pass
        return self.budget_usd


# ==============================================================================
# Multi-Council Manager
# ==============================================================================

MAX_UPLOAD_FILE_BYTES = 25 * 1024 * 1024  # 25 MiB per uploaded file
GIT_AUTO_COMMIT_MAX_BYTES = 5 * 1024 * 1024  # Skip Git commit above 5 MiB to avoid repo bloat


def sanitize_upload_filename(raw_name: str) -> str:
    """Sanitize a browser-supplied filename into a safe single basename."""
    raw = str(raw_name or "").replace("\\", "/").strip()
    if "\x00" in raw:
        raise ValueError("Invalid filename.")
    base = raw.rsplit("/", 1)[-1].strip()
    if not base or base in (".", "..") or base.lower() == ".git":
        raise ValueError("Invalid upload filename.")
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", "", base)
    cleaned = re.sub(r"[^A-Za-z0-9._\- ]+", "_", cleaned)
    cleaned = re.sub(r"\s+", "_", cleaned).strip(" ._")
    if not cleaned or cleaned in (".", "..") or cleaned.lower() == ".git":
        raise ValueError("Invalid upload filename.")
    if len(cleaned) > 180:
        p = Path(cleaned)
        suffix = p.suffix[:24]
        stem = p.stem[: 180 - len(suffix)].rstrip("._- ") or "upload"
        cleaned = f"{stem}{suffix}"
    return cleaned


def _escape_gitignore_literal(rel_posix: str) -> str:
    """Escape glob metacharacters so a repo-relative path matches literally in .git/info/exclude."""
    escaped = re.sub(r"([\\\[\]*?#!])", r"\\\1", rel_posix)
    return f"/{escaped.lstrip('/')}"


def _append_git_info_exclude(shared_dir: Path, rel_posix: str) -> None:
    """Record a large skipped upload in .git/info/exclude so later auto-commits ignore it."""
    exclude_file = shared_dir / ".git" / "info" / "exclude"
    if not (shared_dir / ".git").exists():
        return
    pattern = _escape_gitignore_literal(rel_posix)
    exclude_file.parent.mkdir(parents=True, exist_ok=True)
    existing_bytes = exclude_file.read_bytes() if exclude_file.exists() else b""
    existing = existing_bytes.decode("utf-8", errors="ignore").splitlines()
    if pattern in existing:
        return
    with open(exclude_file, "a", encoding="utf-8") as f:
        if existing_bytes and not existing_bytes.endswith(b"\n"):
            f.write("\n")
        f.write(f"{pattern}\n")


class CouncilManager:
    """Multi-Council Manager maintaining concurrent council runtimes.

    Provides complete workspace isolation, per-seat Unix socket domains,
    dynamic hot-add/remove seat operations, and crash-safe WAL persistence.
    """

    def __init__(
        self,
        base_dir: Optional[Union[str, Path]] = None,
        workspaces_dir: Optional[Union[str, Path]] = None,
        event_broadcaster: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ):
        """Initialize the multi-council manager.

        Args:
            base_dir: Root project directory (defaults to parent of orchestrator/).
            workspaces_dir: Directory where per-council workspace directories reside.
            event_broadcaster: Optional global event sink for WebSocket telemetry.
        """
        self.base_dir = Path(base_dir or Path(__file__).resolve().parent.parent)
        self.workspaces_dir = Path(workspaces_dir or self.base_dir / "workspaces")
        self.workspaces_dir.mkdir(parents=True, exist_ok=True)
        self.event_broadcaster = event_broadcaster

        self.councils: Dict[str, CouncilRuntime] = {}
        self._lock = asyncio.Lock()
        self._install_locks: Dict[str, asyncio.Lock] = {}
        self._session_subscribers: Dict[str, List[Callable[[Dict[str, Any]], Any]]] = {}
        self.coordinator: Optional[Any] = None

    def set_coordinator(self, coordinator: Any) -> None:
        """Attach a ControlPlaneCoordinator reference."""
        self.coordinator = coordinator

    async def on_handoff(
        self, session_id: str, payload: Optional[Dict[str, Any]] = None
    ) -> None:
        """Handle upward handoff from a council transitioning to AWAITING_REVIEW."""
        handoff_status = str((payload or {}).get("status") or "AWAITING_REVIEW")
        runtime = self.get_council(session_id)
        if runtime:
            runtime.metadata["status"] = handoff_status

        card = None
        if self.coordinator and hasattr(self.coordinator, "handle_council_handoff"):
            try:
                card = await self.coordinator.handle_council_handoff(session_id)
            except Exception as e:
                logger.error(
                    f"Coordinator handoff generation error for session {session_id}: {e}"
                )

        if card is not None:
            handoff_dict = {
                "session_id": session_id,
                "status": getattr(card, "status", handoff_status),
                "deliverables": list(getattr(card, "deliverables", []) or []),
                "minority_notes": getattr(card, "minority_notes", None),
                "verification_status": getattr(card, "verification_status", "VERIFIED"),
                "telemetry": dict(getattr(card, "telemetry", {}) or {}),
                "markdown": getattr(card, "markdown", ""),
            }
            self._broadcast_event(session_id, {
                "type": "HANDOFF_CARD",
                "session_id": session_id,
                "handoff": handoff_dict,
            })

        self._broadcast_event(session_id, {
            "type": "COUNCIL_COMPLETED" if handoff_status == "COMPLETED" else "COUNCIL_AWAITING_REVIEW",
            "session_id": session_id,
            "status": handoff_status,
            "payload": payload or {},
        })

    # --------------------------------------------------------------------------
    # Council Creation & Lookup
    # --------------------------------------------------------------------------

    async def create_council(
        self,
        name: str,
        objective: str,
        budget_usd: float = 10.0,
        seats: Optional[Sequence[Any]] = None,
        auto_close_on_handoff: bool = False,
        initial_files: Optional[Union[List[Any], Dict[str, Any]]] = None,
        session_id: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None,
        start_immediately: bool = True,
        lifecycle_mode: Optional[str] = None,
        max_waves: Optional[int] = None,
        max_waves_per_cycle: Optional[int] = None,
        cycle_budget_usd: Optional[float] = None,
    ) -> CouncilRuntime:
        """Provision and instantiate a new sovereign council session.

        Provisions /shared/ and /private/ subdirectories, initializes Git tracking,
        creates the SQLite WAL database, opens Unix IPC sockets, and boots the engine.
        """
        lifecycle_cfg = validate_lifecycle_config(
            lifecycle_mode,
            max_waves=max_waves,
            cycle_budget_usd=cycle_budget_usd,
            max_waves_per_cycle=max_waves_per_cycle,
            require_mode=True,
        )
        async with self._lock:
            if session_id is not None:
                sid = validate_safe_identifier(session_id, "session_id")
            else:
                sid = f"sess_{uuid.uuid4().hex[:8]}"

            if sid in self.councils or (self.workspaces_dir / sid / "council.db").exists():
                raise ValueError(f"Council session '{sid}' already exists.")

            session_cfg, fw_policy = normalize_session_config(config)
            max_tool_steps = max(4, min(64, int(session_cfg.get("max_tool_steps_per_turn", 32) or 32)))
            raw_debounce = session_cfg.get("debounce_ms", 2000.0)
            debounce_ms = float(raw_debounce if raw_debounce is not None else 2000.0)

            seat_list = list(seats or [])
            validated_seats: List[Dict[str, Any]] = []
            seen_seat_ids: Set[str] = set()
            for idx, s in enumerate(seat_list):
                raw_s_id = (
                    getattr(s, "id", None)
                    or (s.get("id") if isinstance(s, dict) else None)
                    or (s.get("seat_id") if isinstance(s, dict) else None)
                    or f"seat_{idx+1}"
                )
                s_id = validate_safe_identifier(str(raw_s_id), "seat_id")
                if s_id in seen_seat_ids:
                    raise ValueError(f"Duplicate seat_id '{s_id}' in council specification.")
                seen_seat_ids.add(s_id)

                display_name = (
                    getattr(s, "display_name", None)
                    or (s.get("display_name") if isinstance(s, dict) else None)
                    or s_id
                )
                provider = (
                    getattr(s, "provider", None)
                    or (s.get("provider") if isinstance(s, dict) else None)
                    or "anthropic"
                )
                model_id = (
                    getattr(s, "model_id", None)
                    or (s.get("model_id") if isinstance(s, dict) else None)
                    or "claude-3-7-sonnet-latest"
                )
                role_brief = (
                    getattr(s, "role_brief", None)
                    or (s.get("role_brief") if isinstance(s, dict) else None)
                    or "Autonomous Council Member"
                )
                seat_conf = (
                    getattr(s, "config", None)
                    or (s.get("config") if isinstance(s, dict) else None)
                    or {}
                )
                validated_seats.append({
                    "id": s_id,
                    "display_name": display_name,
                    "provider": provider,
                    "model_id": model_id,
                    "role_brief": role_brief,
                    "config": seat_conf,
                })

            ws_dir = (self.workspaces_dir / sid).resolve()
            ws_dir.relative_to(self.workspaces_dir.resolve())
            shared_dir = ws_dir / "shared"
            private_dir = ws_dir / "private"
            run_dir = ws_dir / "run"

            ws_dir.mkdir(parents=True, exist_ok=True)
            shared_dir.mkdir(parents=True, exist_ok=True)
            private_dir.mkdir(parents=True, exist_ok=True)
            run_dir.mkdir(parents=True, exist_ok=True)

            # 1. Write initial files to /shared/ if provided
            if initial_files:
                await asyncio.to_thread(self._write_files_to_shared, shared_dir, initial_files)

            # 2. Compile MCP typed stubs into /bridge_stubs/ if MCP servers are registered
            try:
                await mcp_gateway.compile_all_stubs(ws_dir / "bridge_stubs")
            except Exception as e:
                logger.debug(f"MCP stub compilation skipped for {sid}: {e}")

            # 3. Initialize Git repo in /shared/
            git_ledger = GitLedger(shared_dir)
            await asyncio.to_thread(git_ledger.auto_init)
            if initial_files:
                try:
                    await asyncio.to_thread(
                        git_ledger.auto_commit,
                        seat_id="OBSERVER_DATA",
                        message="Initialize workspace with starter files",
                    )
                except Exception as e:
                    logger.debug(f"Git auto_commit for initial files skipped: {e}")

            # 4. Initialize SQLite WAL Storage
            db_path = ws_dir / "council.db"
            storage = AsyncStorage(
                str(db_path),
                session_id=sid,
                on_event_logged=lambda ev: self._emit_storage_event(sid, ev),
            )
            await storage.init_db()

            initial_status = "RUNNING" if start_immediately else "PAUSED"
            session_rec = await storage.create_session(
                id=sid,
                title=name,
                objective=objective,
                config=session_cfg,
                budget_limit_usd=float(budget_usd),
                status=initial_status,
                auto_close_on_handoff=1 if auto_close_on_handoff else 0,
                lifecycle_mode=lifecycle_cfg["lifecycle_mode"],
                max_waves=lifecycle_cfg["max_waves"],
                max_waves_per_cycle=lifecycle_cfg["max_waves_per_cycle"],
                cycle_budget_usd=lifecycle_cfg["cycle_budget_usd"],
            )

            # 5. Provision IPC Broker & Sockets
            ipc_broker = _make_ipc_broker(
                session_id=sid,
                ws_dir=ws_dir,
                db_path=db_path,
                fw_policy=fw_policy,
                session_cfg=session_cfg,
                event_callback=lambda ev: self._broadcast_event(sid, ev),
            )
            await ipc_broker.start_general_socket()
            try:
                # 6. Provision Initial Seats
                for seat_data in validated_seats:
                    s_id = seat_data["id"]
                    seat_conf = seat_data["config"]

                    # Create private seat workspace
                    (private_dir / s_id).mkdir(parents=True, exist_ok=True)

                    # Persist seat in SQLite
                    seat_rec = SeatRecord(
                        id=s_id,
                        session_id=sid,
                        display_name=seat_data["display_name"],
                        provider=seat_data["provider"],
                        model_id=seat_data["model_id"],
                        role_brief=seat_data["role_brief"],
                        state="PARKED",
                        status="ACTIVE",
                        joined_at_seq_id=0,
                        config_json=json.dumps(seat_conf) if isinstance(seat_conf, dict) else str(seat_conf),
                    )
                    await storage.upsert_seat(seat_rec)

                    # Bind per-seat Unix domain socket
                    await ipc_broker.register_seat_socket(session_id=sid, seat_id=s_id)

                # 7. Initialize Sandbox Runner & Deterministic Watchdog
                sandbox_runner = SandboxRunner(workspace_root=ws_dir)
                watchdog = Watchdog()

                # 8. Initialize Sovereign Event Loop Engine
                engine = CouncilEngine(
                    workspace_dir=ws_dir,
                    storage=storage,
                    sandbox_runner=sandbox_runner,
                    git_ledger=git_ledger,
                    event_broadcaster=lambda ev: self._broadcast_event(sid, ev),
                    max_tool_steps_per_turn=max_tool_steps,
                    debounce_ms=debounce_ms,
                    max_concurrent_seats=max(4, len(validated_seats)),
                )
                engine.council_manager = self
                engine.ipc_broker = ipc_broker

                # 9. Create CouncilRuntime
                if hasattr(engine, "get_roster_lock"):
                    roster_lock = engine.get_roster_lock(sid)
                else:
                    roster_lock = asyncio.Lock()
                    if hasattr(engine, "roster_lock"):
                        setattr(engine, "roster_lock", roster_lock)

                runtime = CouncilRuntime(
                    session_id=sid,
                    storage=storage,
                    engine=engine,
                    ipc_broker=ipc_broker,
                    watchdog=watchdog,
                    roster_lock=roster_lock,
                    workspace_dir=ws_dir,
                    shared_dir=shared_dir,
                    private_dir=private_dir,
                    run_dir=run_dir,
                    git_ledger=git_ledger,
                    sandbox_runner=sandbox_runner,
                    metadata={
                        "id": sid,
                        "name": name,
                        "title": name,
                        "objective": objective,
                        "config": session_cfg,
                        "budget_limit_usd": float(budget_usd),
                        "auto_close_on_handoff": bool(auto_close_on_handoff),
                        "status": initial_status,
                        "created_at": getattr(
                            session_rec, "created_at", datetime.now(timezone.utc).isoformat()
                        ),
                    },
                )

                self.councils[sid] = runtime

                # 10. Start engine if requested
                if start_immediately:
                    await engine.start_session(sid)

                logger.info(
                    f"Council '{name}' ({sid}) created with {len(validated_seats)} seats (status={initial_status})."
                )
                return runtime
            except BaseException:
                self.councils.pop(sid, None)
                try:
                    await ipc_broker.close()
                except Exception as close_exc:
                    logger.debug(f"Failed to close ipc_broker after partial init error for {sid}: {close_exc}")
                raise

    def get_council(self, session_id: str) -> Optional[CouncilRuntime]:
        """Retrieve an active council runtime by session_id."""
        return self.councils.get(session_id)

    async def ensure_runtime(self, session_id: str) -> Optional[CouncilRuntime]:
        """Retrieve a loaded CouncilRuntime or recover it from workspace on disk."""
        existing = self.councils.get(session_id)
        if existing is not None:
            return existing

        try:
            clean_sid = validate_safe_identifier(session_id, "session_id")
        except ValueError:
            return None

        ws_dir = (self.workspaces_dir / clean_sid).resolve()
        try:
            ws_dir.relative_to(self.workspaces_dir.resolve())
        except ValueError:
            return None
        if not (ws_dir / "council.db").exists():
            return None

        async with self._lock:
            existing = self.councils.get(clean_sid)
            if existing is not None:
                return existing
            runtime = await self._recover_council_from_dir(clean_sid, ws_dir)
            if runtime is not None:
                runtime.metadata.pop("_recovered_interrupted_seats", None)
                self.councils[clean_sid] = runtime
            return runtime

    async def list_councils(self) -> List[Dict[str, Any]]:
        """List all managed councils with telemetry and budgetary status."""
        results: List[Dict[str, Any]] = []

        for sid, runtime in list(self.councils.items()):
            try:
                seats = await runtime.storage.list_seats(session_id=sid)
                active_seats = [
                    s for s in seats if getattr(s, "status", "ACTIVE") == "ACTIVE"
                ]
                cost_summary = await runtime.storage.get_cost_summary(session_id=sid)
                usd_spent = float(cost_summary.get("total_cost_usd", 0.0))

                wave_count = runtime.engine._current_wave_ids.get(sid, 0)
                sess = await runtime.storage.get_session(sid)
                status_str = getattr(
                    sess, "status", runtime.metadata.get("status", "UNKNOWN")
                )
                budget = float(
                    runtime.metadata.get(
                        "budget_limit_usd",
                        getattr(sess, "budget_limit_usd", 10.0),
                    )
                )

                results.append({
                    "id": sid,
                    "session_id": sid,
                    "name": runtime.name,
                    "title": runtime.name,
                    "status": status_str,
                    "active_seat_count": len(active_seats),
                    "seat_count": len(seats),
                    "wave_count": wave_count,
                    "usd_spent": round(usd_spent, 4),
                    "budget": budget,
                    "budget_limit_usd": budget,
                    "cost_vs_budget": {"spent": round(usd_spent, 4), "budget": budget},
                    "auto_close_on_handoff": bool(
                        runtime.metadata.get("auto_close_on_handoff", False)
                    ),
                    "lifecycle_mode": getattr(sess, "lifecycle_mode", None),
                    "max_waves": getattr(sess, "max_waves", None),
                    "max_waves_per_cycle": getattr(sess, "max_waves_per_cycle", None),
                    "cycle_budget_usd": getattr(sess, "cycle_budget_usd", None),
                    "created_at": runtime.metadata.get("created_at", ""),
                })
            except Exception as e:
                logger.warning(f"Error computing list entry for council {sid}: {e}")
                results.append({
                    "id": sid,
                    "session_id": sid,
                    "name": runtime.name,
                    "status": runtime.status,
                    "active_seat_count": 0,
                    "wave_count": 0,
                    "usd_spent": 0.0,
                    "budget": runtime.budget_usd,
                })

        return results

    # --------------------------------------------------------------------------
    # Pause & Resume Lifecycle
    # --------------------------------------------------------------------------

    async def pause_council(self, session_id: str) -> bool:
        """Pause a running council session."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            logger.warning(f"Cannot pause council {session_id}: not found.")
            return False

        await runtime.engine.pause_session(session_id)
        runtime.metadata["status"] = "PAUSED"
        try:
            await runtime.storage.update_session(session_id=session_id, status="PAUSED")
        except Exception as e:
            logger.debug(f"update_session status PAUSED: {e}")
        return True

    async def resume_council(self, session_id: str) -> bool:
        """Resume a paused council session."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            logger.warning(f"Cannot resume council {session_id}: not found.")
            return False

        try:
            sess = await runtime.storage.get_session(session_id)
            if sess and sess.budget_limit_usd > 0 and sess.total_cost_usd >= sess.budget_limit_usd:
                logger.warning(
                    f"Cannot resume council {session_id}: budget exhausted (${sess.total_cost_usd:.4f} >= ${sess.budget_limit_usd:.2f})."
                )
                runtime.metadata["status"] = "BUDGET_PAUSED"
                if sess.status != "BUDGET_PAUSED":
                    await runtime.storage.update_session(session_id=session_id, status="BUDGET_PAUSED")
                return False
        except Exception as e:
            logger.debug(f"Budget pre-check during resume_council: {e}")

        await runtime.engine.start_session(session_id)

        # If all active seats were parked in an already-started session with nothing queued, wake them cleanly
        try:
            latest_seq = await runtime.storage.get_latest_seq_id(session_id=session_id)
            if latest_seq > 0:
                seats_now = await runtime.storage.list_seats(session_id=session_id)
                active_seats_now = [
                    s for s in seats_now
                    if getattr(s, "status", "ACTIVE") == "ACTIVE"
                    and not runtime.engine.is_seat_removed(session_id, s.id)
                ]
                coalesce_q = runtime.engine._coalesce_queues.get(session_id, set())
                paused_q = runtime.engine._paused_coalesce_queues.get(session_id, set())
                if (
                    active_seats_now
                    and not coalesce_q
                    and not paused_q
                    and all(getattr(s, "state", "PARKED") in ("PARKED", "ERROR") for s in active_seats_now)
                ):
                    sess_chk = await runtime.storage.get_session(session_id)
                    if sess_chk and getattr(sess_chk, "status", "") == "RUNNING":
                        runtime.engine.queue_seat_wake(session_id, [s.id for s in active_seats_now])
        except Exception as wake_err:
            logger.debug(f"resume_council wake check: {wake_err}")

        try:
            sess_after = await runtime.storage.get_session(session_id)
            actual_status = getattr(sess_after, "status", "RUNNING") if sess_after else "RUNNING"
        except Exception:
            actual_status = "RUNNING"
        runtime.metadata["status"] = actual_status
        return actual_status not in ("BUDGET_PAUSED", "COMPLETED", "TERMINATED")

    # --------------------------------------------------------------------------
    # Teardown & Debrief Generation
    # --------------------------------------------------------------------------

    async def _cancel_and_await_session_tasks(
        self, runtime: CouncilRuntime, session_id: str
    ) -> None:
        """Cancel all active/queued tasks for a session and await their completion."""
        to_await: List[asyncio.Task] = []

        if hasattr(runtime.engine, "cancel_session_tasks"):
            try:
                res = runtime.engine.cancel_session_tasks(session_id)
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                logger.debug(f"engine.cancel_session_tasks error for {session_id}: {e}")

        for seat_id, task in list(runtime.active_seat_tasks.items()):
            if task and not task.done():
                task.cancel()
                to_await.append(task)
        runtime.active_seat_tasks.clear()

        if hasattr(runtime.engine, "_session_tasks") and session_id in runtime.engine._session_tasks:
            task = runtime.engine._session_tasks.pop(session_id)
            if task and not task.done():
                task.cancel()
                to_await.append(task)

        if hasattr(runtime.engine, "_coalesce_timer_tasks") and session_id in runtime.engine._coalesce_timer_tasks:
            task = runtime.engine._coalesce_timer_tasks.pop(session_id)
            if task and not task.done():
                task.cancel()
                to_await.append(task)

        if hasattr(runtime.engine, "_coalesce_queues"):
            runtime.engine._coalesce_queues.pop(session_id, None)

        for attr in ("_active_seat_tasks", "_queued_state_tasks"):
            task_map = getattr(runtime.engine, attr, None)
            if isinstance(task_map, dict):
                for key in [k for k in list(task_map.keys()) if isinstance(k, tuple) and k[0] == session_id]:
                    t = task_map.pop(key, None)
                    if t and not t.done():
                        t.cancel()
                        to_await.append(t)

        if to_await:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*to_await, return_exceptions=True),
                    timeout=2.0,
                )
            except Exception:
                pass

    async def end_council(
        self,
        session_id: str,
        mode: str = "graceful",
        generate_debrief: bool = True,
    ) -> Dict[str, Any]:
        """Terminate a council session in graceful or immediate mode.

        Graceful:
        - Stops queuing wakes.
        - Waits up to 10s for active wave execution / git writes to flush.
        - Cancels & awaits remaining engine/seat tasks and kills active sandboxes.
        - Tears down IPC sockets, preview servers, and browser handlers in try/finally.
        - Sets session status to 'COMPLETED'.
        - Generates structured debrief if requested.

        Immediate:
        - Hard-cancels & awaits seat turns and engine tasks.
        - Kills active sandboxes, unlinks sockets, and stops preview servers in try/finally.
        - Sets session status to 'TERMINATED'.
        """
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        runtime.is_shutting_down = True
        final_status = "COMPLETED" if mode == "graceful" else "TERMINATED"

        try:
            if mode == "graceful":
                logger.info(f"Gracefully terminating council {session_id}...")
                # 1. Stop queuing new wakes
                await runtime.engine.pause_session(session_id)

                # 2. Wait up to 10s for active wave/disk writes to finish
                wave_lock = runtime.engine._active_wave_locks.get(session_id)
                if wave_lock and wave_lock.locked():
                    try:
                        async with asyncio.timeout(10.0):
                            async with wave_lock:
                                pass
                    except (asyncio.TimeoutError, TimeoutError):
                        logger.warning(
                            f"Session {session_id} graceful wait for active wave timed out after 10s."
                        )
                    except Exception as e:
                        logger.debug(f"Wait on wave_lock ended with: {e}")
            else:
                logger.info(f"Immediately terminating council {session_id}...")

            # 3. Cancel & await lingering seat/engine tasks
            await self._cancel_and_await_session_tasks(runtime, session_id)

            # 4. Kill any active sandbox subprocesses for this session
            if hasattr(runtime.sandbox_runner, "kill_session_processes"):
                try:
                    await runtime.sandbox_runner.kill_session_processes(session_id)
                except Exception as e:
                    logger.debug(f"kill_session_processes error for {session_id}: {e}")
        finally:
            # 5. Always teardown IPC broker, preview servers, browser, and sockets
            try:
                await runtime.ipc_broker.close()
            except Exception as e:
                logger.warning(f"Error closing ipc_broker for {session_id}: {e}")

            try:
                await mcp_gateway.reap_idle_servers()
            except Exception as e:
                logger.debug(f"MCP idle server reap error: {e}")

        # 6. Mark final status in storage and metadata
        try:
            await runtime.storage.update_session(session_id=session_id, status=final_status)
        except Exception as e:
            logger.debug(f"update_session {final_status}: {e}")
        runtime.metadata["status"] = final_status

        # 7. Generate structured debrief if requested
        debrief = None
        if generate_debrief:
            debrief = await self._generate_debrief(runtime, mode=mode)

        self._broadcast_event(session_id, {
            "type": "COUNCIL_ENDED",
            "session_id": session_id,
            "status": final_status,
            "mode": mode,
            "debrief": debrief,
        })

        # 8. Release per-session in-memory locks, subscriber lists, and engine scratch state
        self._install_locks.pop(session_id, None)
        self._session_subscribers.pop(session_id, None)
        if hasattr(runtime.engine, "cleanup_session_state"):
            try:
                runtime.engine.cleanup_session_state(session_id, keep_wave_count=True)
            except Exception as e:
                logger.debug(f"cleanup_session_state error for {session_id}: {e}")

        return {
            "session_id": session_id,
            "status": final_status,
            "mode": mode,
            "debrief": debrief,
        }

    async def delete_council(self, session_id: str) -> Dict[str, Any]:
        """Stop any active runtime/sandboxes and permanently delete a council workspace from disk."""
        clean_sid = str(session_id or "").strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", clean_sid):
            raise ValueError(f"Invalid session_id '{session_id}'.")

        ws_root = self.workspaces_dir.resolve()
        raw_dir = self.workspaces_dir / clean_sid
        if raw_dir.is_symlink():
            raise ValueError(f"Refusing to delete symlinked workspace '{clean_sid}'.")
        target_dir = raw_dir.resolve()
        if target_dir == ws_root:
            raise ValueError("Refusing to delete workspaces root.")
        try:
            target_dir.relative_to(ws_root)
        except ValueError:
            raise ValueError(f"Workspace path for '{clean_sid}' escapes workspaces_dir.")

        runtime = self.get_council(clean_sid)
        if runtime is None and not target_dir.exists():
            raise FileNotFoundError(f"Council '{clean_sid}' not found.")

        if runtime is not None:
            runtime.is_shutting_down = True
            try:
                await self._cancel_and_await_session_tasks(runtime, clean_sid)
                if hasattr(runtime.sandbox_runner, "kill_session_processes"):
                    try:
                        await runtime.sandbox_runner.kill_session_processes(clean_sid)
                    except Exception as e:
                        logger.debug(f"kill_session_processes error during delete {clean_sid}: {e}")
            finally:
                try:
                    await runtime.ipc_broker.close()
                except Exception as e:
                    logger.warning(f"Error closing ipc_broker during delete {clean_sid}: {e}")
                try:
                    await mcp_gateway.reap_idle_servers()
                except Exception as e:
                    logger.debug(f"MCP idle server reap error during delete {clean_sid}: {e}")

            if hasattr(runtime.engine, "cleanup_session_state"):
                try:
                    runtime.engine.cleanup_session_state(clean_sid, keep_wave_count=False)
                except Exception as e:
                    logger.debug(f"cleanup_session_state error during delete {clean_sid}: {e}")

            # Close any cached sqlite handles cleanly before removing workspace directory
            for attr in ("storage",):
                st_obj = getattr(runtime, attr, None)
                close_fn = getattr(st_obj, "close", None)
                if callable(close_fn):
                    try:
                        close_fn()
                    except Exception:
                        pass

            self.councils.pop(clean_sid, None)
            self._install_locks.pop(clean_sid, None)
            self._session_subscribers.pop(clean_sid, None)

        if target_dir.exists():
            await asyncio.to_thread(shutil.rmtree, target_dir)

        logger.info("Permanently deleted council workspace %s", clean_sid)
        return {"status": "deleted", "session_id": clean_sid}

    async def _generate_debrief(
        self, runtime: CouncilRuntime, mode: str
    ) -> Dict[str, Any]:
        """Generate non-blocking read-only debrief assessing deliverables and telemetry."""
        def _collect_fs_and_git() -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
            deliv: List[Dict[str, Any]] = []
            if runtime.shared_dir.exists():
                for p in runtime.shared_dir.rglob("*"):
                    if p.is_file() and not any(part.startswith(".git") for part in p.parts):
                        try:
                            rel = str(p.relative_to(runtime.shared_dir))
                            deliv.append({
                                "path": rel,
                                "size_bytes": p.stat().st_size,
                            })
                        except Exception:
                            pass
            commits: List[Dict[str, Any]] = []
            try:
                commits = runtime.git_ledger.log(max_count=10)
            except Exception:
                pass
            return deliv, commits

        deliverables, git_commits = await asyncio.to_thread(_collect_fs_and_git)

        cost_summary: Dict[str, Any] = {}
        try:
            cost_summary = await runtime.storage.get_cost_summary(
                session_id=runtime.session_id
            )
        except Exception:
            pass

        return {
            "session_id": runtime.session_id,
            "mode": mode,
            "deliverables": deliverables,
            "git_commits": git_commits,
            "total_cost_usd": cost_summary.get("total_cost_usd", 0.0),
            "total_waves": runtime.engine._current_wave_ids.get(runtime.session_id, 0),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    # --------------------------------------------------------------------------
    # Hot-Roster Mutations (Add / Remove Seat)
    # --------------------------------------------------------------------------

    async def add_seat(
        self,
        session_id: str,
        display_name: str,
        provider: str,
        model_id: str,
        role_brief: str,
        config: Optional[Dict[str, Any]] = None,
        onboarding_mode: str = "full_public",
    ) -> Dict[str, Any]:
        """Dynamically add an active seat to a running council.

        1. Validates council state, SovereigntyLinter on role_brief, and seat_id.
        2. Acquires runtime.roster_lock.
        3. Inserts seat record into storage (status='ACTIVE', joined_at_seq_id=current_seq_id).
        4. Creates isolated /private/<seat_id>/ directory.
        5. Calls ipc_broker.register_seat_socket(session_id, seat_id).
        6. Logs and broadcasts neutral SEAT_JOINED room event.
        7. Wakes the new seat immediately.
        """
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        # Enforce Sovereignty Linter even when add_seat is called directly (e.g. REST)
        from orchestrator.coordinator import SovereigntyLinter
        valid_brief, issues = SovereigntyLinter.lint(role_brief)
        if not valid_brief:
            issue_msg = "\n".join(f"- {i}" for i in issues)
            raise ValueError(
                f"Sovereignty violation in role_brief for seat '{display_name}':\n{issue_msg}"
            )

        raw_cfg = dict(config or {})
        raw_cfg["onboarding_mode"] = onboarding_mode
        if "thinking_level" in raw_cfg and raw_cfg["thinking_level"] is not None:
            raw_cfg["thinking_level"] = normalize_thinking_level(raw_cfg["thinking_level"])

        async with runtime.roster_lock:
            current_status = await runtime.get_status()
            if runtime.is_shutting_down or current_status in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
                raise ValueError(
                    f"Cannot add seat to council '{session_id}' in status '{current_status}'."
                )

            # 1. Determine and validate seat_id
            explicit_id = raw_cfg.get("id") or raw_cfg.get("seat_id")
            if explicit_id is not None:
                seat_id = validate_safe_identifier(str(explicit_id), "seat_id")
            else:
                slug = re.sub(r"[^a-zA-Z0-9_]+", "_", display_name.lower().strip()).strip("_") or "member"
                seat_id = validate_safe_identifier(f"seat_{slug}_{uuid.uuid4().hex[:4]}", "seat_id")

            # Reject duplicate active seat_id
            existing_seat = await runtime.storage.get_seat(seat_id, session_id=session_id)
            if existing_seat and getattr(existing_seat, "status", "ACTIVE") == "ACTIVE":
                raise ValueError(f"Seat '{seat_id}' already exists in council '{session_id}'.")

            # 2. Get current seq_id checkpoint
            try:
                current_seq_id = await runtime.storage.get_latest_seq_id(
                    session_id=session_id
                )
            except Exception:
                current_seq_id = 0

            # 3. Create private seat workspace directory
            seat_private_dir = (runtime.private_dir / seat_id).resolve()
            seat_private_dir.relative_to(runtime.private_dir.resolve())
            seat_private_dir.mkdir(parents=True, exist_ok=True)

            # 4. Insert seat into storage
            seat_record = SeatRecord(
                id=seat_id,
                session_id=session_id,
                display_name=display_name,
                provider=provider,
                model_id=model_id,
                role_brief=role_brief,
                state="QUEUED",
                status="ACTIVE",
                joined_at_seq_id=current_seq_id,
                config_json=json.dumps(raw_cfg),
                onboarding_mode=onboarding_mode,
            )
            await runtime.storage.upsert_seat(seat_record)

            # 5. Register live Unix domain socket
            socket_path = await runtime.ipc_broker.register_seat_socket(
                session_id=session_id, seat_id=seat_id
            )

            # 6. Post neutral SEAT_JOINED room event
            payload = {
                "message": f"[ROOM] Seat '{display_name}' ({seat_id}) joined the council.",
                "seat_id": seat_id,
                "display_name": display_name,
                "role_brief": role_brief,
                "onboarding_mode": onboarding_mode,
                "joined_at_seq_id": current_seq_id,
            }
            current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
            ev = await runtime.storage.log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="ROOM",
                event_type="SEAT_JOINED",
                visibility="PUBLIC",
                target_seats=[],
                payload=payload,
            )

            self._broadcast_event(session_id, {
                "type": "SEAT_JOINED",
                "session_id": session_id,
                "seq_id": getattr(ev, "seq_id", 0),
                "wave_id": getattr(ev, "wave_id", current_wave),
                "seat_id": seat_id,
                "display_name": display_name,
                "role_brief": role_brief,
                "message": payload["message"],
                "joined_at_seq_id": current_seq_id,
                "socket_path": socket_path,
                "payload": payload,
                "created_at": getattr(ev, "created_at", None),
            })

            # Clear from engine _removed_seats if previously present
            if hasattr(runtime.engine, "_removed_seats") and session_id in runtime.engine._removed_seats:
                runtime.engine._removed_seats[session_id].discard(seat_id)

            # 7. Wake the new seat immediately
            runtime.engine.queue_seat_wake(session_id, [seat_id])

            logger.info(
                f"Council {session_id}: Hot-added seat '{display_name}' ({seat_id}) at seq_{current_seq_id}."
            )
            return {
                "status": "success",
                "seat_id": seat_id,
                "display_name": display_name,
                "provider": provider,
                "model_id": model_id,
                "role_brief": role_brief,
                "socket_path": socket_path,
                "joined_at_seq_id": current_seq_id,
            }

    async def remove_seat(
        self, session_id: str, seat_id: str, reason: str = ""
    ) -> Dict[str, Any]:
        """Dynamically remove a seat from an active council.

        1. Acquires runtime.roster_lock.
        2. Soft-removes seat in storage (status='REMOVED', removed_at_seq_id=current_seq_id).
        3. Cancels & awaits seat's active task, kills sandbox/preview processes, dequeues wakes.
        4. Unlinks Unix socket via ipc_broker.unregister_seat_socket.
        5. Reconciles CLOSING_WINDOW pending_seat_ids and triggers handoff if unanimous.
        6. Logs and broadcasts neutral SEAT_REMOVED room event.
        """
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        raw_seat = (seat_id or "").strip().lstrip("@")
        if not raw_seat or ".." in raw_seat or "/" in raw_seat or "\\" in raw_seat or "\x00" in raw_seat:
            raise ValueError(f"Invalid seat_id: {seat_id!r}")

        async with runtime.roster_lock:
            target_seat_id = raw_seat
            if not _SAFE_IDENTIFIER_RE.fullmatch(target_seat_id):
                # Allow resolving exact display_name to canonical seat.id when called by name
                all_seats_lookup = await runtime.storage.list_seats(session_id=session_id)
                matched = next(
                    (s for s in all_seats_lookup if getattr(s, "display_name", None) == raw_seat),
                    None,
                )
                if matched is None:
                    raise ValueError(f"Invalid seat_id '{seat_id}': must match ^[A-Za-z0-9_-]{{1,64}}$.")
                target_seat_id = matched.id

            # 1. Check current seq_id
            try:
                current_seq_id = await runtime.storage.get_latest_seq_id(
                    session_id=session_id
                )
            except Exception:
                current_seq_id = 0

            # 2. Update seat in storage to REMOVED
            if hasattr(runtime.storage, "soft_remove_seat"):
                await runtime.storage.soft_remove_seat(
                    seat_id=target_seat_id,
                    session_id=session_id,
                    removed_at_seq_id=current_seq_id,
                )
            elif hasattr(runtime.storage, "sync") and hasattr(runtime.storage.sync, "soft_remove_seat"):
                await asyncio.to_thread(
                    runtime.storage.sync.soft_remove_seat,
                    seat_id=target_seat_id,
                    session_id=session_id,
                    removed_at_seq_id=current_seq_id,
                )
            else:
                seat = await runtime.storage.get_seat(target_seat_id, session_id=session_id)
                if seat:
                    seat.status = "REMOVED"
                    seat.removed_at_seq_id = current_seq_id
                    seat.state = "PARKED"
                    await runtime.storage.upsert_seat(seat)

            # Mark removed in engine cache for zero-cost bounce checks
            if hasattr(runtime.engine, "_removed_seats"):
                runtime.engine._removed_seats.setdefault(session_id, set()).add(target_seat_id)

            # 3. Cancel active tasks, await cancellation, and dequeue from engine
            to_await: List[asyncio.Task] = []
            active_task = runtime.active_seat_tasks.pop(target_seat_id, None)
            if active_task and not active_task.done():
                active_task.cancel()
                to_await.append(active_task)

            task_key = (session_id, target_seat_id)
            for attr in ("_active_seat_tasks", "_queued_state_tasks"):
                tmap = getattr(runtime.engine, attr, None)
                if isinstance(tmap, dict) and task_key in tmap:
                    eng_task = tmap.pop(task_key, None)
                    if eng_task and not eng_task.done():
                        eng_task.cancel()
                        to_await.append(eng_task)

            if to_await:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*to_await, return_exceptions=True),
                        timeout=1.5,
                    )
                except Exception:
                    pass

            # Discard from pending coalesce queue so it won't fire in upcoming wave
            if session_id in runtime.engine._coalesce_queues:
                runtime.engine._coalesce_queues[session_id].discard(target_seat_id)

            # Kill active sandbox processes & stop seat preview server if running
            if hasattr(runtime.sandbox_runner, "kill_seat_processes"):
                try:
                    await runtime.sandbox_runner.kill_seat_processes(session_id, target_seat_id)
                except Exception as e:
                    logger.debug(f"kill_seat_processes error for {target_seat_id}: {e}")

            preview_handler = getattr(runtime.ipc_broker, "preview_handler", None)
            if preview_handler and hasattr(preview_handler, "stop"):
                try:
                    sig = inspect.signature(preview_handler.stop)
                    if "seat_id" in sig.parameters:
                        stop_res = preview_handler.stop(seat_id=target_seat_id)
                        if inspect.isawaitable(stop_res):
                            await stop_res
                except Exception as e:
                    logger.debug(f"preview_handler.stop error for {target_seat_id}: {e}")

            # 4. Unlink Unix socket and cancel pending firewall actions
            await runtime.ipc_broker.unregister_seat_socket(
                session_id=session_id, seat_id=target_seat_id
            )

            # 5. Reconcile CLOSING_WINDOW state to prevent deadlock when removing pending seat
            closing_state = getattr(runtime.engine, "_closing_states", {}).get(session_id)
            if closing_state is not None:
                closing_state.pending_seat_ids.discard(target_seat_id)
                closing_state.agreed_seat_ids.discard(target_seat_id)
                all_seats = await runtime.storage.list_seats(session_id=session_id)
                active_id_set = {
                    getattr(s, "id", "")
                    for s in all_seats
                    if getattr(s, "id", "")
                    and getattr(s, "status", "ACTIVE") != "REMOVED"
                    and not runtime.engine.is_seat_removed(session_id, getattr(s, "id", ""))
                }
                closing_state.pending_seat_ids.intersection_update(active_id_set)
                agreed_active = closing_state.agreed_seat_ids & active_id_set
                if (
                    len(active_id_set) > 0
                    and len(closing_state.pending_seat_ids) == 0
                    and len(agreed_active) >= len(active_id_set)
                ):
                    await runtime.engine._complete_handoff(session_id, closing_state)
                elif len(active_id_set) == 0:
                    runtime.engine._closing_states.pop(session_id, None)

            # 6. Post neutral SEAT_REMOVED room event
            reason_str = f" Reason: {reason}" if reason else ""
            payload = {
                "message": f"[ROOM] Seat '{target_seat_id}' was removed from the council.{reason_str}",
                "seat_id": target_seat_id,
                "reason": reason,
                "removed_at_seq_id": current_seq_id,
            }
            current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
            ev = await runtime.storage.log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="ROOM",
                event_type="SEAT_REMOVED",
                visibility="PUBLIC",
                target_seats=[],
                payload=payload,
            )

            self._broadcast_event(session_id, {
                "type": "SEAT_REMOVED",
                "session_id": session_id,
                "seq_id": getattr(ev, "seq_id", 0),
                "wave_id": getattr(ev, "wave_id", current_wave),
                "seat_id": target_seat_id,
                "reason": reason,
                "message": payload["message"],
                "removed_at_seq_id": current_seq_id,
                "payload": payload,
                "created_at": getattr(ev, "created_at", None),
            })

            logger.info(
                f"Council {session_id}: Hot-removed seat '{target_seat_id}' at seq_{current_seq_id}."
            )
            return {
                "status": "success",
                "seat_id": target_seat_id,
                "removed_at_seq_id": current_seq_id,
                "reason": reason,
            }

    # --------------------------------------------------------------------------
    # Observer Control & File Injection
    # --------------------------------------------------------------------------

    async def control_council(
        self, session_id: str, action: str, value: Any = None
    ) -> Dict[str, Any]:
        """Control-plane council administration: pause, resume, reopen, update_budget, fork."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        act = action.lower().strip()
        if act == "pause":
            success = await self.pause_council(session_id)
            return {"status": "PAUSED" if success else "ERROR", "session_id": session_id}

        elif act == "resume":
            success = await self.resume_council(session_id)
            return {"status": "RUNNING" if success else "ERROR", "session_id": session_id}

        elif act == "reopen":
            # Reopen council from AWAITING_REVIEW, COMPLETED, or PAUSED — guard against budget exhaustion
            cost_summary = await runtime.storage.get_cost_summary(session_id=session_id)
            spent = float(cost_summary.get("total_cost_usd", 0.0) or 0.0)
            budget_limit = runtime.metadata.get("budget_limit_usd")
            if budget_limit is not None and float(budget_limit) > 0.0 and spent >= float(budget_limit):
                await runtime.storage.update_session(session_id=session_id, status="BUDGET_PAUSED")
                runtime.metadata["status"] = "BUDGET_PAUSED"
                return {
                    "status": "BUDGET_PAUSED",
                    "session_id": session_id,
                    "reopen_note": value,
                    "reason": (
                        f"Cannot reopen as RUNNING because spend (${spent:.4f}) has reached "
                        f"budget limit (${float(budget_limit):.2f}). Increase budget first."
                    ),
                }
            await runtime.storage.update_session(session_id=session_id, status="RUNNING")
            runtime.metadata["status"] = "RUNNING"
            if value:
                note = str(value)
                await runtime.engine.broadcast_observer_post(
                    session_id, f"[COUNCIL REOPENED] Note: {note}"
                )
            await runtime.engine.start_session(session_id)
            return {"status": "RUNNING", "session_id": session_id, "reopen_note": value}

        elif act in ("update_budget", "budget"):
            try:
                new_budget = float(value)
            except (TypeError, ValueError) as exc:
                raise ValueError("Budget limit must be a valid finite number >= 0.") from exc
            if not math.isfinite(new_budget) or new_budget < 0.0:
                raise ValueError("Budget limit must be a finite number >= 0 (use 0 for unlimited).")
            await runtime.storage.update_session(
                session_id=session_id, budget_limit_usd=new_budget
            )
            runtime.metadata["budget_limit_usd"] = new_budget
            cost_summary = await runtime.storage.get_cost_summary(session_id=session_id)
            spent = float(cost_summary.get("total_cost_usd", 0.0))
            cur_status = await runtime.get_status()
            if cur_status == "BUDGET_PAUSED" and (new_budget <= 0.0 or new_budget > spent):
                await self.resume_council(session_id)
            return {
                "status": "success",
                "session_id": session_id,
                "budget_limit_usd": new_budget,
            }

        elif act == "fork":
            target_seq_id = 0
            new_sid = None
            new_title = None
            if isinstance(value, dict):
                target_seq_id = int(value.get("target_seq_id", 0))
                new_sid = value.get("new_session_id")
                new_title = value.get("title") or value.get("new_title")
            elif isinstance(value, (int, str)):
                target_seq_id = int(value)

            if new_sid is not None:
                new_sid = validate_safe_identifier(str(new_sid), "session_id")
                if new_sid in self.councils or (self.workspaces_dir / new_sid / "council.db").exists():
                    raise ValueError(f"Fork target session '{new_sid}' already exists.")

            async with runtime.roster_lock:
                wave_lock = runtime.engine._active_wave_locks.get(session_id)
                if wave_lock is not None:
                    async with wave_lock:
                        forked_sid = await runtime.storage.fork_session(
                            session_id=session_id,
                            target_seq_id=target_seq_id,
                            new_session_id=new_sid,
                            new_title=new_title,
                            base_workspace_dir=self.workspaces_dir,
                        )
                else:
                    forked_sid = await runtime.storage.fork_session(
                        session_id=session_id,
                        target_seq_id=target_seq_id,
                        new_session_id=new_sid,
                        new_title=new_title,
                        base_workspace_dir=self.workspaces_dir,
                    )

            # Re-initialize runtime for the forked council under manager lock
            async with self._lock:
                new_runtime = await self._recover_council_from_dir(
                    forked_sid, self.workspaces_dir / forked_sid
                )
                if new_runtime:
                    self.councils[forked_sid] = new_runtime

            return {
                "status": "success",
                "forked_session_id": forked_sid,
                "source_session_id": session_id,
                "target_seq_id": target_seq_id,
            }

        elif act == "step":
            count = 1
            if isinstance(value, dict):
                count = int(value.get("count", 1) or 1)
            elif value is not None:
                count = int(value)
            count = max(1, min(count, 10))
            ok = await self.step_council(session_id, count=count)
            return {
                "status": "success" if ok else "error",
                "session_id": session_id,
                "waves_executed": count,
            }

        elif act in ("set_thinking_level", "thinking"):
            target_seat = None
            raw_level = value
            if isinstance(value, dict):
                raw_level = value.get("thinking_level") or value.get("level")
                target_seat = value.get("seat_id")
            return await self.update_thinking_level(
                session_id=session_id,
                thinking_level=str(raw_level or "auto"),
                seat_id=target_seat,
            )

        elif act == "set_seat_model":
            if not isinstance(value, dict) or not value.get("seat_id"):
                raise ValueError("set_seat_model requires value={'seat_id': ..., 'model_id': ...}.")
            target_seat_id = validate_safe_identifier(str(value["seat_id"]), "seat_id")
            async with runtime.roster_lock:
                seat = await runtime.storage.get_seat(target_seat_id, session_id=session_id)
                if not seat or getattr(seat, "status", "ACTIVE") != "ACTIVE":
                    raise ValueError(f"Active seat '{target_seat_id}' not found in council '{session_id}'.")
                new_provider = str(value.get("provider") or seat.provider).strip()
                new_model = str(value.get("model_id") or seat.model_id).strip()
                cfg = dict(seat.config or {}) if hasattr(seat, "config") and isinstance(seat.config, dict) else {}
                if not cfg and getattr(seat, "config_json", None):
                    try:
                        cfg = json.loads(seat.config_json)
                    except Exception:
                        cfg = {}
                if "thinking_level" in value and value["thinking_level"] is not None:
                    cfg["thinking_level"] = normalize_thinking_level(value["thinking_level"])
                await runtime.storage.upsert_seat(SeatRecord(
                    id=seat.id,
                    session_id=session_id,
                    display_name=seat.display_name,
                    provider=new_provider,
                    model_id=new_model,
                    role_brief=seat.role_brief,
                    state=seat.state,
                    status=seat.status,
                    joined_at_seq_id=seat.joined_at_seq_id,
                    config_json=json.dumps(cfg),
                    onboarding_mode=getattr(seat, "onboarding_mode", "full_public"),
                ))
            self._broadcast_event(session_id, {
                "type": "SEAT_UPDATED",
                "session_id": session_id,
                "seat_id": target_seat_id,
                "provider": new_provider,
                "model_id": new_model,
                "config": cfg,
            })
            return {
                "status": "success",
                "session_id": session_id,
                "seat_id": target_seat_id,
                "provider": new_provider,
                "model_id": new_model,
                "thinking_level": cfg.get("thinking_level", "auto"),
            }

        elif act == "resolve_firewall":
            if not isinstance(value, dict) or "decision" not in value:
                raise ValueError("resolve_firewall requires value={'request_id' or 'call_id': ..., 'decision': 'APPROVED'|'REJECTED', 'note': ...}.")
            decision = str(value.get("decision", "")).strip().upper()
            if decision not in ("APPROVED", "REJECTED"):
                raise ValueError("Firewall decision must be APPROVED or REJECTED.")
            note = str(value.get("note") or value.get("reason") or "Resolved by Coordinator")
            req_id = str(value.get("request_id") or "")
            call_id = value.get("call_id")
            fw = getattr(runtime.ipc_broker, "firewall", None)
            resolved = False
            if fw:
                if req_id and req_id in fw.pending_futures:
                    resolved = fw.approve_action(req_id, note) if decision == "APPROVED" else fw.reject_action(req_id, note)
                elif call_id is not None:
                    for p_id, p_info in list(fw.pending_actions.items()):
                        if str(p_info.get("data", {}).get("audit_id") or "") == str(call_id) or str(p_id) == str(call_id):
                            resolved = fw.approve_action(p_id, note) if decision == "APPROVED" else fw.reject_action(p_id, note)
                            req_id = p_id
                            break
                elif fw.pending_actions:
                    first_id = next(iter(fw.pending_actions.keys()))
                    resolved = fw.approve_action(first_id, note) if decision == "APPROVED" else fw.reject_action(first_id, note)
                    req_id = first_id
            if call_id is not None and hasattr(runtime.ipc_broker, "update_audit_decision"):
                try:
                    await asyncio.to_thread(
                        runtime.ipc_broker.update_audit_decision,
                        int(call_id),
                        decision,
                        0,
                    )
                except Exception as exc:
                    logger.warning(f"Failed updating audit decision for call_id={call_id}: {exc}")
            self._broadcast_event(session_id, {
                "type": "FIREWALL_RESOLVED",
                "session_id": session_id,
                "call_id": call_id,
                "request_id": req_id,
                "decision": decision,
                "reason": note,
            })
            return {
                "status": "success" if resolved or call_id is not None else "not_found",
                "session_id": session_id,
                "request_id": req_id,
                "call_id": call_id,
                "decision": decision,
                "resolved_in_memory": resolved,
            }

        elif act in ("update_config", "set_tool_steps"):
            updates = dict(value) if isinstance(value, dict) else {"max_tool_steps_per_turn": value}
            return await self.update_session_config(session_id=session_id, updates=updates)

        elif act == "update_objective":
            obj_val = value.get("objective") if isinstance(value, dict) else value
            if not obj_val or not str(obj_val).strip():
                raise ValueError("update_objective requires a non-empty objective string.")
            wake = bool(value.get("wake", False)) if isinstance(value, dict) else False
            res = await self.update_session_config(
                session_id=session_id,
                updates={"objective": str(obj_val).strip()},
            )
            if wake:
                await self.wake_seats(session_id=session_id, seat_ids=None)
            return res

        elif act in ("rename_council", "update_title"):
            title_val = value.get("title") if isinstance(value, dict) else value
            if not title_val or not str(title_val).strip():
                raise ValueError("rename_council requires a non-empty title string.")
            return await self.update_session_config(
                session_id=session_id,
                updates={"title": str(title_val).strip()},
            )

        elif act == "update_seat":
            if not isinstance(value, dict) or not value.get("seat_id"):
                raise ValueError(
                    "update_seat requires value={'seat_id': ..., and optional 'display_name', 'role_brief', 'provider', 'model_id', 'thinking_level', 'config', 'wake'}."
                )
            return await self.update_seat(
                session_id=session_id,
                seat_id=str(value["seat_id"]),
                updates=value,
            )

        elif act == "wake_seats":
            seat_ids: Optional[List[str]] = None
            if isinstance(value, dict):
                raw_ids = value.get("seat_ids") or value.get("seats")
                if isinstance(raw_ids, list):
                    seat_ids = [str(s) for s in raw_ids]
                elif isinstance(value.get("seat_id"), str) and value["seat_id"].lower() not in ("all", "*"):
                    seat_ids = [value["seat_id"]]
            elif isinstance(value, list):
                seat_ids = [str(s) for s in value]
            elif isinstance(value, str) and value.strip() and value.strip().lower() not in ("all", "*"):
                seat_ids = [s.strip() for s in value.split(",") if s.strip()]
            return await self.wake_seats(session_id=session_id, seat_ids=seat_ids)

        elif act == "cancel_closing_window":
            reason = str(value.get("reason", "") if isinstance(value, dict) else (value or "")).strip()
            return await runtime.engine.cancel_closing_window(session_id=session_id, reason=reason)

        elif act == "delete_shared_file":
            fname = value.get("filename") if isinstance(value, dict) else value
            if not fname or not str(fname).strip():
                raise ValueError("delete_shared_file requires a filename inside /shared/.")
            return await self.delete_shared_file(session_id=session_id, filename=str(fname))

        elif act == "rename_shared_file":
            if not isinstance(value, dict) or not (value.get("src") or value.get("source")) or not (value.get("dst") or value.get("destination")):
                raise ValueError("rename_shared_file requires value={'src': ..., 'dst': ...}.")
            src_name = str(value.get("src") or value.get("source"))
            dst_name = str(value.get("dst") or value.get("destination"))
            return await self.rename_shared_file(session_id=session_id, src=src_name, dst=dst_name)

        elif act == "git_revert":
            commit_sha = value.get("commit_sha") if isinstance(value, dict) else value
            if not commit_sha or not str(commit_sha).strip():
                raise ValueError("git_revert requires a commit_sha string.")
            return await self.revert_shared_commit(session_id=session_id, commit_sha=str(commit_sha).strip())

        elif act == "run_check":
            cmd_val = value.get("cmd") or value.get("command") if isinstance(value, dict) else value
            if not cmd_val or not str(cmd_val).strip():
                raise ValueError("run_check requires value={'cmd': '...'} or a command string.")
            timeout_val = float(value.get("timeout_sec", 30.0)) if isinstance(value, dict) and value.get("timeout_sec") is not None else 30.0
            return await self.run_workspace_check(session_id=session_id, cmd=str(cmd_val), timeout_sec=timeout_val)

        elif act == "install_package":
            if isinstance(value, dict):
                pkgs = value.get("packages") or value.get("package") or value.get("specs")
                allow_src = bool(value.get("allow_source_build", False))
                req_fw = bool(value.get("require_firewall", allow_src)) or allow_src
                w_seats = value.get("wake_seats") or ([value["wake_seat"]] if value.get("wake_seat") else None)
            else:
                pkgs = value
                req_fw = False
                allow_src = False
                w_seats = None
            if not pkgs:
                raise ValueError("install_package requires package name(s) in value (e.g. 'networkx' or {'packages': ['networkx'], 'require_firewall': false}).")
            pkg_list = [str(p).strip() for p in pkgs] if isinstance(pkgs, list) else [p.strip() for p in str(pkgs).split(",") if p.strip()]
            return await self.install_session_package(
                session_id=session_id,
                packages=pkg_list,
                require_firewall=req_fw,
                allow_source_build=allow_src,
                wake_seats=w_seats,
            )

        elif act == "verification_freeze":
            if isinstance(value, dict):
                enabled = bool(value.get("enabled", True))
                a_paths = value.get("allowed_paths")
                a_seats = value.get("allowed_seats")
                reason = str(value.get("reason") or "")
            else:
                enabled = bool(value) if value is not None else True
                a_paths = None
                a_seats = None
                reason = ""
            return await self.set_verification_freeze(
                session_id=session_id,
                enabled=enabled,
                allowed_paths=a_paths,
                allowed_seats=a_seats,
                reason=reason,
            )

        else:
            raise ValueError(
                f"Unknown control action: '{action}'. Allowed: pause, resume, step, reopen, update_budget, fork, "
                "set_thinking_level, set_seat_model, resolve_firewall, update_config, update_objective, "
                "rename_council, update_seat, wake_seats, cancel_closing_window, delete_shared_file, "
                "rename_shared_file, git_revert, run_check, install_package, verification_freeze."
            )

    async def update_session_config(
        self,
        session_id: str,
        updates: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Update mutable runtime session settings (config, objective, title, auto_close_on_handoff)."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")
        sess = await runtime.storage.get_session(session_id)
        raw_cfg = getattr(sess, "config", None) or getattr(sess, "config_json", {}) if sess else {}
        if isinstance(raw_cfg, str):
            try:
                raw_cfg = json.loads(raw_cfg)
            except Exception:
                raw_cfg = {}
        sess_cfg = dict(raw_cfg) if isinstance(raw_cfg, dict) else {}

        new_title: Optional[str] = None
        new_objective: Optional[str] = None
        new_auto_close: Optional[bool] = None

        if "max_tool_steps_per_turn" in updates and updates["max_tool_steps_per_turn"] is not None:
            try:
                steps_val = max(4, min(64, int(updates["max_tool_steps_per_turn"])))
            except (TypeError, ValueError) as exc:
                raise ValueError("max_tool_steps_per_turn must be an integer between 4 and 64.") from exc
            sess_cfg["max_tool_steps_per_turn"] = steps_val
            runtime.engine.max_tool_steps_per_turn = steps_val

        if "thinking_level" in updates and updates["thinking_level"] is not None:
            normalized_thinking = normalize_thinking_level(updates["thinking_level"])
            sess_cfg["thinking_level"] = normalized_thinking
        else:
            normalized_thinking = None

        if "objective" in updates and updates["objective"] is not None:
            candidate_obj = str(updates["objective"]).strip()
            if not candidate_obj:
                raise ValueError("objective cannot be empty.")
            from orchestrator.coordinator import SovereigntyLinter
            valid_obj, issues = SovereigntyLinter.lint(candidate_obj)
            if not valid_obj:
                issue_msg = "\n".join(f"- {i}" for i in issues)
                raise ValueError(f"Sovereignty violation in updated objective:\n{issue_msg}")
            new_objective = candidate_obj
            runtime.metadata["objective"] = new_objective

        if "title" in updates and updates["title"] is not None:
            candidate_title = str(updates["title"]).strip()
            if not candidate_title:
                raise ValueError("title cannot be empty.")
            new_title = candidate_title
            runtime.metadata["title"] = new_title
            runtime.metadata["name"] = new_title

        if "auto_close_on_handoff" in updates and updates["auto_close_on_handoff"] is not None:
            new_auto_close = bool(updates["auto_close_on_handoff"])
            runtime.metadata["auto_close_on_handoff"] = new_auto_close

        clear_cycle_caps = bool(updates.get("clear_cycle_caps", False))
        new_lifecycle_mode: Optional[str] = None
        new_max_waves: Optional[int] = None
        new_max_waves_per_cycle: Optional[int] = None
        new_cycle_budget: Optional[float] = None
        if clear_cycle_caps or any(k in updates for k in ("lifecycle_mode", "max_waves", "max_waves_per_cycle", "cycle_budget_usd")):
            raw_mode = updates.get("lifecycle_mode")
            if "lifecycle_mode" in updates and raw_mode is not None and not str(raw_mode).strip():
                raise ValueError("lifecycle_mode cannot be empty or whitespace.")
            eff_mode = raw_mode if "lifecycle_mode" in updates and raw_mode is not None else getattr(sess, "lifecycle_mode", None)
            eff_mw = updates["max_waves"] if updates.get("max_waves") is not None else (None if clear_cycle_caps else getattr(sess, "max_waves", None))
            eff_mwc = updates["max_waves_per_cycle"] if updates.get("max_waves_per_cycle") is not None else (None if clear_cycle_caps else getattr(sess, "max_waves_per_cycle", None))
            eff_cb = updates["cycle_budget_usd"] if updates.get("cycle_budget_usd") is not None else (None if clear_cycle_caps else getattr(sess, "cycle_budget_usd", None))
            lc = validate_lifecycle_config(
                eff_mode,
                max_waves=eff_mw,
                max_waves_per_cycle=eff_mwc,
                cycle_budget_usd=eff_cb,
                require_mode=False,
            )
            new_lifecycle_mode = lc["lifecycle_mode"] if "lifecycle_mode" in updates and raw_mode is not None else None
            new_max_waves = lc["max_waves"] if updates.get("max_waves") is not None else None
            new_max_waves_per_cycle = lc["max_waves_per_cycle"] if updates.get("max_waves_per_cycle") is not None else None
            new_cycle_budget = lc["cycle_budget_usd"] if updates.get("cycle_budget_usd") is not None else None

        if "verification_freeze" in updates and updates["verification_freeze"] is not None:
            vf = updates["verification_freeze"]
            vf_dict = dict(vf) if isinstance(vf, dict) else {"enabled": bool(vf)}
            sess_cfg["verification_freeze"] = {
                "enabled": bool(vf_dict.get("enabled", False)),
                "allowed_paths": list(vf_dict.get("allowed_paths") or []),
                "allowed_seats": list(vf_dict.get("allowed_seats") or []),
                "reason": str(vf_dict.get("reason") or ""),
            }
            freeze_file = runtime.workspace_dir / ".verification_freeze.json"
            if sess_cfg["verification_freeze"]["enabled"]:
                freeze_file.write_text(json.dumps(sess_cfg["verification_freeze"], indent=2), encoding="utf-8")
            elif freeze_file.exists():
                freeze_file.unlink()

        updated_sess = await runtime.storage.update_session(
            session_id=session_id,
            title=new_title,
            objective=new_objective,
            config=sess_cfg,
            auto_close_on_handoff=new_auto_close,
            lifecycle_mode=new_lifecycle_mode,
            max_waves=new_max_waves,
            max_waves_per_cycle=new_max_waves_per_cycle,
            cycle_budget_usd=new_cycle_budget,
            clear_cycle_caps=clear_cycle_caps,
        )
        runtime.metadata["config"] = sess_cfg
        if hasattr(runtime.ipc_broker, "update_session_config"):
            runtime.ipc_broker.update_session_config(sess_cfg)

        synced_seats: List[Tuple[str, Dict[str, Any]]] = []
        if normalized_thinking is not None:
            # Keep seat-level thinking overrides in sync, matching update_thinking_level()
            async with runtime.roster_lock:
                seats = await runtime.storage.list_seats(session_id=session_id)
                for s in seats:
                    if getattr(s, "status", "ACTIVE") != "ACTIVE":
                        continue
                    scfg = {}
                    if getattr(s, "config_json", None):
                        try:
                            scfg = json.loads(s.config_json)
                        except Exception:
                            scfg = {}
                    if not isinstance(scfg, dict):
                        scfg = {}
                    if "thinking_level" in scfg:
                        scfg["thinking_level"] = normalized_thinking
                        await runtime.storage.upsert_seat(SeatRecord(
                            id=s.id,
                            session_id=session_id,
                            display_name=s.display_name,
                            provider=s.provider,
                            model_id=s.model_id,
                            role_brief=s.role_brief,
                            state=s.state,
                            status=s.status,
                            joined_at_seq_id=s.joined_at_seq_id,
                            config_json=json.dumps(scfg),
                            onboarding_mode=getattr(s, "onboarding_mode", "full_public"),
                        ))
                        synced_seats.append((s.id, dict(scfg)))
            for s_id, scfg in synced_seats:
                self._broadcast_event(session_id, {
                    "type": "SEAT_UPDATED",
                    "session_id": session_id,
                    "seat_id": s_id,
                    "thinking_level": normalized_thinking,
                    "config": scfg,
                })

        if new_objective is not None:
            current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
            note_msg = f"[OBSERVER] Council objective updated: {new_objective}"
            await runtime.storage.log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="OBSERVER",
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                target_seats=[],
                payload={"message": note_msg, "action": "update_objective"},
            )

        fresh_sess = updated_sess or await runtime.storage.get_session(session_id)
        eff_title = getattr(fresh_sess, "title", None) if fresh_sess else (new_title if new_title is not None else runtime.name)
        eff_obj = getattr(fresh_sess, "objective", None) if fresh_sess else (new_objective if new_objective is not None else runtime.objective)
        eff_auto_close = bool(getattr(fresh_sess, "auto_close_on_handoff", False)) if fresh_sess else bool(new_auto_close if new_auto_close is not None else False)
        eff_lm = getattr(fresh_sess, "lifecycle_mode", None) if fresh_sess else new_lifecycle_mode
        eff_mw = getattr(fresh_sess, "max_waves", None) if fresh_sess else new_max_waves
        eff_mwc = getattr(fresh_sess, "max_waves_per_cycle", None) if fresh_sess else new_max_waves_per_cycle
        eff_cb = getattr(fresh_sess, "cycle_budget_usd", None) if fresh_sess else new_cycle_budget
        self._broadcast_event(session_id, {
            "type": "SESSION_CONFIG_UPDATED",
            "session_id": session_id,
            "thinking_level": sess_cfg.get("thinking_level", "auto"),
            "max_tool_steps_per_turn": sess_cfg.get("max_tool_steps_per_turn", runtime.engine.max_tool_steps_per_turn),
            "title": eff_title,
            "objective": eff_obj,
            "auto_close_on_handoff": eff_auto_close,
            "lifecycle_mode": eff_lm,
            "max_waves": eff_mw,
            "max_waves_per_cycle": eff_mwc,
            "cycle_budget_usd": eff_cb,
            "config": sess_cfg,
        })
        return {
            "status": "success",
            "session_id": session_id,
            "title": eff_title,
            "objective": eff_obj,
            "lifecycle_mode": eff_lm,
            "max_waves": eff_mw,
            "max_waves_per_cycle": eff_mwc,
            "cycle_budget_usd": eff_cb,
            "auto_close_on_handoff": eff_auto_close,
            "config": sess_cfg,
        }

    async def update_thinking_level(
        self,
        session_id: str,
        thinking_level: str,
        seat_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Update default council thinking_level or a specific seat's thinking_level cleanly."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        normalized = normalize_thinking_level(thinking_level)
        if seat_id:
            clean_seat = validate_safe_identifier(seat_id, "seat_id")
            async with runtime.roster_lock:
                seat = await runtime.storage.get_seat(clean_seat, session_id=session_id)
                if not seat or getattr(seat, "status", "ACTIVE") != "ACTIVE":
                    raise ValueError(f"Active seat '{clean_seat}' not found in council '{session_id}'.")
                cfg = {}
                if getattr(seat, "config_json", None):
                    try:
                        cfg = json.loads(seat.config_json)
                    except Exception:
                        cfg = {}
                if not isinstance(cfg, dict):
                    cfg = {}
                cfg["thinking_level"] = normalized
                await runtime.storage.upsert_seat(SeatRecord(
                    id=seat.id,
                    session_id=session_id,
                    display_name=seat.display_name,
                    provider=seat.provider,
                    model_id=seat.model_id,
                    role_brief=seat.role_brief,
                    state=seat.state,
                    status=seat.status,
                    joined_at_seq_id=seat.joined_at_seq_id,
                    config_json=json.dumps(cfg),
                    onboarding_mode=getattr(seat, "onboarding_mode", "full_public"),
                ))
            self._broadcast_event(session_id, {
                "type": "SEAT_UPDATED",
                "session_id": session_id,
                "seat_id": clean_seat,
                "thinking_level": normalized,
                "config": cfg,
            })
            return {
                "status": "success",
                "session_id": session_id,
                "seat_id": clean_seat,
                "thinking_level": normalized,
            }

        # Session-wide update (+ sync active seat configs that set thinking_level earlier or inherit cleanly)
        sess = await runtime.storage.get_session(session_id)
        raw_cfg = getattr(sess, "config", None) or getattr(sess, "config_json", {}) if sess else {}
        if isinstance(raw_cfg, str):
            try:
                raw_cfg = json.loads(raw_cfg)
            except Exception:
                raw_cfg = {}
        sess_cfg = dict(raw_cfg) if isinstance(raw_cfg, dict) else {}
        sess_cfg["thinking_level"] = normalized
        await runtime.storage.update_session(session_id=session_id, config=sess_cfg)
        runtime.metadata["config"] = sess_cfg
        if hasattr(runtime.ipc_broker, "update_session_config"):
            runtime.ipc_broker.update_session_config(sess_cfg)

        # Reset any seat-specific overrides back to inherit cleanly OR update if requested
        synced_seats: List[Tuple[str, Dict[str, Any]]] = []
        async with runtime.roster_lock:
            seats = await runtime.storage.list_seats(session_id=session_id)
            for s in seats:
                if getattr(s, "status", "ACTIVE") != "ACTIVE":
                    continue
                scfg = {}
                if getattr(s, "config_json", None):
                    try:
                        scfg = json.loads(s.config_json)
                    except Exception:
                        scfg = {}
                if not isinstance(scfg, dict):
                    scfg = {}
                if "thinking_level" in scfg:
                    scfg["thinking_level"] = normalized
                    await runtime.storage.upsert_seat(SeatRecord(
                        id=s.id,
                        session_id=session_id,
                        display_name=s.display_name,
                        provider=s.provider,
                        model_id=s.model_id,
                        role_brief=s.role_brief,
                        state=s.state,
                        status=s.status,
                        joined_at_seq_id=s.joined_at_seq_id,
                        config_json=json.dumps(scfg),
                        onboarding_mode=getattr(s, "onboarding_mode", "full_public"),
                    ))
                    synced_seats.append((s.id, dict(scfg)))

        for s_id, scfg in synced_seats:
            self._broadcast_event(session_id, {
                "type": "SEAT_UPDATED",
                "session_id": session_id,
                "seat_id": s_id,
                "thinking_level": normalized,
                "config": scfg,
            })

        self._broadcast_event(session_id, {
            "type": "SESSION_CONFIG_UPDATED",
            "session_id": session_id,
            "thinking_level": normalized,
            "config": sess_cfg,
        })
        return {
            "status": "success",
            "session_id": session_id,
            "thinking_level": normalized,
        }

    async def _commit_or_exclude_shared_file(
        self,
        runtime: CouncilRuntime,
        safe_rel_str: str,
        size_bytes: int,
        commit_to_git: bool,
        message: str,
    ) -> Tuple[Optional[str], bool]:
        """Commit a single file path as OBSERVER_DATA when <= 5 MB, else add to .git/info/exclude."""
        should_commit = bool(commit_to_git and size_bytes <= GIT_AUTO_COMMIT_MAX_BYTES)
        if not should_commit:
            def _exclude() -> None:
                with runtime.git_ledger._lock:
                    _append_git_info_exclude(runtime.shared_dir, safe_rel_str)
            await asyncio.to_thread(_exclude)
            return None, False

        def _commit_one() -> Optional[str]:
            ledger = runtime.git_ledger
            with ledger._lock:
                ledger.auto_init()
                ledger._run_git(["add", "--", safe_rel_str], check=True)
                staged = ledger._run_git(["diff", "--cached", "--name-only"], check=False)
                if not staged.stdout.strip():
                    return ledger.get_head_commit()
                author_name, author_email = ledger._sanitize_author_identity("OBSERVER_DATA")
                author = f"{author_name} <{author_email}>"
                env_override = {
                    "GIT_AUTHOR_NAME": author_name,
                    "GIT_AUTHOR_EMAIL": author_email,
                    "GIT_COMMITTER_NAME": author_name,
                    "GIT_COMMITTER_EMAIL": author_email,
                }
                ledger._run_git(["commit", "-m", message, f"--author={author}"], extra_env=env_override)
                return ledger.get_head_commit()

        commit_sha = await asyncio.to_thread(_commit_one)
        return commit_sha, True

    async def _log_and_broadcast_file_drop(
        self,
        runtime: CouncilRuntime,
        session_id: str,
        safe_rel_str: str,
        size_bytes: int,
        sha256_hex: str,
        commit_sha: Optional[str],
        git_committed: bool,
        message: Optional[str] = None,
    ) -> Dict[str, Any]:
        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        sandbox_path = f"/workspace/shared/{safe_rel_str.lstrip('/')}"
        display_msg = message or (
            f"[OBSERVER] Uploaded file: `{sandbox_path}`"
            + ("" if git_committed else " (stored on disk; >5 MB Git cutoff)")
        )
        drop_payload = {
            "message": display_msg,
            "filename": safe_rel_str,
            "sandbox_path": sandbox_path,
            "size_bytes": size_bytes,
            "sha256": sha256_hex,
            "commit_sha": commit_sha,
            "git_committed": git_committed,
        }
        ev = await runtime.storage.log_event(
            session_id=session_id,
            wave_id=current_wave,
            seat_id="OBSERVER_DATA",
            event_type="OBSERVER_FILE_DROP",
            visibility="PUBLIC",
            target_seats=[],
            payload=drop_payload,
            git_commit_sha=commit_sha,
        )
        self._broadcast_event(session_id, {
            "type": "OBSERVER_FILE_DROP",
            "session_id": session_id,
            "seq_id": getattr(ev, "seq_id", 0),
            "wave_id": getattr(ev, "wave_id", current_wave),
            "seat_id": "OBSERVER_DATA",
            "filename": safe_rel_str,
            "sandbox_path": sandbox_path,
            "size_bytes": size_bytes,
            "sha256": sha256_hex,
            "commit_sha": commit_sha,
            "git_committed": git_committed,
            "payload": drop_payload,
            "created_at": getattr(ev, "created_at", None),
        })
        return {
            "status": "success",
            "session_id": session_id,
            "filename": safe_rel_str,
            "sandbox_path": sandbox_path,
            "size_bytes": size_bytes,
            "sha256": sha256_hex,
            "commit_sha": commit_sha,
            "git_committed": git_committed,
            "seq_id": getattr(ev, "seq_id", 0),
        }

    def _pick_upload_dest(
        self,
        runtime: CouncilRuntime,
        raw_filename: str,
        overwrite: bool = False,
    ) -> Tuple[Path, str]:
        """Resolve a safe upload destination inside /shared/uploads/, auto-suffixing collisions."""
        clean_name = sanitize_upload_filename(raw_filename)
        shared_root = runtime.shared_dir.resolve()
        uploads_dir = runtime.shared_dir / "uploads"
        if uploads_dir.is_symlink():
            raise ValueError("Refusing to write into symlinked uploads directory.")
        uploads_dir.mkdir(parents=True, exist_ok=True)
        uploads_resolved = uploads_dir.resolve()
        try:
            uploads_resolved.relative_to(shared_root)
        except ValueError:
            raise ValueError("Uploads directory escapes /shared/.")

        candidate_name = clean_name
        dest_path = uploads_resolved / candidate_name
        if not overwrite:
            p = Path(clean_name)
            stem, suffix = p.stem or "upload", p.suffix
            idx = 2
            while dest_path.exists() or dest_path.is_symlink():
                if idx > 1000:
                    candidate_name = f"{stem}-{uuid.uuid4().hex[:8]}{suffix}"
                    dest_path = uploads_resolved / candidate_name
                    break
                candidate_name = f"{stem}-{idx}{suffix}"
                dest_path = uploads_resolved / candidate_name
                idx += 1
        elif dest_path.is_symlink():
            raise ValueError("Refusing to overwrite symlink in /shared/uploads/.")

        safe_rel = f"uploads/{candidate_name}"
        return dest_path, safe_rel

    async def save_uploaded_file_from_temp(
        self,
        session_id: str,
        raw_filename: str,
        temp_path: Path,
        size_bytes: int,
        sha256_hex: str,
        overwrite: bool = False,
    ) -> Dict[str, Any]:
        """Atomically move a streamed temp upload into /shared/uploads/ with Git cutoff + event log."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        dest_path, safe_rel_str = self._pick_upload_dest(runtime, raw_filename, overwrite=overwrite)
        if dest_path.is_symlink():
            raise ValueError("Refusing to overwrite symlink.")

        def _move() -> None:
            os.replace(str(temp_path), str(dest_path))

        await asyncio.to_thread(_move)
        commit_sha, git_committed = await self._commit_or_exclude_shared_file(
            runtime=runtime,
            safe_rel_str=safe_rel_str,
            size_bytes=size_bytes,
            commit_to_git=True,
            message=f"Observer uploaded file: {safe_rel_str}",
        )
        return await self._log_and_broadcast_file_drop(
            runtime=runtime,
            session_id=session_id,
            safe_rel_str=safe_rel_str,
            size_bytes=size_bytes,
            sha256_hex=sha256_hex,
            commit_sha=commit_sha,
            git_committed=git_committed,
        )

    async def drop_data_file(
        self,
        session_id: str,
        filename: str,
        content: Union[str, bytes],
        commit_to_git: bool = True,
    ) -> Dict[str, Any]:
        """Atomically write a data file into /shared/ with OBSERVER_DATA Git commit (<= 5 MB)."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        # Path traversal & .git guard (shared single source of truth)
        dest_path, safe_rel_str = self._resolve_shared_path(runtime, filename)
        if dest_path.is_symlink():
            raise ValueError("Refusing to overwrite symlink in /shared/.")
        raw_bytes = content if isinstance(content, bytes) else str(content).encode("utf-8")
        size_bytes = len(raw_bytes)
        sha256_hex = hashlib.sha256(raw_bytes).hexdigest()

        def _write_atomic() -> None:
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(prefix=".drop_", dir=str(dest_path.parent))
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(raw_bytes)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_name, str(dest_path))
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise

        await asyncio.to_thread(_write_atomic)
        commit_sha, git_committed = await self._commit_or_exclude_shared_file(
            runtime=runtime,
            safe_rel_str=safe_rel_str,
            size_bytes=size_bytes,
            commit_to_git=commit_to_git,
            message=f"Observer data dropped: {safe_rel_str}",
        )
        return await self._log_and_broadcast_file_drop(
            runtime=runtime,
            session_id=session_id,
            safe_rel_str=safe_rel_str,
            size_bytes=size_bytes,
            sha256_hex=sha256_hex,
            commit_sha=commit_sha,
            git_committed=git_committed,
            message=f"[OBSERVER] Data file dropped: {filename}",
        )

    def _resolve_shared_path(self, runtime: CouncilRuntime, filename: str) -> Tuple[Path, str]:
        """Resolve a user-supplied filename strictly inside runtime.shared_dir (forbids .git & root)."""
        clean_name = str(filename or "").strip().lstrip("/")
        if clean_name.startswith("shared/"):
            clean_name = clean_name[len("shared/"):]
        if not clean_name:
            raise ValueError("Filename inside /shared/ cannot be empty.")
        shared_root = runtime.shared_dir.resolve()
        dest_path = (shared_root / clean_name).resolve()
        try:
            rel = dest_path.relative_to(shared_root)
        except ValueError as exc:
            raise ValueError(f"Security violation: path '{filename}' escapes /shared/ directory.") from exc
        if ".git" in rel.parts or rel.as_posix() in ("", "."):
            raise ValueError(f"Forbidden path inside /shared/: '{filename}'.")
        return dest_path, rel.as_posix()

    async def update_seat(
        self,
        session_id: str,
        seat_id: str,
        updates: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Update an existing active seat's brief, name, provider/model, or config in-place."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        clean_seat = validate_safe_identifier(str(seat_id), "seat_id")
        role_brief_changed = False
        async with runtime.roster_lock:
            seat = await runtime.storage.get_seat(clean_seat, session_id=session_id)
            if not seat or getattr(seat, "status", "ACTIVE") != "ACTIVE":
                raise ValueError(f"Active seat '{clean_seat}' not found in council '{session_id}'.")

            new_display = str(updates.get("display_name") or seat.display_name).strip()
            new_provider = str(updates.get("provider") or seat.provider).strip()
            new_model = str(updates.get("model_id") or seat.model_id).strip()
            new_brief = seat.role_brief

            if "role_brief" in updates and updates["role_brief"] is not None:
                candidate_brief = str(updates["role_brief"]).strip()
                if not candidate_brief:
                    raise ValueError("role_brief cannot be empty.")
                from orchestrator.coordinator import SovereigntyLinter
                valid_brief, issues = SovereigntyLinter.lint(candidate_brief)
                if not valid_brief:
                    issue_msg = "\n".join(f"- {i}" for i in issues)
                    raise ValueError(
                        f"Sovereignty violation in updated role_brief for seat '{new_display}':\n{issue_msg}"
                    )
                role_brief_changed = candidate_brief != seat.role_brief
                new_brief = candidate_brief

            scfg: Dict[str, Any] = {}
            if getattr(seat, "config_json", None):
                try:
                    scfg = json.loads(seat.config_json)
                except Exception:
                    scfg = {}
            if not isinstance(scfg, dict):
                scfg = {}
            if isinstance(updates.get("config"), dict):
                scfg.update(updates["config"])
            for k in ("temperature", "max_tokens", "reasoning_effort"):
                if k in updates and updates[k] is not None:
                    scfg[k] = updates[k]
            if "thinking_level" in updates and updates["thinking_level"] is not None:
                scfg["thinking_level"] = normalize_thinking_level(updates["thinking_level"])
            elif "thinking_level" in scfg and scfg["thinking_level"] is not None:
                scfg["thinking_level"] = normalize_thinking_level(scfg["thinking_level"])

            await runtime.storage.upsert_seat(SeatRecord(
                id=seat.id,
                session_id=session_id,
                display_name=new_display,
                provider=new_provider,
                model_id=new_model,
                role_brief=new_brief,
                state=seat.state,
                status=seat.status,
                joined_at_seq_id=seat.joined_at_seq_id,
                config_json=json.dumps(scfg),
                onboarding_mode=getattr(seat, "onboarding_mode", "full_public"),
            ))

        if role_brief_changed:
            current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
            await runtime.storage.log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="OBSERVER",
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                target_seats=[],
                payload={
                    "message": f"[OBSERVER] Updated epistemic lens for seat '{new_display}' ({clean_seat}).",
                    "seat_id": clean_seat,
                    "action": "update_seat",
                },
            )

        self._broadcast_event(session_id, {
            "type": "SEAT_UPDATED",
            "session_id": session_id,
            "seat_id": clean_seat,
            "display_name": new_display,
            "provider": new_provider,
            "model_id": new_model,
            "role_brief": new_brief,
            "thinking_level": scfg.get("thinking_level", "auto"),
            "config": scfg,
        })

        should_wake = bool(updates.get("wake", False))
        if should_wake:
            runtime.engine.queue_seat_wake(session_id, [clean_seat])

        return {
            "status": "success",
            "session_id": session_id,
            "seat_id": clean_seat,
            "display_name": new_display,
            "provider": new_provider,
            "model_id": new_model,
            "role_brief": new_brief,
            "thinking_level": scfg.get("thinking_level", "auto"),
            "config": scfg,
            "woken": should_wake,
        }

    async def wake_seats(
        self,
        session_id: str,
        seat_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Silently queue wakeups for specific active seats (or all active seats)."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        seats = await runtime.storage.list_seats(session_id=session_id)
        active_ids = [s.id for s in seats if getattr(s, "status", "ACTIVE") == "ACTIVE"]
        if not seat_ids:
            targets = active_ids
            skipped: List[str] = []
        else:
            active_set = set(active_ids)
            targets = []
            skipped = []
            for raw in seat_ids:
                cid = str(raw).strip().lstrip("@")
                if cid in active_set and not runtime.engine.is_seat_removed(session_id, cid):
                    if cid not in targets:
                        targets.append(cid)
                else:
                    skipped.append(cid)

        if targets:
            runtime.engine.queue_seat_wake(session_id, targets)
        return {
            "status": "success",
            "session_id": session_id,
            "woken_seats": targets,
            "skipped_seats": skipped,
        }

    async def generate_handoff_now(
        self,
        session_id: str,
        *,
        mark_awaiting_review: bool = False,
        reason: str = "observer_requested",
    ) -> Dict[str, Any]:
        """Generate a read-only Executive Handoff / Synthesis Card on demand (works from QUIET_PARKED)."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        from orchestrator.coordinator import ExecutiveHandoffGenerator
        generator = ExecutiveHandoffGenerator()
        sess = await runtime.storage.get_session(session_id)
        existing_status = getattr(sess, "status", "QUIET_PARKED") if sess else "QUIET_PARKED"
        if mark_awaiting_review and existing_status in ("COMPLETED", "TERMINATED"):
            raise ValueError(
                f"Cannot mark council '{session_id}' as AWAITING_REVIEW from terminal status '{existing_status}'."
            )
        cur_status = "AWAITING_REVIEW" if mark_awaiting_review else existing_status
        card_obj = await generator.generate_handoff(
            session_id=session_id,
            workspace_dir=runtime.workspace_dir,
            storage=runtime.storage,
            git_ledger=runtime.git_ledger,
            objective=getattr(sess, "objective", "") if sess else runtime.objective,
            budget_usd=float(getattr(sess, "budget_limit_usd", runtime.budget_usd) if sess else runtime.budget_usd),
            status=cur_status,
        )
        card = card_obj.to_dict() if hasattr(card_obj, "to_dict") else dict(card_obj)
        card["reason"] = reason

        if mark_awaiting_review:
            # Pause engine cleanly (clear _pause_events, cancel pending coalesce timer & queued state tasks)
            # without emitting a spurious PAUSED status before AWAITING_REVIEW.
            pause_ev = getattr(runtime.engine, "_pause_events", {}).get(session_id)
            if pause_ev is not None:
                pause_ev.clear()
            timer = getattr(runtime.engine, "_coalesce_timer_tasks", {}).pop(session_id, None)
            if timer and not timer.done():
                timer.cancel()
            for key in [k for k in list(getattr(runtime.engine, "_queued_state_tasks", {}).keys()) if k[0] == session_id]:
                q_task = runtime.engine._queued_state_tasks.pop(key, None)
                if q_task and not q_task.done():
                    q_task.cancel()
            queued = getattr(runtime.engine, "_coalesce_queues", {}).pop(session_id, set())
            if queued:
                valid_queued = {
                    q_sid for q_sid in queued
                    if q_sid and not runtime.engine.is_seat_removed(session_id, q_sid)
                }
                if valid_queued:
                    runtime.engine._paused_coalesce_queues.setdefault(session_id, set()).update(valid_queued)

            await runtime.storage.update_session_status("AWAITING_REVIEW", session_id=session_id)
            runtime.metadata["status"] = "AWAITING_REVIEW"
            card["status"] = "AWAITING_REVIEW"
            self._broadcast_event(session_id, {
                "type": "SESSION_STATUS",
                "session_id": session_id,
                "status": "AWAITING_REVIEW",
                "reason": reason,
            })

        # Persist synthesized card in coordinator_messages when coordinator is attached
        if self.coordinator and hasattr(self.coordinator, "record_message"):
            card_md = card.get("markdown") or ""
            try:
                await self.coordinator.record_message(
                    role="assistant",
                    content=f"[EXECUTIVE_HANDOFF_CARD]\n{card_md}",
                    active_session_id=session_id,
                    tool_calls=[],
                    cost_usd=0.0,
                )
            except Exception as rec_exc:
                logger.warning(f"Failed to persist synthesized handoff card for {session_id}: {rec_exc}")

        self._broadcast_event(session_id, {
            "type": "HANDOFF_CARD",
            "session_id": session_id,
            "handoff": card,
        })
        return card

    async def delete_shared_file(self, session_id: str, filename: str) -> Dict[str, Any]:
        """Delete a file inside /shared/ and commit removal with OBSERVER_DATA attribution."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        dest_path, rel_str = self._resolve_shared_path(runtime, filename)
        if not dest_path.exists() or dest_path.is_dir():
            raise ValueError(f"Shared file not found (or is a directory): '{rel_str}'.")

        await asyncio.to_thread(dest_path.unlink)
        commit_sha = await asyncio.to_thread(
            runtime.git_ledger.auto_commit,
            seat_id="OBSERVER_DATA",
            message=f"Observer deleted shared file: {rel_str}",
        )
        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        payload = {
            "message": f"[OBSERVER] Deleted shared file: {rel_str}",
            "filename": rel_str,
            "action": "delete",
            "commit_sha": commit_sha,
        }
        ev = await runtime.storage.log_event(
            session_id=session_id,
            wave_id=current_wave,
            seat_id="OBSERVER_DATA",
            event_type="OBSERVER_FILE_DROP",
            visibility="PUBLIC",
            target_seats=[],
            payload=payload,
            git_commit_sha=commit_sha,
        )
        self._broadcast_event(session_id, {
            "type": "OBSERVER_FILE_DROP",
            "session_id": session_id,
            "seq_id": getattr(ev, "seq_id", 0),
            "wave_id": getattr(ev, "wave_id", current_wave),
            "seat_id": "OBSERVER_DATA",
            "filename": rel_str,
            "action": "delete",
            "commit_sha": commit_sha,
            "payload": payload,
        })
        self._broadcast_event(session_id, {"type": "STAGE_RELOAD", "session_id": session_id})
        return {"status": "deleted", "session_id": session_id, "filename": rel_str, "commit_sha": commit_sha}

    async def rename_shared_file(self, session_id: str, src: str, dst: str) -> Dict[str, Any]:
        """Rename/move a file inside /shared/ and commit with OBSERVER_DATA attribution."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        src_path, src_rel = self._resolve_shared_path(runtime, src)
        dst_path, dst_rel = self._resolve_shared_path(runtime, dst)
        if not src_path.exists() or src_path.is_dir():
            raise ValueError(f"Source file not found (or is a directory): '{src_rel}'.")

        dst_path.parent.mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(shutil.move, str(src_path), str(dst_path))
        commit_sha = await asyncio.to_thread(
            runtime.git_ledger.auto_commit,
            seat_id="OBSERVER_DATA",
            message=f"Observer moved shared file: {src_rel} -> {dst_rel}",
        )
        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        payload = {
            "message": f"[OBSERVER] Moved shared file: {src_rel} -> {dst_rel}",
            "filename": dst_rel,
            "previous_filename": src_rel,
            "action": "rename",
            "commit_sha": commit_sha,
        }
        ev = await runtime.storage.log_event(
            session_id=session_id,
            wave_id=current_wave,
            seat_id="OBSERVER_DATA",
            event_type="OBSERVER_FILE_DROP",
            visibility="PUBLIC",
            target_seats=[],
            payload=payload,
            git_commit_sha=commit_sha,
        )
        self._broadcast_event(session_id, {
            "type": "OBSERVER_FILE_DROP",
            "session_id": session_id,
            "seq_id": getattr(ev, "seq_id", 0),
            "wave_id": getattr(ev, "wave_id", current_wave),
            "seat_id": "OBSERVER_DATA",
            "filename": dst_rel,
            "action": "rename",
            "commit_sha": commit_sha,
            "payload": payload,
        })
        self._broadcast_event(session_id, {"type": "STAGE_RELOAD", "session_id": session_id})
        return {"status": "renamed", "session_id": session_id, "src": src_rel, "dst": dst_rel, "commit_sha": commit_sha}

    async def revert_shared_commit(self, session_id: str, commit_sha: str) -> Dict[str, Any]:
        """Safely revert a commit in /shared/ via GitLedger."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        res = await asyncio.to_thread(
            runtime.git_ledger.revert_commit,
            commit_sha=commit_sha,
            seat_id="OBSERVER_DATA",
        )
        if res.get("status") == "reverted":
            current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
            payload = {
                "message": f"[OBSERVER] Reverted /shared/ commit {res['reverted_sha'][:8]}.",
                "reverted_sha": res["reverted_sha"],
                "commit_sha": res.get("commit_sha"),
                "action": "git_revert",
            }
            ev = await runtime.storage.log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="OBSERVER_DATA",
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                target_seats=[],
                payload=payload,
                git_commit_sha=res.get("commit_sha"),
            )
            self._broadcast_event(session_id, {
                "type": "STAGE_RELOAD",
                "session_id": session_id,
                "seq_id": getattr(ev, "seq_id", 0),
            })
        return {"session_id": session_id, **res}

    async def run_workspace_check(
        self,
        session_id: str,
        cmd: str,
        timeout_sec: float = 30.0,
    ) -> Dict[str, Any]:
        """Run an isolated read-only verification command against /shared/ inside sandbox."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        runner = getattr(runtime.engine, "sandbox_runner", None)
        if runner is None:
            runner = SandboxRunner()
        clamped_timeout = max(1.0, min(120.0, float(timeout_sec)))
        res = await runner.execute(
            cmd=cmd,
            session_id=session_id,
            seat_id="coordinator_check",
            cwd_scope="shared",
            timeout_sec=clamped_timeout,
            workspace_dir=runtime.workspace_dir,
            read_only_shared=True,
        )
        return {
            "status": "success" if res.exit_code == 0 else "failed",
            "session_id": session_id,
            "exit_code": res.exit_code,
            "timed_out": res.timed_out,
            "duration_sec": res.duration_sec,
            "is_sandboxed": res.is_sandboxed,
            "read_only_shared": True,
            "output": (res.output or "")[:12000],
            "stderr": (res.stderr or "")[:4000],
        }

    async def set_verification_freeze(
        self,
        session_id: str,
        enabled: bool,
        allowed_paths: Optional[List[str]] = None,
        allowed_seats: Optional[List[str]] = None,
        reason: str = "",
    ) -> Dict[str, Any]:
        """Enable or lift /shared/ verification_freeze for a council session."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        freeze_state = {
            "enabled": bool(enabled),
            "allowed_paths": [str(p).strip() for p in (allowed_paths or []) if str(p).strip()],
            "allowed_seats": [str(s).strip().lstrip("@") for s in (allowed_seats or []) if str(s).strip()],
            "reason": str(reason or "").strip(),
        }
        res = await self.update_session_config(
            session_id=session_id,
            updates={"verification_freeze": freeze_state},
        )
        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        msg = (
            f"[OBSERVER] Verification freeze ENABLED on /shared/ ({freeze_state['reason'] or 'QA / benchmark lock'}). Allowed paths: {freeze_state['allowed_paths'] or 'none'}."
            if enabled
            else "[OBSERVER] Verification freeze LIFTED — /shared/ writes resumed."
        )
        await runtime.storage.log_event(
            session_id=session_id,
            wave_id=current_wave,
            seat_id="OBSERVER",
            event_type="SYSTEM_NOTE",
            visibility="PUBLIC",
            target_seats=[],
            payload={"message": msg, "action": "verification_freeze", "freeze_state": freeze_state},
        )
        return {**res, "verification_freeze": freeze_state}

    async def install_session_package(
        self,
        session_id: str,
        packages: Sequence[str],
        require_firewall: bool = False,
        allow_source_build: bool = False,
        wake_seats: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Install Python packages into session-isolated workspaces/<sid>/py_packages/ without mutating host .venv."""
        import subprocess, sys, tempfile

        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        spec_re = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-\[\],<>=!~ ]{0,120}$")
        clean_specs: List[str] = []
        for raw in packages:
            spec = str(raw or "").strip()
            if not spec or spec.startswith("-") or any(ch in spec for ch in (";", "|", "&", "`", "$", "/", "\\", ":")):
                raise ValueError(f"Unsafe or invalid package specification: '{raw}'.")
            if not spec_re.fullmatch(spec):
                raise ValueError(f"Invalid PEP 508 package name/spec: '{raw}'.")
            clean_specs.append(spec)
        if not clean_specs:
            raise ValueError("At least one valid package specification is required.")

        if allow_source_build:
            # Source builds can execute arbitrary setup.py code — always gate via firewall
            require_firewall = True

        if require_firewall:
            ipc = getattr(runtime, "ipc_broker", None)
            fw = getattr(ipc, "firewall", None) if ipc else None
            if fw is not None and hasattr(fw, "register_pending"):
                req_id = f"pkg_{uuid.uuid4().hex[:8]}"
                pkg_reason = (
                    f"Install specialty Python package(s) into session py_packages: {', '.join(clean_specs)}"
                    + (" (source build enabled)" if allow_source_build else "")
                )
                req_summary = {
                    "request_id": req_id,
                    "session_id": session_id,
                    "packages": clean_specs,
                    "allow_source_build": allow_source_build,
                    "reason": pkg_reason,
                }
                audit_id: Optional[int] = None
                if ipc is not None and hasattr(ipc, "log_audit"):
                    try:
                        from orchestrator.ipc_broker import FirewallDecision
                        audit_id = await asyncio.to_thread(
                            ipc.log_audit,
                            "coordinator",
                            "control_plane",
                            "install_package",
                            req_summary,
                            FirewallDecision.PENDING_OBSERVER,
                            0,
                        )
                    except Exception as exc:
                        logger.debug(f"install_package audit log error: {exc}")
                self._broadcast_event(session_id, {
                    "type": "FIREWALL_PENDING",
                    "session_id": session_id,
                    "call_id": audit_id,
                    "request_id": req_id,
                    "seat_id": "coordinator",
                    "bridge_module": "control_plane",
                    "action": "install_package",
                    "reason": pkg_reason,
                    "request_summary": req_summary,
                })
                req_data = {
                    "id": req_id,
                    "audit_id": audit_id,
                    "seat_id": "coordinator",
                    "module": "control_plane",
                    "action": "install_package",
                    "args": req_summary,
                    "reason": pkg_reason,
                }
                approved, obs_reason = await fw.register_pending(
                    request_id=req_id,
                    request_data=req_data,
                    seat_id="coordinator",
                )
                if audit_id is not None and ipc is not None and hasattr(ipc, "update_audit_decision"):
                    try:
                        from orchestrator.ipc_broker import FirewallDecision
                        await asyncio.to_thread(
                            ipc.update_audit_decision,
                            int(audit_id),
                            FirewallDecision.APPROVED if approved else FirewallDecision.REJECTED,
                            0,
                        )
                    except Exception as exc:
                        logger.debug(f"install_package audit update error: {exc}")
                if not approved:
                    return {
                        "status": "rejected",
                        "session_id": session_id,
                        "packages": clean_specs,
                        "reason": obs_reason or "Rejected by ExecutionRiskFirewall.",
                    }

        install_lock = self._install_locks.setdefault(session_id, asyncio.Lock())
        target_dir = (runtime.workspace_dir / "py_packages").resolve()
        target_dir.relative_to(runtime.workspace_dir.resolve())

        async with install_lock:
            def _run_pip_install() -> Tuple[int, str, str]:
                target_dir.mkdir(parents=True, exist_ok=True)
                req_names = {re.split(r"[<>=!~\[\s]", s, 1)[0].strip().lower().replace("_", "-") for s in clean_specs}

                freeze_res = subprocess.run(
                    [sys.executable, "-m", "pip", "freeze"],
                    capture_output=True,
                    text=True,
                    timeout=20,
                )
                constraint_lines: List[str] = []
                if freeze_res.returncode == 0:
                    for line in freeze_res.stdout.splitlines():
                        line = line.strip()
                        if not line or line.startswith(("#", "-")) or "==" not in line:
                            continue
                        pkg_key = line.split("==", 1)[0].strip().lower().replace("_", "-")
                        if pkg_key not in req_names:
                            constraint_lines.append(line)

                tmp_c_path: Optional[str] = None
                try:
                    cmd = [
                        sys.executable, "-m", "pip", "install",
                        "--no-input",
                        "--no-cache-dir",
                        "--disable-pip-version-check",
                        "--upgrade",
                        "--target", str(target_dir),
                    ]
                    if not allow_source_build:
                        cmd.extend(["--only-binary", ":all:"])
                    if constraint_lines:
                        tf = tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8")
                        tf.write("\n".join(constraint_lines) + "\n")
                        tf.close()
                        tmp_c_path = tf.name
                        cmd.extend(["-c", tmp_c_path])
                    cmd.extend(clean_specs)

                    res = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
                    return res.returncode, res.stdout or "", res.stderr or ""
                finally:
                    if tmp_c_path and os.path.exists(tmp_c_path):
                        try:
                            os.unlink(tmp_c_path)
                        except OSError:
                            pass

            code, out, err = await asyncio.to_thread(_run_pip_install)

        if code != 0:
            return {
                "status": "error",
                "session_id": session_id,
                "packages": clean_specs,
                "exit_code": code,
                "error": (err or out or "pip install failed")[-4000:],
            }

        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        note_msg = f"[OBSERVER] Installed session-isolated package(s): {', '.join(clean_specs)} (available via PYTHONPATH /workspace/py_packages)."
        await runtime.storage.log_event(
            session_id=session_id,
            wave_id=current_wave,
            seat_id="OBSERVER",
            event_type="SYSTEM_NOTE",
            visibility="PUBLIC",
            target_seats=[],
            payload={"message": note_msg, "action": "install_package", "packages": clean_specs},
        )
        woken: List[str] = []
        if wake_seats:
            wake_res = await self.wake_seats(session_id=session_id, seat_ids=list(wake_seats))
            woken = wake_res.get("woken_seats", [])
        return {
            "status": "success",
            "session_id": session_id,
            "packages": clean_specs,
            "py_packages_dir": str(target_dir),
            "woken_seats": woken,
            "output": (out or "")[-3000:],
        }

    # --------------------------------------------------------------------------
    # Direct Interactions & Telemetry Relays
    # --------------------------------------------------------------------------

    async def relay_user_dm(self, session_id: str, seat_id: str, content: str) -> bool:
        """Relay off-board private User DM directly to an active target seat."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            return False
        clean_seat = seat_id.lstrip("@")
        if runtime.engine.is_seat_removed(session_id, clean_seat):
            return False
        seat = await runtime.storage.get_seat(clean_seat, session_id=session_id)
        if not seat or getattr(seat, "status", "ACTIVE") != "ACTIVE":
            return False
        await runtime.engine.send_user_dm(session_id, clean_seat, content)
        return True

    async def broadcast_message(
        self,
        session_id: str,
        content: str,
        mentions: Optional[List[str]] = None,
    ) -> bool:
        """Broadcast message from Observer to the council public board."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            return False
        await runtime.engine.broadcast_observer_post(
            session_id, content, mentions=mentions
        )
        return True

    async def step_council(self, session_id: str, count: int = 1) -> bool:
        """Step the council through a fixed number of waves and pause."""
        runtime = self.get_council(session_id) or await self.ensure_runtime(session_id)
        if not runtime:
            return False
        await runtime.engine.step_session(session_id, count=count)
        try:
            sess = await runtime.storage.get_session(session_id)
            if sess and getattr(sess, "status", None):
                runtime.metadata["status"] = sess.status
        except Exception:
            pass
        return True

    # --------------------------------------------------------------------------
    # Event Broadcasting & Subscriptions
    # --------------------------------------------------------------------------

    def _emit_storage_event(self, session_id: str, event_rec: EventRecord) -> None:
        """Forward committed storage events that lack direct engine broadcasts."""
        etype = getattr(event_rec, "event_type", "")
        if etype not in (
            "THOUGHT",
            "TOOL_CALL",
            "TOOL_RESULT",
            "GIT_COMMIT",
            "PASS",
            "SYSTEM_NOTE",
            "HANDOFF",
        ):
            return
        self._broadcast_event(session_id, {
            "type": "EVENT",
            "session_id": session_id,
            "event": {
                "seq_id": getattr(event_rec, "seq_id", 0),
                "session_id": session_id,
                "wave_id": getattr(event_rec, "wave_id", 0),
                "seat_id": getattr(event_rec, "seat_id", None),
                "event_type": etype,
                "visibility": getattr(event_rec, "visibility", "PRIVATE"),
                "target_seats": list(getattr(event_rec, "target_seats", []) or []),
                "payload": getattr(event_rec, "payload", {}) or {},
                "git_commit_sha": getattr(event_rec, "git_commit_sha", None),
                "input_tokens": getattr(event_rec, "input_tokens", 0),
                "cached_tokens": getattr(event_rec, "cached_tokens", 0),
                "output_tokens": getattr(event_rec, "output_tokens", 0),
                "cost_usd": getattr(event_rec, "cost_usd", 0.0),
                "created_at": getattr(event_rec, "created_at", None),
            },
        })

    @staticmethod
    def _schedule_async_callback(coro: Any, label: str) -> None:
        """Schedule an async callback safely on the running loop, closing it if no loop is active."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            try:
                coro.close()
            except Exception:
                pass
            return

        task = loop.create_task(coro)

        def _done(t: asyncio.Task) -> None:
            if not t.cancelled():
                exc = t.exception()
                if exc is not None:
                    logger.debug(f"{label} async error: {exc}")

        task.add_done_callback(_done)

    def register_session_broadcaster(
        self, session_id: str, callback: Callable[[Dict[str, Any]], Any]
    ) -> None:
        """Register a subscriber callback for a specific session's live events."""
        self._session_subscribers.setdefault(session_id, []).append(callback)

    def unregister_session_broadcaster(
        self, session_id: str, callback: Callable[[Dict[str, Any]], Any]
    ) -> None:
        """Unregister a subscriber callback for a specific session."""
        if session_id in self._session_subscribers:
            self._session_subscribers[session_id] = [
                cb for cb in self._session_subscribers[session_id] if cb != callback
            ]

    def _broadcast_event(self, session_id: str, event: Dict[str, Any]) -> None:
        """Internal dispatch of events to global sink and session subscribers."""
        if isinstance(event, dict) and event.get("type") in (
            "SESSION_STATUS",
            "BUDGET_PAUSED",
            "QUIET_PARKED",
            "COUNCIL_AWAITING_REVIEW",
            "COUNCIL_COMPLETED",
        ):
            new_status = event.get("status")
            if new_status:
                rt = self.councils.get(session_id)
                if rt is not None:
                    rt.metadata["status"] = str(new_status)

        if self.event_broadcaster:
            try:
                res = self.event_broadcaster(event)
                if asyncio.iscoroutine(res):
                    self._schedule_async_callback(res, "Global event broadcaster")
            except Exception as e:
                logger.debug(f"Global event broadcaster dispatch error: {e}")

        for cb in self._session_subscribers.get(session_id, []):
            try:
                res = cb(event)
                if asyncio.iscoroutine(res):
                    self._schedule_async_callback(res, f"Session {session_id} subscriber")
            except Exception as e:
                logger.debug(f"Session {session_id} event subscriber dispatch error: {e}")

    # --------------------------------------------------------------------------
    # Startup Recovery & Crash Resilience
    # --------------------------------------------------------------------------

    async def startup_recovery(self) -> int:
        """Reload recoverable councils from workspaces directory and resume active ones."""
        recovered_count = 0
        if not self.workspaces_dir.exists():
            return 0

        recoverable_statuses = {
            "PAUSED",
            "AWAITING_REVIEW",
            "CLOSING_WINDOW",
            "RUNNING",
            "QUIET_PARKED",
            "BUDGET_PAUSED",
        }

        for item in self.workspaces_dir.iterdir():
            if not item.is_dir():
                continue
            sid = item.name
            if sid in self.councils:
                continue
            try:
                validate_safe_identifier(sid, "session_id")
            except ValueError:
                continue

            db_path = item / "council.db"
            if not db_path.exists():
                continue

            try:
                storage_probe = AsyncStorage(str(db_path), session_id=sid)
                sess = await storage_probe.get_session(sid)
                if not sess or getattr(sess, "status", "") not in recoverable_statuses:
                    continue

                async with self._lock:
                    if sid in self.councils:
                        continue
                    runtime = await self._recover_council_from_dir(sid, item)
                    if not runtime:
                        continue
                    status = runtime.metadata.get("status", "")
                    if status not in recoverable_statuses:
                        continue
                    self.councils[sid] = runtime
                    recovered_count += 1

                interrupted = runtime.metadata.pop("_recovered_interrupted_seats", [])
                if status == "RUNNING":
                    if interrupted:
                        runtime.engine.queue_seat_wake(sid, interrupted)
                        await runtime.engine.start_session(sid)
                    elif runtime.engine._current_wave_ids.get(sid, 0) == 0:
                        # Fresh Tick-0 council that never ran its initial blind opening yet
                        await runtime.engine.start_session(sid)
                    else:
                        # All seats were idle/PARKED across restart: mark PAUSED so Play/Resume cleanly wakes them
                        await runtime.storage.update_session_status("PAUSED", session_id=sid)
                        runtime.metadata["status"] = "PAUSED"
                        if sid in runtime.engine._pause_events:
                            runtime.engine._pause_events[sid].clear()
                        status = "PAUSED"
                elif status == "CLOSING_WINDOW":
                    if sid not in runtime.engine._pause_events:
                        runtime.engine._pause_events[sid] = asyncio.Event()
                    runtime.engine._pause_events[sid].set()
                    closing_state = runtime.engine._closing_states.get(sid)
                    if closing_state:
                        if closing_state.pending_seat_ids:
                            runtime.engine.queue_seat_wake(
                                sid, list(closing_state.pending_seat_ids)
                            )
                        elif closing_state.agreed_seat_ids:
                            await runtime.engine._complete_handoff(sid, closing_state)
                logger.info(
                    f"Recovered council '{sid}' (status={status}) from disk."
                )
            except Exception as e:
                logger.warning(f"Failed to recover council '{sid}' from disk: {e}")

        return recovered_count

    async def _recover_council_from_dir(
        self, session_id: str, ws_dir: Path
    ) -> Optional[CouncilRuntime]:
        """Reconstruct a CouncilRuntime from an existing workspace directory."""
        shared_dir = ws_dir / "shared"
        private_dir = ws_dir / "private"
        run_dir = ws_dir / "run"
        db_path = ws_dir / "council.db"

        shared_dir.mkdir(parents=True, exist_ok=True)
        private_dir.mkdir(parents=True, exist_ok=True)
        run_dir.mkdir(parents=True, exist_ok=True)

        try:
            await mcp_gateway.compile_all_stubs(ws_dir / "bridge_stubs")
        except Exception as e:
            logger.debug(f"MCP stub compilation during recovery skipped for {session_id}: {e}")

        git_ledger = GitLedger(shared_dir)
        await asyncio.to_thread(git_ledger.auto_init)

        storage = AsyncStorage(
            str(db_path),
            session_id=session_id,
            on_event_logged=lambda ev: self._emit_storage_event(session_id, ev),
        )
        await storage.init_db()

        sess = await storage.get_session(session_id)
        if not sess:
            return None

        session_cfg, fw_policy = normalize_session_config(getattr(sess, "config", None))
        max_tool_steps = max(4, min(64, int(session_cfg.get("max_tool_steps_per_turn", 32) or 32)))
        raw_debounce = session_cfg.get("debounce_ms", 2000.0)
        debounce_ms = float(raw_debounce if raw_debounce is not None else 2000.0)

        ipc_broker = _make_ipc_broker(
            session_id=session_id,
            ws_dir=ws_dir,
            db_path=db_path,
            fw_policy=fw_policy,
            session_cfg=session_cfg,
            event_callback=lambda ev: self._broadcast_event(session_id, ev),
        )
        await ipc_broker.start_general_socket()
        try:
            # Re-register sockets for all active seats and reset transient crash states
            seats = await storage.list_seats(session_id=session_id)
            interrupted_seat_ids: List[str] = []
            for s in seats:
                if getattr(s, "status", "ACTIVE") == "ACTIVE":
                    if getattr(s, "state", "PARKED") in ("THINKING", "EXECUTING", "QUEUED"):
                        interrupted_seat_ids.append(s.id)
                        try:
                            await storage.update_seat_state(s.id, "PARKED", session_id=session_id)
                        except Exception:
                            pass
                    try:
                        await ipc_broker.register_seat_socket(
                            session_id=session_id, seat_id=s.id
                        )
                    except Exception as e:
                        logger.debug(f"Socket registration during recovery for {s.id}: {e}")

            sandbox_runner = SandboxRunner(workspace_root=ws_dir)
            watchdog = Watchdog()

            engine = CouncilEngine(
                workspace_dir=ws_dir,
                storage=storage,
                sandbox_runner=sandbox_runner,
                git_ledger=git_ledger,
                event_broadcaster=lambda ev: self._broadcast_event(session_id, ev),
                max_tool_steps_per_turn=max_tool_steps,
                debounce_ms=debounce_ms,
                max_concurrent_seats=max(4, len(seats)),
            )
            engine.council_manager = self
            engine.ipc_broker = ipc_broker
            engine._active_wave_locks.setdefault(session_id, asyncio.Lock())
            pause_ev = engine._pause_events.setdefault(session_id, asyncio.Event())
            if getattr(sess, "status", "") in ("RUNNING", "CLOSING_WINDOW"):
                pause_ev.set()
            else:
                pause_ev.clear()

            # Re-populate removed seats and wave counter
            active_seat_objs = []
            for s in seats:
                if getattr(s, "status", "ACTIVE") == "REMOVED":
                    engine._removed_seats.setdefault(session_id, set()).add(s.id)
                else:
                    active_seat_objs.append(s)

            try:
                events = await storage.get_events(session_id=session_id)
                if events:
                    engine._current_wave_ids[session_id] = max(
                        int(getattr(e, "wave_id", 0) or 0) for e in events
                    )
                else:
                    engine._current_wave_ids[session_id] = 0

                # Reconstruct closing window state if server restarted mid-closing-window
                if getattr(sess, "status", "") == "CLOSING_WINDOW":
                    from orchestrator.engine import ClosingWindowState

                    initiator_id = getattr(sess, "closing_initiator_seat_id", None) or (
                        active_seat_objs[0].id if active_seat_objs else "seat_1"
                    )
                    initiator_obj = next((s for s in active_seat_objs if s.id == initiator_id), None)
                    initiator_name = getattr(initiator_obj, "display_name", initiator_id) if initiator_obj else initiator_id
                    agreed = {initiator_id}
                    for ev in reversed(events):
                        if getattr(ev, "event_type", "") == "SIGNAL_COORDINATOR":
                            raw_p = getattr(ev, "payload", {}) or {}
                            if isinstance(raw_p, str):
                                try:
                                    p = json.loads(raw_p)
                                except Exception:
                                    p = {}
                            elif isinstance(raw_p, dict):
                                p = raw_p
                            else:
                                p = {}
                            st = p.get("signal_type")
                            if st == "OBJECT_TO_CLOSE":
                                break
                            if st in ("OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE") and getattr(ev, "seat_id", None):
                                agreed.add(ev.seat_id)
                    pending = {s.id for s in active_seat_objs if s.id not in agreed}
                    engine._closing_states[session_id] = ClosingWindowState(
                        session_id=session_id,
                        initiator_seat_id=initiator_id,
                        initiator_display_name=initiator_name,
                        summary="",
                        pending_seat_ids=pending,
                        agreed_seat_ids=agreed,
                        wave_id=engine._current_wave_ids[session_id],
                    )
            except Exception as e:
                logger.debug(f"Wave/closing state restoration skipped for {session_id}: {e}")

            if hasattr(engine, "get_roster_lock"):
                roster_lock = engine.get_roster_lock(session_id)
            else:
                roster_lock = asyncio.Lock()
                if hasattr(engine, "roster_lock"):
                    setattr(engine, "roster_lock", roster_lock)

            runtime = CouncilRuntime(
                session_id=session_id,
                storage=storage,
                engine=engine,
                ipc_broker=ipc_broker,
                watchdog=watchdog,
                roster_lock=roster_lock,
                workspace_dir=ws_dir,
                shared_dir=shared_dir,
                private_dir=private_dir,
                run_dir=run_dir,
                git_ledger=git_ledger,
                sandbox_runner=sandbox_runner,
                metadata={
                    "id": session_id,
                    "name": sess.title,
                    "title": sess.title,
                    "objective": sess.objective,
                    "config": session_cfg,
                    "budget_limit_usd": sess.budget_limit_usd,
                    "auto_close_on_handoff": bool(
                        getattr(sess, "auto_close_on_handoff", 0)
                    ),
                    "status": sess.status,
                    "created_at": sess.created_at,
                    "_recovered_interrupted_seats": interrupted_seat_ids,
                },
            )
            return runtime
        except BaseException:
            try:
                await ipc_broker.close()
            except Exception as close_exc:
                logger.debug(f"Failed to close ipc_broker after partial recovery error for {session_id}: {close_exc}")
            raise

    # --------------------------------------------------------------------------
    # Graceful Shutdown
    # --------------------------------------------------------------------------

    async def _suspend_council_on_shutdown(self, session_id: str) -> None:
        """Suspend an active council runtime on server shutdown without marking it COMPLETED."""
        runtime = self.get_council(session_id)
        if not runtime:
            return
        runtime.is_shutting_down = True
        try:
            # Stop queuing new waves without clobbering AWAITING_REVIEW/COMPLETED/TERMINATED DB states
            if session_id in runtime.engine._pause_events:
                runtime.engine._pause_events[session_id].clear()
            timer = runtime.engine._coalesce_timer_tasks.pop(session_id, None)
            if timer and not timer.done():
                timer.cancel()

            wave_lock = runtime.engine._active_wave_locks.get(session_id)
            if wave_lock and wave_lock.locked():
                try:
                    async with asyncio.timeout(5.0):
                        async with wave_lock:
                            pass
                except (asyncio.TimeoutError, TimeoutError):
                    logger.warning(f"Session {session_id} shutdown wait timed out after 5s.")
                except Exception:
                    pass

            await self._cancel_and_await_session_tasks(runtime, session_id)
            if hasattr(runtime.sandbox_runner, "kill_session_processes"):
                try:
                    await runtime.sandbox_runner.kill_session_processes(session_id)
                except Exception:
                    pass

            # Only downgrade active RUNNING sessions to PAUSED on clean server shutdown;
            # preserve PAUSED, AWAITING_REVIEW, CLOSING_WINDOW, BUDGET_PAUSED, COMPLETED, etc.
            sess = await runtime.storage.get_session(session_id)
            if sess and getattr(sess, "status", "") == "RUNNING":
                await runtime.storage.update_session_status("PAUSED", session_id=session_id)
                runtime.metadata["status"] = "PAUSED"
        finally:
            try:
                await runtime.ipc_broker.close()
            except Exception as e:
                logger.warning(f"Error closing ipc_broker for {session_id} during shutdown: {e}")

    async def shutdown_all(self) -> None:
        """Graceful shutdown of all active councils and MCP servers on SIGINT/SIGTERM."""
        logger.info(
            f"Shutting down all councils ({len(self.councils)} registered)..."
        )
        try:
            tasks = [
                self._suspend_council_on_shutdown(sid)
                for sid in list(self.councils.keys())
            ]
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self.councils.clear()
        finally:
            try:
                await mcp_gateway.close_all()
            except Exception as e:
                logger.debug(f"MCP gateway close_all error: {e}")

    # --------------------------------------------------------------------------
    # Private Helpers
    # --------------------------------------------------------------------------

    @staticmethod
    def _write_files_to_shared(
        shared_dir: Path, files_spec: Union[List[Any], Dict[str, Any]]
    ) -> None:
        """Write starter files into the /shared/ workspace directory with path traversal protection."""
        resolved_shared = shared_dir.resolve()

        def _resolve_target(p_str: str) -> Optional[Path]:
            clean = p_str.strip().lstrip("/")
            if clean.startswith("shared/"):
                clean = clean[len("shared/"):]
            if not clean:
                return None
            target = (resolved_shared / clean).resolve()
            try:
                rel = target.relative_to(resolved_shared)
            except ValueError:
                logger.warning(f"Skipping initial file '{p_str}': escapes /shared/ directory.")
                return None
            if ".git" in rel.parts or rel.as_posix() in ("", "."):
                logger.warning(f"Skipping initial file '{p_str}': forbidden path inside /shared/.")
                return None
            return target

        items: List[Tuple[str, Any]] = []
        if isinstance(files_spec, dict):
            items = list(files_spec.items())
        elif isinstance(files_spec, (list, tuple)):
            for item in files_spec:
                if isinstance(item, (list, tuple)) and len(item) >= 2:
                    items.append((item[0], item[1]))
                elif isinstance(item, dict):
                    p = item.get("path") or item.get("filename") or ""
                    items.append((p, item.get("content", "")))

        for path_str, content in items:
            target = _resolve_target(path_str)
            if not target:
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(content, bytes):
                target.write_bytes(content)
            else:
                target.write_text(str(content), encoding="utf-8")


__all__ = [
    "CouncilRuntime",
    "CouncilManager",
    "StorageManager",
    "DeterministicWatchdog",
]
