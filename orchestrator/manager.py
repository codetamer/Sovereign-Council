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
import inspect
import json
import logging
import os
import re
import shutil
import sqlite3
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
from orchestrator.sandbox import SandboxRunner
from orchestrator.storage import (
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
        """Operational status of this council session."""
        sync_storage = getattr(self.storage, "sync", self.storage)
        if hasattr(sync_storage, "get_session"):
            try:
                sess = sync_storage.get_session(self.session_id)
                if sess and getattr(sess, "status", None):
                    self.metadata["status"] = sess.status
                    return str(sess.status)
            except Exception:
                pass
        return str(self.metadata.get("status", "PAUSED"))

    @property
    def objective(self) -> str:
        """Primary goal or prompt objective of this council."""
        return str(self.metadata.get("objective", ""))

    @property
    def budget_usd(self) -> float:
        """Dollar budget limit allocated to this council."""
        sync_storage = getattr(self.storage, "sync", self.storage)
        if hasattr(sync_storage, "get_session"):
            try:
                sess = sync_storage.get_session(self.session_id)
                if sess and getattr(sess, "budget_limit_usd", None) is not None:
                    self.metadata["budget_limit_usd"] = float(sess.budget_limit_usd)
                    return float(sess.budget_limit_usd)
            except Exception:
                pass
        return float(self.metadata.get("budget_limit_usd", 10.0))


# ==============================================================================
# Multi-Council Manager
# ==============================================================================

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
    ) -> CouncilRuntime:
        """Provision and instantiate a new sovereign council session.

        Provisions /shared/ and /private/ subdirectories, initializes Git tracking,
        creates the SQLite WAL database, opens Unix IPC sockets, and boots the engine.
        """
        async with self._lock:
            sid = session_id or f"sess_{uuid.uuid4().hex[:8]}"

            ws_dir = self.workspaces_dir / sid
            shared_dir = ws_dir / "shared"
            private_dir = ws_dir / "private"
            run_dir = ws_dir / "run"

            ws_dir.mkdir(parents=True, exist_ok=True)
            shared_dir.mkdir(parents=True, exist_ok=True)
            private_dir.mkdir(parents=True, exist_ok=True)
            run_dir.mkdir(parents=True, exist_ok=True)

            # 1. Write initial files to /shared/ if provided
            if initial_files:
                self._write_files_to_shared(shared_dir, initial_files)

            # 2. Initialize Git repo in /shared/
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

            # 3. Initialize SQLite WAL Storage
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
                config=config or {},
                budget_limit_usd=float(budget_usd),
                status=initial_status,
                auto_close_on_handoff=1 if auto_close_on_handoff else 0,
            )

            # 4. Provision IPC Broker & Sockets
            ipc_broker = IPCBroker(session_id=sid, workspace_dir=ws_dir, db_path=db_path)
            await ipc_broker.start_general_socket()

            # 5. Provision Initial Seats
            seat_list = list(seats or [])
            for idx, s in enumerate(seat_list):
                s_id = (
                    getattr(s, "id", None)
                    or (s.get("id") if isinstance(s, dict) else None)
                    or (s.get("seat_id") if isinstance(s, dict) else None)
                    or f"seat_{idx+1}"
                )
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

                # Create private seat workspace
                (private_dir / s_id).mkdir(parents=True, exist_ok=True)

                # Persist seat in SQLite
                seat_rec = SeatRecord(
                    id=s_id,
                    session_id=sid,
                    display_name=display_name,
                    provider=provider,
                    model_id=model_id,
                    role_brief=role_brief,
                    state="PARKED",
                    status="ACTIVE",
                    joined_at_seq_id=0,
                    config_json=json.dumps(seat_conf) if isinstance(seat_conf, dict) else str(seat_conf),
                )
                await storage.upsert_seat(seat_rec)

                # Bind per-seat Unix domain socket
                await ipc_broker.register_seat_socket(session_id=sid, seat_id=s_id)

            # 6. Initialize Sandbox Runner & Deterministic Watchdog
            sandbox_runner = SandboxRunner(workspace_root=ws_dir)
            watchdog = Watchdog()

            # 7. Initialize Sovereign Event Loop Engine
            engine = CouncilEngine(
                workspace_dir=ws_dir,
                storage=storage,
                sandbox_runner=sandbox_runner,
                git_ledger=git_ledger,
                event_broadcaster=lambda ev: self._broadcast_event(sid, ev),
                max_tool_steps_per_turn=8,
                debounce_ms=2000.0,
                max_concurrent_seats=max(4, len(seat_list)),
            )
            engine.council_manager = self
            engine.ipc_broker = ipc_broker

            # 8. Create CouncilRuntime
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
                    "config": config or {},
                    "budget_limit_usd": float(budget_usd),
                    "auto_close_on_handoff": bool(auto_close_on_handoff),
                    "status": initial_status,
                    "created_at": getattr(
                        session_rec, "created_at", datetime.now(timezone.utc).isoformat()
                    ),
                },
            )

            self.councils[sid] = runtime

            # 9. Start engine if requested
            if start_immediately:
                await engine.start_session(sid)

            logger.info(
                f"Council '{name}' ({sid}) created with {len(seat_list)} seats (status={initial_status})."
            )
            return runtime

    def get_council(self, session_id: str) -> Optional[CouncilRuntime]:
        """Retrieve an active council runtime by session_id."""
        return self.councils.get(session_id)

    async def ensure_runtime(self, session_id: str) -> Optional[CouncilRuntime]:
        """Retrieve a loaded CouncilRuntime or recover it from workspace on disk."""
        existing = self.councils.get(session_id)
        if existing is not None:
            return existing

        if not session_id or ".." in session_id or "/" in session_id or "\\" in session_id:
            return None

        ws_dir = (self.workspaces_dir / session_id).resolve()
        try:
            ws_dir.relative_to(self.workspaces_dir.resolve())
        except ValueError:
            return None
        if not (ws_dir / "council.db").exists():
            return None

        async with self._lock:
            existing = self.councils.get(session_id)
            if existing is not None:
                return existing
            runtime = await self._recover_council_from_dir(session_id, ws_dir)
            if runtime is not None:
                self.councils[session_id] = runtime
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
        - Tears down IPC sockets, preview servers, and browser handlers.
        - Sets session status to 'COMPLETED'.
        - Generates structured debrief if requested.

        Immediate:
        - Hard-cancels seat turns and engine tasks.
        - Immediately unlinks sockets and terminates sandboxes.
        - Sets session status to 'TERMINATED'.
        """
        runtime = self.get_council(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        runtime.is_shutting_down = True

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

            # 3. Cancel any lingering seat or engine tasks
            for seat_id, task in list(runtime.active_seat_tasks.items()):
                if not task.done():
                    task.cancel()
            runtime.active_seat_tasks.clear()

            if session_id in runtime.engine._session_tasks:
                task = runtime.engine._session_tasks.pop(session_id)
                if not task.done():
                    task.cancel()

            if session_id in runtime.engine._coalesce_timer_tasks:
                task = runtime.engine._coalesce_timer_tasks.pop(session_id)
                if not task.done():
                    task.cancel()

            # 4. Teardown sockets and preview servers
            await runtime.ipc_broker.close()

            # 5. Mark status COMPLETED in storage and metadata
            final_status = "COMPLETED"
            try:
                await runtime.storage.update_session(session_id=session_id, status=final_status)
            except Exception as e:
                logger.debug(f"update_session COMPLETED: {e}")
            runtime.metadata["status"] = final_status

        else:
            # Immediate hard kill
            logger.info(f"Immediately terminating council {session_id}...")
            # 1. Hard-cancel seat tasks
            for seat_id, task in list(runtime.active_seat_tasks.items()):
                if not task.done():
                    task.cancel()
            runtime.active_seat_tasks.clear()

            # Hard-cancel engine tasks
            if session_id in runtime.engine._session_tasks:
                task = runtime.engine._session_tasks.pop(session_id)
                if not task.done():
                    task.cancel()

            if session_id in runtime.engine._coalesce_timer_tasks:
                task = runtime.engine._coalesce_timer_tasks.pop(session_id)
                if not task.done():
                    task.cancel()

            # 2. Tear down IPC broker, sandboxes, and sockets
            await runtime.ipc_broker.close()

            # 3. Mark status TERMINATED
            final_status = "TERMINATED"
            try:
                await runtime.storage.update_session(session_id=session_id, status=final_status)
            except Exception as e:
                logger.debug(f"update_session TERMINATED: {e}")
            runtime.metadata["status"] = final_status

        # 5. Generate structured debrief if requested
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

        return {
            "session_id": session_id,
            "status": final_status,
            "mode": mode,
            "debrief": debrief,
        }

    async def _generate_debrief(
        self, runtime: CouncilRuntime, mode: str
    ) -> Dict[str, Any]:
        """Generate read-only debrief assessing deliverables and telemetry."""
        deliverables: List[Dict[str, Any]] = []
        if runtime.shared_dir.exists():
            for p in runtime.shared_dir.rglob("*"):
                if p.is_file() and not any(part.startswith(".git") for part in p.parts):
                    try:
                        rel = str(p.relative_to(runtime.shared_dir))
                        deliverables.append({
                            "path": rel,
                            "size_bytes": p.stat().st_size,
                        })
                    except Exception:
                        pass

        git_commits: List[Dict[str, Any]] = []
        try:
            git_commits = runtime.git_ledger.log(max_count=10)
        except Exception:
            pass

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

        1. Acquires runtime.roster_lock.
        2. Inserts seat record into storage (status='ACTIVE', joined_at_seq_id=current_seq_id).
        3. Creates isolated /private/<seat_id>/ directory.
        4. Calls ipc_broker.register_seat_socket(session_id, seat_id).
        5. Logs and broadcasts neutral SEAT_JOINED room event.
        6. Wakes the new seat immediately.
        """
        runtime = self.get_council(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        config = config or {}

        async with runtime.roster_lock:
            # 1. Determine or generate seat_id
            seat_id = (
                config.get("id")
                or config.get("seat_id")
                or f"seat_{re.sub(r'[^a-zA-Z0-9_]', '_', display_name.lower().strip())}_{uuid.uuid4().hex[:4]}"
            )

            # 2. Get current seq_id checkpoint
            try:
                current_seq_id = await runtime.storage.get_latest_seq_id(
                    session_id=session_id
                )
            except Exception:
                current_seq_id = 0

            # 3. Create private seat workspace directory
            seat_private_dir = runtime.private_dir / seat_id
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
                config_json=json.dumps(config),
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
        3. Cancels seat's active task and dequeues pending wakes.
        4. Unlinks Unix socket via ipc_broker.unregister_seat_socket.
        5. Logs and broadcasts neutral SEAT_REMOVED room event.
        """
        runtime = self.get_council(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        async with runtime.roster_lock:
            # 1. Check current seq_id
            try:
                current_seq_id = await runtime.storage.get_latest_seq_id(
                    session_id=session_id
                )
            except Exception:
                current_seq_id = 0

            # 2. Update seat in storage to REMOVED
            if hasattr(runtime.storage.sync, "soft_remove_seat"):
                await asyncio.to_thread(
                    runtime.storage.sync.soft_remove_seat,
                    seat_id=seat_id,
                    session_id=session_id,
                    removed_at_seq_id=current_seq_id,
                )
            else:
                seat = await runtime.storage.get_seat(seat_id, session_id=session_id)
                if seat:
                    seat.status = "REMOVED"
                    seat.removed_at_seq_id = current_seq_id
                    seat.state = "PARKED"
                    await runtime.storage.upsert_seat(seat)

            # Mark removed in engine cache for zero-cost bounce checks
            if hasattr(runtime.engine, "_removed_seats"):
                runtime.engine._removed_seats.setdefault(session_id, set()).add(seat_id)

            # 3. Cancel active task and dequeue from engine
            active_task = runtime.active_seat_tasks.pop(seat_id, None)
            if active_task and not active_task.done():
                active_task.cancel()

            task_key = (session_id, seat_id)
            if hasattr(runtime.engine, "_active_seat_tasks") and task_key in runtime.engine._active_seat_tasks:
                eng_task = runtime.engine._active_seat_tasks.pop(task_key, None)
                if eng_task and not eng_task.done():
                    eng_task.cancel()

            # Discard from pending coalesce queue so it won't fire in upcoming wave
            if session_id in runtime.engine._coalesce_queues:
                runtime.engine._coalesce_queues[session_id].discard(seat_id)

            # 4. Unlink Unix socket and cancel pending firewall actions
            await runtime.ipc_broker.unregister_seat_socket(
                session_id=session_id, seat_id=seat_id
            )

            # 5. Post neutral SEAT_REMOVED room event
            reason_str = f" Reason: {reason}" if reason else ""
            payload = {
                "message": f"[ROOM] Seat '{seat_id}' was removed from the council.{reason_str}",
                "seat_id": seat_id,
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
                "seat_id": seat_id,
                "reason": reason,
                "message": payload["message"],
                "removed_at_seq_id": current_seq_id,
                "payload": payload,
                "created_at": getattr(ev, "created_at", None),
            })

            logger.info(
                f"Council {session_id}: Hot-removed seat '{seat_id}' at seq_{current_seq_id}."
            )
            return {
                "status": "success",
                "seat_id": seat_id,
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
        runtime = self.get_council(session_id)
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
            # Reopen council from AWAITING_REVIEW, COMPLETED, or PAUSED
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
            new_budget = float(value)
            await runtime.storage.update_session(
                session_id=session_id, budget_limit_usd=new_budget
            )
            runtime.metadata["budget_limit_usd"] = new_budget
            cost_summary = await runtime.storage.get_cost_summary(session_id=session_id)
            spent = float(cost_summary.get("total_cost_usd", 0.0))
            if runtime.metadata.get("status") == "BUDGET_PAUSED" and new_budget > spent:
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

            forked_sid = await runtime.storage.fork_session(
                session_id=session_id,
                target_seq_id=target_seq_id,
                new_session_id=new_sid,
                new_title=new_title,
                base_workspace_dir=self.workspaces_dir,
            )
            # Re-initialize runtime for the forked council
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

        else:
            raise ValueError(
                f"Unknown control action: '{action}'. Allowed: pause, resume, reopen, update_budget, fork."
            )

    async def drop_data_file(
        self, session_id: str, filename: str, content: Union[str, bytes]
    ) -> Dict[str, Any]:
        """Write a data file into /shared/ with auto-git commit authored by OBSERVER_DATA."""
        runtime = self.get_council(session_id)
        if not runtime:
            raise ValueError(f"Council '{session_id}' not found.")

        # Path traversal guard
        clean_name = filename.strip().lstrip("/")
        if clean_name.startswith("shared/"):
            clean_name = clean_name[len("shared/"):]
        safe_rel = Path(clean_name)
        dest_path = (runtime.shared_dir / safe_rel).resolve()
        try:
            dest_path.relative_to(runtime.shared_dir.resolve())
        except ValueError:
            raise ValueError(
                f"Security violation: path '{filename}' escapes /shared/ directory."
            )

        dest_path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            dest_path.write_bytes(content)
            size_bytes = len(content)
        else:
            text_str = str(content)
            dest_path.write_text(text_str, encoding="utf-8")
            size_bytes = len(text_str.encode("utf-8"))

        # Git commit stamped with OBSERVER_DATA
        commit_sha = await asyncio.to_thread(
            runtime.git_ledger.auto_commit,
            seat_id="OBSERVER_DATA",
            message=f"Observer data dropped: {safe_rel}",
        )

        # Log room event
        current_wave = runtime.engine._current_wave_ids.get(session_id, 0)
        drop_payload = {
            "message": f"[OBSERVER] Data file dropped: {filename}",
            "filename": str(safe_rel),
            "size_bytes": size_bytes,
            "commit_sha": commit_sha,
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
            "filename": str(safe_rel),
            "size_bytes": size_bytes,
            "commit_sha": commit_sha,
            "payload": drop_payload,
            "created_at": getattr(ev, "created_at", None),
        })

        return {
            "status": "success",
            "session_id": session_id,
            "filename": str(safe_rel),
            "size_bytes": size_bytes,
            "commit_sha": commit_sha,
        }

    # --------------------------------------------------------------------------
    # Direct Interactions & Telemetry Relays
    # --------------------------------------------------------------------------

    async def relay_user_dm(self, session_id: str, seat_id: str, content: str) -> bool:
        """Relay off-board private User DM directly to target seat."""
        runtime = self.get_council(session_id)
        if not runtime:
            return False
        await runtime.engine.send_user_dm(session_id, seat_id, content)
        return True

    async def broadcast_message(
        self,
        session_id: str,
        content: str,
        mentions: Optional[List[str]] = None,
    ) -> bool:
        """Broadcast message from Observer to the council public board."""
        runtime = self.get_council(session_id)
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
        """Reload paused/awaiting-review councils from workspaces directory on startup."""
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

            db_path = item / "council.db"
            if not db_path.exists():
                continue

            try:
                storage_probe = AsyncStorage(str(db_path), session_id=sid)
                sess = await storage_probe.get_session(sid)
                if not sess or getattr(sess, "status", "") not in recoverable_statuses:
                    continue

                runtime = await self._recover_council_from_dir(sid, item)
                if runtime:
                    status = runtime.metadata.get("status", "")
                    if status in recoverable_statuses:
                        self.councils[sid] = runtime
                        recovered_count += 1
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

        ipc_broker = IPCBroker(session_id=session_id, workspace_dir=ws_dir, db_path=db_path)
        await ipc_broker.start_general_socket()

        # Re-register sockets for all active seats and reset transient crash states
        seats = await storage.list_seats(session_id=session_id)
        for s in seats:
            if getattr(s, "status", "ACTIVE") == "ACTIVE":
                if getattr(s, "state", "PARKED") in ("THINKING", "EXECUTING", "QUEUED"):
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
            max_tool_steps_per_turn=8,
            debounce_ms=2000.0,
            max_concurrent_seats=max(4, len(seats)),
        )
        engine.council_manager = self
        engine.ipc_broker = ipc_broker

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
                        p = getattr(ev, "payload", {}) or {}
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
                "config": sess.config,
                "budget_limit_usd": sess.budget_limit_usd,
                "auto_close_on_handoff": bool(
                    getattr(sess, "auto_close_on_handoff", 0)
                ),
                "status": sess.status,
                "created_at": sess.created_at,
            },
        )
        return runtime

    # --------------------------------------------------------------------------
    # Graceful Shutdown
    # --------------------------------------------------------------------------

    async def shutdown_all(self) -> None:
        """Graceful shutdown of all active councils on SIGINT/SIGTERM."""
        logger.info(
            f"Shutting down all councils ({len(self.councils)} registered)..."
        )
        tasks = [
            self.end_council(sid, mode="graceful", generate_debrief=False)
            for sid in list(self.councils.keys())
        ]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self.councils.clear()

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
                target.relative_to(resolved_shared)
            except ValueError:
                logger.warning(f"Skipping initial file '{p_str}': escapes /shared/ directory.")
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
