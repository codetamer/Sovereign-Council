"""Sovereign Multi-Seat AI Council — Sovereign Event Loop Engine.

Implements:
1. Sovereign Event Loop: autonomous multi-seat coordination
2. Tick-0 Blind Opening: all seats awake in parallel with empty board
3. Strict Wake/Mention Routing Matrix:
   - General board post -> wakes whole council (excluding sender)
   - Directed board post -> wakes only @mentioned seats immediately
   - Private whisper -> wakes only recipients
   - Off-Board User DM -> wakes only target seat
   - Observer broadcast -> wakes whole council (or @mentioned)
   - pass_turn -> wakes nobody; transitions cleanly to PARKED
4. Micro-Batch Coalescing Window (1.5s - 3.0s):
   - Debounces incoming public posts to avoid wake storms
   - Flushes coalesced seats into synchronized parallel waves
5. Stale-Turn Protection:
   - Compiles prompt context from the latest SQLite seq_id right before model dispatch
6. Multi-Step Private Scratchpad Bursts:
   - Up to max_tool_steps_per_turn (default: 32) private tool calls per wake turn
7. Zero-Token Idle Parking:
   - Completely silent when parked; zero background LLM polling
8. v2.4 Non-Blocking Lifecycle Modes (mission / continuous / bounded) & Milestone Cards
   - Plus graceful compatibility for legacy in-flight CLOSING_WINDOW sessions
9. Dynamic Roster Locks & Zero-Token Bounce Guard for soft-removed seats
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import posixpath
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union

from orchestrator.context_builder import ContextBuilder, Event, SeatInfo
from orchestrator.providers import (
    LLMResponse,
    ToolCall,
    get_provider_adapter,
    parse_tool_arguments,
)
from orchestrator.tools import dispatch_tool, dispatch_tool_async
from orchestrator.watchdog import Watchdog

logger = logging.getLogger("council.engine")

_ORIG_DISPATCH_TOOL = dispatch_tool

_MEMORY_CHECKPOINT_RE = re.compile(
    r"<memory_checkpoint>(.*?)</memory_checkpoint>",
    re.DOTALL | re.IGNORECASE,
)
_FENCED_CODE_RE = re.compile(r"```.*?```", re.DOTALL)
_INLINE_CODE_RE = re.compile(r"`[^`\n]+`")
_MENTION_RE = re.compile(
    r"(?<![A-Za-z0-9._%+-])@([A-Za-z0-9_-]+)(?!(?:\.[A-Za-z0-9_])|[A-Za-z0-9_(/\-])"
)
NON_SEAT_CONTROL_MENTIONS = {
    "observer": "@observer",
    "user": "@observer",
    "human": "@observer",
    "coordinator": "@coordinator",
}


def _extract_body_mentions(text: str) -> List[str]:
    """Extract @mentions from prose while ignoring emails, decorators, and code spans."""
    if not text:
        return []
    scrubbed = _FENCED_CODE_RE.sub(" ", text)
    scrubbed = _INLINE_CODE_RE.sub(" ", scrubbed)
    return _MENTION_RE.findall(scrubbed)


_TRIVIAL_CHECKPOINT_RE = re.compile(r"^[\s.…*\-_`'\"()\[\]{}:;,!?]*$")
_OBJECTION_KW_RE = re.compile(
    r"\b(object(?:ing|ion|ed|s)?|disagree(?:d|s|ing|ment)?|not\s+ready|do\s+not\s+close|don'?t\s+close|cannot\s+close|veto(?:ed|ing|es)?|incomplete|unfinished)\b",
    re.I,
)
_NEGATION_PREFIX_RE = re.compile(
    r"\b(?:no|not|never|none|nothing|neither|without|zero|free\s+of|no\s+longer|resolved\s+all|cleared\s+all)\b(?:\s+\w+){0,2}\s+$",
    re.I,
)


def _is_meaningful_checkpoint(text: str) -> bool:
    """Return True if a checkpoint block contains real content (not '...' placeholders)."""
    stripped = (text or "").strip()
    if len(stripped) < 8:
        return False
    return not bool(_TRIVIAL_CHECKPOINT_RE.match(stripped))


def _reason_objects_to_close(reason: str) -> bool:
    """Return True if a pass_turn reason contains an un-negated objection to closing."""
    if not reason:
        return False
    for m in _OBJECTION_KW_RE.finditer(reason):
        kw = m.group(1).lower()
        # Inherently negative directives always count as objections
        if kw.startswith(("not ", "do not", "don't", "cannot")):
            return True
        prefix = reason[max(0, m.start() - 32):m.start()]
        if _NEGATION_PREFIX_RE.search(prefix):
            continue
        return True
    return False


def _strip_memory_checkpoints(text: str) -> Tuple[str, List[str]]:
    """Strip <memory_checkpoint>...</memory_checkpoint> blocks and return (clean_text, blocks)."""
    if not text:
        return "", []
    blocks: List[str] = []

    def _collect(match: re.Match[str]) -> str:
        inner = (match.group(1) or "").strip()
        if inner and _is_meaningful_checkpoint(inner):
            blocks.append(inner)
        return ""

    cleaned = _MEMORY_CHECKPOINT_RE.sub(_collect, text).strip()
    return cleaned, blocks


def _filter_public_artifact_paths(paths: Optional[Sequence[Any]]) -> List[str]:
    """Filter artifact_paths broadcast publicly to exclude private/traversal/host paths."""
    if not paths:
        return []
    safe: List[str] = []
    for raw in paths:
        if not isinstance(raw, str):
            continue
        cleaned = raw.strip().replace("\\", "/")
        if not cleaned:
            continue
        norm = posixpath.normpath(cleaned)
        if norm.startswith("/"):
            if norm.startswith("/workspace/shared/") or norm.startswith("/shared/"):
                if "/.git/" in f"{norm}/":
                    continue
                safe.append(cleaned)
            continue
        # Relative paths are assumed relative to /shared/ unless they escape or target private/
        if norm == ".." or norm.startswith("../") or norm == "private" or norm.startswith("private/"):
            continue
        if norm == ".git" or norm.startswith(".git/") or "/.git/" in f"{norm}/":
            continue
        safe.append(cleaned)
    return safe


@dataclass
class ClosingWindowState:
    """Tracks state during 1-tick closing consensus window."""
    session_id: str
    initiator_seat_id: str
    initiator_display_name: str
    summary: str
    artifact_paths: List[str] = field(default_factory=list)
    pending_seat_ids: Set[str] = field(default_factory=set)
    agreed_seat_ids: Set[str] = field(default_factory=set)
    wave_id: int = 0


class CouncilEngine:
    """Core asynchronous orchestrator for multi-seat AI councils."""

    def __init__(
        self,
        workspace_dir: Union[str, Path],
        storage: Any,
        sandbox_runner: Optional[Any] = None,
        git_ledger: Optional[Any] = None,
        event_broadcaster: Optional[Callable[[Dict[str, Any]], Any]] = None,
        max_tool_steps_per_turn: int = 32,
        debounce_ms: float = 2000.0,
        max_concurrent_seats: int = 4,
        handoff_callback: Optional[Callable[[str, Dict[str, Any]], Any]] = None,
        coordinator_callback: Optional[Callable[[str, Dict[str, Any]], Any]] = None,
    ):
        self.workspace_dir = Path(workspace_dir)
        self.storage = storage
        self.sandbox_runner = sandbox_runner
        self.git_ledger = git_ledger
        self.event_broadcaster = event_broadcaster
        self.max_tool_steps_per_turn = max_tool_steps_per_turn
        self.debounce_ms = debounce_ms
        self.semaphore = asyncio.Semaphore(max_concurrent_seats)
        self.handoff_callback = handoff_callback
        self.coordinator_callback = coordinator_callback
        self.council_manager: Optional[Any] = None
        self.coordinator: Optional[Any] = None
        self.ipc_broker: Optional[Any] = None

        # Concurrency & roster management locks
        self.roster_lock = asyncio.Lock()
        self._roster_locks: Dict[str, asyncio.Lock] = {}
        self._closing_locks: Dict[str, asyncio.Lock] = {}

        self.context_builder = ContextBuilder(workspace_dir=self.workspace_dir)
        self.watchdog = Watchdog(event_callback=self._handle_watchdog_event)

        # Active session runtime tracking
        self._session_tasks: Dict[str, asyncio.Task] = {}
        self._coalesce_queues: Dict[str, Set[str]] = {}
        self._paused_coalesce_queues: Dict[str, Set[str]] = {}
        self._coalesce_timer_tasks: Dict[str, asyncio.Task] = {}
        self._flush_tasks: Dict[str, Set[asyncio.Task]] = {}
        self._pause_events: Dict[str, asyncio.Event] = {}
        self._current_wave_ids: Dict[str, int] = {}
        self._active_wave_locks: Dict[str, asyncio.Lock] = {}

        # v2.1 Closing Window & Bounce Guard tracking
        self._closing_states: Dict[str, ClosingWindowState] = {}
        self._removed_seats: Dict[str, Set[str]] = {}
        self._active_seat_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self._queued_state_tasks: Dict[Tuple[str, str], asyncio.Task] = {}
        self._pending_wave_flushes: Dict[str, int] = {}
        self._defer_watchdog_sessions: Dict[str, int] = {}
        self._wave_posted_seats: Dict[Tuple[str, int], Set[str]] = {}
        self._wave_ineligible_close_seats: Dict[Tuple[str, int], Set[str]] = {}
        self._handoff_in_progress: Set[str] = set()
        self._budget_paused_notified: Set[str] = set()

    def _get_closing_lock(self, session_id: str) -> asyncio.Lock:
        """Return the per-session lock protecting CLOSING_WINDOW state transitions."""
        if session_id not in self._closing_locks:
            self._closing_locks[session_id] = asyncio.Lock()
        return self._closing_locks[session_id]

    def _track_flush_task(self, session_id: str, coro: Any) -> asyncio.Task:
        """Create and track a background wave-flush task for clean session cancellation."""
        task = asyncio.create_task(coro)
        bucket = self._flush_tasks.setdefault(session_id, set())
        bucket.add(task)

        def _cleanup(done_task: asyncio.Task, sid: str = session_id) -> None:
            tasks = self._flush_tasks.get(sid)
            if tasks is not None:
                tasks.discard(done_task)
                if not tasks:
                    self._flush_tasks.pop(sid, None)

        task.add_done_callback(_cleanup)
        return task

    def _pending_waves_count(self, session_id: str) -> int:
        """Count queued seats, in-flight wave flushes, and active debounce timers."""
        queued = len(self._coalesce_queues.get(session_id, set()))
        flushes = self._pending_wave_flushes.get(session_id, 0)
        timer = self._coalesce_timer_tasks.get(session_id)
        has_timer = 1 if (timer is not None and not timer.done()) else 0
        return queued + flushes + has_timer

    def prune_session_state(self, session_id: str, keep_wave_count: bool = True) -> None:
        """Prune per-session runtime dictionaries after teardown/shutdown."""
        self._coalesce_queues.pop(session_id, None)
        self._paused_coalesce_queues.pop(session_id, None)
        self._pending_wave_flushes.pop(session_id, None)
        self._defer_watchdog_sessions.pop(session_id, None)
        self._pause_events.pop(session_id, None)
        self._closing_states.pop(session_id, None)
        self._handoff_in_progress.discard(session_id)
        self._budget_paused_notified.discard(session_id)
        self._flush_tasks.pop(session_id, None)
        self._session_tasks.pop(session_id, None)
        self._coalesce_timer_tasks.pop(session_id, None)

        for key in [k for k in list(self._wave_posted_seats.keys()) if k[0] == session_id]:
            self._wave_posted_seats.pop(key, None)
        for key in [k for k in list(self._wave_ineligible_close_seats.keys()) if k[0] == session_id]:
            self._wave_ineligible_close_seats.pop(key, None)

        wave_lock = self._active_wave_locks.get(session_id)
        if wave_lock is None or not wave_lock.locked():
            self._active_wave_locks.pop(session_id, None)
        roster_lock = self._roster_locks.get(session_id)
        if roster_lock is None or not roster_lock.locked():
            self._roster_locks.pop(session_id, None)
        closing_lock = self._closing_locks.get(session_id)
        if closing_lock is None or not closing_lock.locked():
            self._closing_locks.pop(session_id, None)

        if not keep_wave_count:
            self._current_wave_ids.pop(session_id, None)
            self._removed_seats.pop(session_id, None)

    def cleanup_session_state(self, session_id: str, keep_wave_count: bool = True) -> None:
        """Public alias for prune_session_state() to clean runtime tracking dicts."""
        self.prune_session_state(session_id, keep_wave_count=keep_wave_count)

    async def cancel_session_tasks(self, session_id: str) -> None:
        """Cancel and await all active/queued/timer/flush tasks for a session."""
        to_await: List[asyncio.Task] = []

        sess_task = self._session_tasks.pop(session_id, None)
        if sess_task is not None and not sess_task.done():
            sess_task.cancel()
            to_await.append(sess_task)

        timer_task = self._coalesce_timer_tasks.pop(session_id, None)
        if timer_task is not None and not timer_task.done():
            timer_task.cancel()
            to_await.append(timer_task)

        for flush_task in list(self._flush_tasks.pop(session_id, set())):
            if flush_task is not None and not flush_task.done():
                flush_task.cancel()
                to_await.append(flush_task)

        for key in [k for k in list(self._active_seat_tasks.keys()) if k[0] == session_id]:
            t = self._active_seat_tasks.pop(key, None)
            if t is not None and not t.done():
                t.cancel()
                to_await.append(t)

        for key in [k for k in list(self._queued_state_tasks.keys()) if k[0] == session_id]:
            t = self._queued_state_tasks.pop(key, None)
            if t is not None and not t.done():
                t.cancel()
                to_await.append(t)

        if to_await:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*to_await, return_exceptions=True),
                    timeout=5.0,
                )
            except Exception:
                pass

        self.prune_session_state(session_id, keep_wave_count=True)

    async def shutdown(self) -> None:
        """Cancel and await all pending timers, flush tasks, and active seat turn tasks cleanly."""
        session_ids: Set[str] = set()
        session_ids.update(self._session_tasks.keys())
        session_ids.update(self._coalesce_timer_tasks.keys())
        session_ids.update(self._flush_tasks.keys())
        session_ids.update(self._coalesce_queues.keys())
        session_ids.update(self._paused_coalesce_queues.keys())
        session_ids.update(self._pause_events.keys())
        session_ids.update(self._closing_states.keys())
        session_ids.update(self._active_wave_locks.keys())
        session_ids.update(self._roster_locks.keys())
        session_ids.update(self._closing_locks.keys())
        session_ids.update(self._current_wave_ids.keys())
        session_ids.update(self._removed_seats.keys())
        session_ids.update(k[0] for k in self._active_seat_tasks.keys())
        session_ids.update(k[0] for k in self._queued_state_tasks.keys())

        for sid in list(session_ids):
            await self.cancel_session_tasks(sid)
            self.prune_session_state(sid, keep_wave_count=False)

        self._coalesce_timer_tasks.clear()
        self._active_seat_tasks.clear()
        self._queued_state_tasks.clear()
        self._flush_tasks.clear()
        self._session_tasks.clear()

    def get_roster_lock(self, session_id: Optional[str] = None) -> asyncio.Lock:
        """Return the roster lock for a session or the default engine roster lock."""
        if not session_id:
            return self.roster_lock
        if session_id not in self._roster_locks:
            self._roster_locks[session_id] = asyncio.Lock()
        return self._roster_locks[session_id]

    # -----------------------------------------------------------------------
    # Dynamic Seat State & Bounce Guard Queries
    # -----------------------------------------------------------------------

    def is_seat_removed(self, session_id: str, seat_id: str) -> bool:
        """Synchronously check whether a seat has been removed (for fast zero-cost bounce checks)."""
        clean_id = seat_id.lstrip("@")
        if session_id in self._removed_seats and clean_id in self._removed_seats[session_id]:
            return True
        sync_storage = getattr(self.storage, "sync", self.storage)
        if hasattr(sync_storage, "get_seat"):
            try:
                s = sync_storage.get_seat(clean_id, session_id=session_id)
                if s and getattr(s, "status", "ACTIVE") == "REMOVED":
                    self._removed_seats.setdefault(session_id, set()).add(clean_id)
                    return True
            except Exception as exc:
                logger.warning(
                    "is_seat_removed DB lookup failed for session=%s seat=%s: %s",
                    session_id, clean_id, exc,
                )
        return False

    async def _is_seat_active_async(self, seat_id: str, session_id: str) -> bool:
        """Asynchronously check whether a seat is active (not REMOVED)."""
        clean_id = seat_id.lstrip("@")
        if session_id in self._removed_seats and clean_id in self._removed_seats[session_id]:
            return False
        seat = await self._get_seat(clean_id, session_id)
        if not seat:
            return False
        if getattr(seat, "status", "ACTIVE") == "REMOVED":
            self._removed_seats.setdefault(session_id, set()).add(clean_id)
            return False
        return True

    def check_bounce(self, session_id: str, target_seat_id: str) -> Optional[Dict[str, Any]]:
        """Return zero-cost error payload if target_seat_id is removed, else None."""
        clean_id = target_seat_id.lstrip("@")
        if self.is_seat_removed(session_id, clean_id):
            return {
                "status": "error",
                "code": "SEAT_REMOVED",
                "error": f"{clean_id} is no longer in this council",
                "message": f"{clean_id} is no longer in this council",
            }
        return None

    def mark_seat_removed(self, session_id: str, seat_id: str) -> None:
        """Mark seat as removed in runtime cache and cancel its active turn task."""
        clean_id = seat_id.lstrip("@")
        self._removed_seats.setdefault(session_id, set()).add(clean_id)
        if session_id in self._coalesce_queues:
            self._coalesce_queues[session_id].discard(clean_id)
        if session_id in self._paused_coalesce_queues:
            self._paused_coalesce_queues[session_id].discard(clean_id)
        q_task = self._queued_state_tasks.pop((session_id, clean_id), None)
        if q_task and not q_task.done():
            q_task.cancel()
        task = self._active_seat_tasks.get((session_id, clean_id))
        if task and not task.done():
            task.cancel()

    async def remove_seat(self, session_id: str, seat_id: str, reason: str = "") -> Dict[str, Any]:
        """Hot-remove a seat: cancel active task, kill sandbox processes, set status='REMOVED', unlink socket."""
        clean_id = seat_id.lstrip("@")
        async with self.get_roster_lock(session_id):
            to_await: List[asyncio.Task] = []
            q_task = self._queued_state_tasks.pop((session_id, clean_id), None)
            if q_task and not q_task.done():
                q_task.cancel()
                to_await.append(q_task)
            active_task = self._active_seat_tasks.get((session_id, clean_id))
            if active_task and not active_task.done():
                active_task.cancel()
                to_await.append(active_task)

            self.mark_seat_removed(session_id, clean_id)

            if to_await:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*to_await, return_exceptions=True),
                        timeout=1.5,
                    )
                except Exception:
                    pass

            if hasattr(self.storage, "soft_remove_seat"):
                await self._storage_call(self.storage.soft_remove_seat, clean_id, session_id=session_id)
            elif hasattr(self.storage, "async_update_seat_state"):
                await self.storage.async_update_seat_state(clean_id, "PARKED", session_id=session_id)

            if hasattr(self, "sandbox_runner") and self.sandbox_runner and hasattr(self.sandbox_runner, "kill_seat_processes"):
                try:
                    res = self.sandbox_runner.kill_seat_processes(session_id, clean_id)
                    if inspect.isawaitable(res):
                        await res
                except Exception as e:
                    logger.error(f"Error killing sandbox processes for {clean_id}: {e}")

            if hasattr(self, "ipc_broker") and self.ipc_broker:
                preview_handler = getattr(self.ipc_broker, "preview_handler", None)
                if preview_handler and hasattr(preview_handler, "stop"):
                    try:
                        sig = inspect.signature(preview_handler.stop)
                        if "seat_id" in sig.parameters:
                            stop_res = preview_handler.stop(seat_id=clean_id)
                            if inspect.isawaitable(stop_res):
                                await stop_res
                    except Exception as e:
                        logger.debug(f"Error stopping preview server for {clean_id}: {e}")

                if hasattr(self.ipc_broker, "unregister_seat_socket"):
                    try:
                        res = self.ipc_broker.unregister_seat_socket(session_id, clean_id)
                        if inspect.isawaitable(res):
                            await res
                    except Exception as e:
                        logger.error(f"Error unregistering socket for {clean_id}: {e}")

            # Check if closing window pending seats need updating
            async with self._get_closing_lock(session_id):
                closing_state = self._closing_states.get(session_id)
                if closing_state:
                    closing_state.pending_seat_ids.discard(clean_id)
                    closing_state.agreed_seat_ids.discard(clean_id)
                    all_seats = await self._list_seats(session_id)
                    active_id_set = {
                        getattr(s, "id", "")
                        for s in all_seats
                        if getattr(s, "id", "")
                        and getattr(s, "status", "ACTIVE") != "REMOVED"
                        and not self.is_seat_removed(session_id, getattr(s, "id", ""))
                    }
                    closing_state.pending_seat_ids.intersection_update(active_id_set)
                    agreed_active = closing_state.agreed_seat_ids & active_id_set
                    if (
                        len(active_id_set) > 0
                        and len(closing_state.pending_seat_ids) == 0
                        and len(agreed_active) >= len(active_id_set)
                    ):
                        await self._complete_handoff(session_id, closing_state)
                    elif len(active_id_set) == 0:
                        self._closing_states.pop(session_id, None)

            ev = await self._log_event(
                session_id=session_id,
                wave_id=self._current_wave_ids.get(session_id, 0),
                seat_id=None,
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload={"message": f"[ROOM] Seat '{clean_id}' was removed from the council. {reason}".strip(), "action": "SEAT_REMOVED", "seat_id": clean_id},
            )
            await self._broadcast({
                "type": "SEAT_REMOVED",
                "session_id": session_id,
                "seat_id": clean_id,
                "reason": reason,
            })

            return {"status": "success", "seat_id": clean_id, "action": "SEAT_REMOVED"}

    # -----------------------------------------------------------------------
    # Session Lifecycle Controls
    # -----------------------------------------------------------------------

    async def _unpark_quiet_session(
        self,
        session_id: str,
        session: Optional[Any] = None,
        *,
        transition_to_running: bool = True,
    ) -> bool:
        """Reset cycle window counters when waking from QUIET_PARKED.

        Returns True if the session is within budget and ready to run (whether
        it was QUIET_PARKED or already in another non-budget-paused state).
        Returns False if the session is QUIET_PARKED and over its hard budget.
        """
        sess = session if session is not None else await self._get_session(session_id)
        if not sess or getattr(sess, "status", "RUNNING") != "QUIET_PARKED":
            return True

        current_cost = float(getattr(sess, "total_cost_usd", 0.0) or 0.0)
        budget_limit = float(getattr(sess, "budget_limit_usd", 10.0) or 0.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            return False

        cur_w = self._current_wave_ids.get(session_id, 0)
        if hasattr(self.storage, "update_session"):
            try:
                await self._storage_call(
                    self.storage.update_session,
                    session_id=session_id,
                    cycle_start_wave=cur_w,
                    cycle_start_cost_usd=current_cost,
                )
            except Exception as exc:
                logger.debug(f"Could not reset cycle counters for {session_id}: {exc}")

        if transition_to_running:
            if session_id not in self._pause_events:
                self._pause_events[session_id] = asyncio.Event()
            self._pause_events[session_id].set()
            await self._update_session_status(session_id, "RUNNING")
            await self._broadcast({"type": "SESSION_STATUS", "session_id": session_id, "status": "RUNNING"})
        return True

    async def start_session(self, session_id: str) -> bool:
        """Start, resume, or unpause a council session."""
        session = await self._get_session(session_id)
        if not session:
            logger.error(f"Cannot start session {session_id}: not found in storage.")
            return False

        prev_status = getattr(session, "status", "PAUSED")
        if prev_status in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
            logger.warning(f"Cannot start session {session_id}: status is terminal/review ({prev_status}).")
            return False

        current_cost = float(getattr(session, "total_cost_usd", 0.0) or 0.0)
        budget_limit = float(getattr(session, "budget_limit_usd", 10.0) or 0.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            if session_id in self._pause_events:
                self._pause_events[session_id].clear()
            if prev_status != "BUDGET_PAUSED":
                await self.watchdog.evaluate(session_id, self.storage)
                self._budget_paused_notified.add(session_id)
            else:
                await self._sync_budget_paused_state(session_id, current_cost, budget_limit)
            return False

        # Reset cycle window when waking from QUIET_PARKED (only after budget passes)
        if prev_status == "QUIET_PARKED":
            await self._unpark_quiet_session(session_id, session=session, transition_to_running=False)

        self._budget_paused_notified.discard(session_id)
        self._handoff_in_progress.discard(session_id)

        # Ensure pause event is set
        if session_id not in self._pause_events:
            self._pause_events[session_id] = asyncio.Event()
        self._pause_events[session_id].set()

        if session_id not in self._active_wave_locks:
            self._active_wave_locks[session_id] = asyncio.Lock()

        # Update session status in storage to RUNNING
        await self._update_session_status(session_id, "RUNNING")
        await self._broadcast({"type": "SESSION_STATUS", "session_id": session_id, "status": "RUNNING"})

        # Initialize wave counter
        if session_id not in self._current_wave_ids:
            self._current_wave_ids[session_id] = 0

        # Re-arm any coalesced wakes preserved across pause_session
        paused_queued = self._paused_coalesce_queues.pop(session_id, set())
        if paused_queued:
            valid_paused = {sid for sid in paused_queued if sid and not self.is_seat_removed(session_id, sid)}
            if valid_paused:
                self._coalesce_queues.setdefault(session_id, set()).update(valid_paused)

        # Check if session needs Tick-0 Blind Opening
        events = await self._get_events(session_id)
        has_user_posts = any(
            getattr(e, "event_type", "") in ("BOARD_POST", "WHISPER", "THOUGHT", "TOOL_CALL")
            for e in events
        )

        if not has_user_posts and self._current_wave_ids[session_id] == 0:
            logger.info(f"Session {session_id}: Triggering Tick-0 Blind Opening for all seats.")
            seats = await self._list_seats(session_id)
            all_seat_ids = [
                getattr(s, "id", "")
                for s in seats
                if getattr(s, "id", "") and not self.is_seat_removed(session_id, getattr(s, "id", ""))
            ]
            # Queue all active seats to wake in parallel with empty board
            self._coalesce_queues.setdefault(session_id, set()).update(all_seat_ids)
            self._track_flush_task(session_id, self._flush_coalesced_wave(session_id))
        elif self._coalesce_queues.get(session_id):
            timer = self._coalesce_timer_tasks.get(session_id)
            if timer is None or timer.done():
                self._track_flush_task(session_id, self._flush_coalesced_wave(session_id))
        else:
            # Explicit resume/reopen with no queued seats: defer quiet-room park so session stays RUNNING
            logger.debug(f"Session {session_id} started/resumed cleanly (prev_status={prev_status}); deferring quiet-room park.")

        return True

    async def pause_session(self, session_id: str) -> None:
        """Pause a running council session and preserve pending wakes cleanly."""
        if session_id in self._pause_events:
            self._pause_events[session_id].clear()

        # Cancel any pending coalesce timer
        timer = self._coalesce_timer_tasks.pop(session_id, None)
        if timer and not timer.done():
            timer.cancel()

        # Cancel any pending QUEUED state writes for this session
        for key in [k for k in list(self._queued_state_tasks.keys()) if k[0] == session_id]:
            q_task = self._queued_state_tasks.pop(key, None)
            if q_task and not q_task.done():
                q_task.cancel()

        # Clear _coalesce_queues so pending_waves_count drops to 0 while paused, preserving for resume
        queued = self._coalesce_queues.pop(session_id, set())
        if queued:
            valid_queued = {sid for sid in queued if sid and not self.is_seat_removed(session_id, sid)}
            if valid_queued:
                self._paused_coalesce_queues.setdefault(session_id, set()).update(valid_queued)

        await self._update_session_status(session_id, "PAUSED")
        await self._broadcast({"type": "SESSION_STATUS", "session_id": session_id, "status": "PAUSED"})
        logger.info(f"Session {session_id} paused.")

    async def step_session(self, session_id: str, count: int = 1) -> None:
        """Execute a fixed number of waves and pause."""
        if count <= 0:
            return
        session = await self._get_session(session_id)
        if not session:
            return

        prev_status = getattr(session, "status", "PAUSED")
        if prev_status in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
            return

        current_cost = float(getattr(session, "total_cost_usd", 0.0) or 0.0)
        budget_limit = float(getattr(session, "budget_limit_usd", 10.0) or 0.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            if prev_status != "BUDGET_PAUSED":
                await self.watchdog.evaluate(session_id, self.storage)
                self._budget_paused_notified.add(session_id)
            else:
                await self._sync_budget_paused_state(session_id, current_cost, budget_limit)
            return

        # Reset cycle window when waking from QUIET_PARKED (only after budget passes)
        if prev_status == "QUIET_PARKED":
            await self._unpark_quiet_session(session_id, session=session, transition_to_running=False)

        self._budget_paused_notified.discard(session_id)
        if session_id not in self._pause_events:
            self._pause_events[session_id] = asyncio.Event()
        self._pause_events[session_id].set()

        # Cancel any pending debounce timer and re-arm paused wakes for stepping
        timer = self._coalesce_timer_tasks.pop(session_id, None)
        if timer and not timer.done():
            timer.cancel()
        paused_queued = self._paused_coalesce_queues.pop(session_id, set())
        if paused_queued:
            self._coalesce_queues.setdefault(session_id, set()).update(paused_queued)

        lock = self._active_wave_locks.setdefault(session_id, asyncio.Lock())
        await self._update_session_status(session_id, "RUNNING")

        held_pending = False
        if count > 1:
            self._pending_wave_flushes[session_id] = self._pending_wave_flushes.get(session_id, 0) + 1
            held_pending = True

        try:
            for wave_idx in range(count):
                if wave_idx > 0:
                    cur_sess = await self._get_session(session_id)
                    cur_status = getattr(cur_sess, "status", "RUNNING") if cur_sess else "TERMINATED"
                    if cur_status in ("PAUSED", "BUDGET_PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
                        break
                    if cur_sess and not self.watchdog.check_budget_limit(
                        float(getattr(cur_sess, "total_cost_usd", 0.0) or 0.0),
                        float(getattr(cur_sess, "budget_limit_usd", 10.0) or 0.0),
                    ):
                        break

                if held_pending and wave_idx == count - 1:
                    rem = self._pending_wave_flushes.get(session_id, 1) - 1
                    if rem <= 0:
                        self._pending_wave_flushes.pop(session_id, None)
                    else:
                        self._pending_wave_flushes[session_id] = rem
                    held_pending = False

                async with lock:
                    queued_seats = [
                        sid for sid in self._coalesce_queues.get(session_id, set())
                        if not self.is_seat_removed(session_id, sid)
                    ]
                    if not queued_seats:
                        # If no queued seats, wake all active parked seats
                        seats = await self._list_seats(session_id)
                        queued_seats = [
                            getattr(s, "id", "")
                            for s in seats
                            if getattr(s, "id", "")
                            and getattr(s, "status", "ACTIVE") != "REMOVED"
                            and not self.is_seat_removed(session_id, getattr(s, "id", ""))
                        ]

                    self._coalesce_queues.pop(session_id, None)
                    if queued_seats:
                        await self._execute_wave(session_id, queued_seats)
        finally:
            if held_pending:
                rem = self._pending_wave_flushes.get(session_id, 1) - 1
                if rem <= 0:
                    self._pending_wave_flushes.pop(session_id, None)
                else:
                    self._pending_wave_flushes[session_id] = rem

        latest_session = await self._get_session(session_id)
        latest_status = getattr(latest_session, "status", "RUNNING") if latest_session else "RUNNING"
        if latest_status == "RUNNING":
            await self.pause_session(session_id)

    # -----------------------------------------------------------------------
    # External Injections (User DMs & Observer Broadcasts)
    # -----------------------------------------------------------------------

    async def send_user_dm(self, session_id: str, target_seat_id: str, message: str) -> None:
        """Send off-board 1-on-1 private message from Observer to target seat.
        
        Wakes strictly the target seat without posting to the board.
        """
        seats = await self._list_seats(session_id)
        seat_infos = [self._to_seat_info(s) for s in seats]
        clean_target = self._resolve_seat_id(target_seat_id, seat_infos)
        if not clean_target or self.is_seat_removed(session_id, clean_target):
            logger.warning(f"send_user_dm blocked by Bounce Guard: {clean_target or target_seat_id} is REMOVED.")
            return

        session = await self._get_session(session_id)
        if session and getattr(session, "status", "RUNNING") == "QUIET_PARKED":
            await self._unpark_quiet_session(session_id, session=session, transition_to_running=True)

        payload = {"message": message, "from": "Observer"}
        event = await self._log_event(
            session_id=session_id,
            wave_id=self._current_wave_ids.get(session_id, 0),
            seat_id="Observer",
            event_type="USER_DM",
            visibility="USER_DM",
            target_seats=[clean_target],
            payload=payload,
        )
        logger.info(f"User DM logged to {clean_target} at seq_{getattr(event, 'seq_id', 0)}")
        await self._broadcast({
            "type": "USER_DM",
            "session_id": session_id,
            "target_seat": clean_target,
            "message": message,
            "seq_id": getattr(event, "seq_id", 0),
        })

        # Wakes ONLY target seat
        self.queue_seat_wake(session_id, [clean_target])

    async def broadcast_observer_post(
        self,
        session_id: str,
        message: str,
        mentions: Optional[List[str]] = None,
    ) -> None:
        """Broadcast message from Observer to the public council board."""
        mentions = mentions or []
        seats = await self._list_seats(session_id)
        seat_infos = [self._to_seat_info(s) for s in seats]

        session = await self._get_session(session_id)
        if session and getattr(session, "status", "RUNNING") == "QUIET_PARKED":
            await self._unpark_quiet_session(session_id, session=session, transition_to_running=True)

        routing = self._resolve_post_routing(
            session_id=session_id,
            sender_id="Observer",
            msg=message,
            raw_mentions=mentions,
            seat_infos=seat_infos,
        )
        stored_mentions = routing["stored_mentions"]
        if routing["invalid_targets"]:
            logger.warning(
                f"Observer broadcast in {session_id} ignored unknown mention(s): {routing['invalid_targets']}"
            )
        if routing["bounce_target"]:
            logger.warning(
                f"Observer broadcast in {session_id} skipped removed seat mention: {routing['bounce_target']}"
            )

        payload: Dict[str, Any] = {"message": message, "mentions": stored_mentions, "from": "Observer"}
        if routing["invalid_targets"]:
            payload["ignored_unknown_mentions"] = routing["invalid_targets"]
        event = await self._log_event(
            session_id=session_id,
            wave_id=self._current_wave_ids.get(session_id, 0),
            seat_id="Observer",
            event_type="OBSERVER_POST",
            visibility="PUBLIC",
            target_seats=stored_mentions,
            payload=payload,
        )
        await self._broadcast({
            "type": "OBSERVER_POST",
            "session_id": session_id,
            "message": message,
            "mentions": stored_mentions,
            "seq_id": getattr(event, "seq_id", 0),
        })

        # Routing: strictly wake active seats resolved by _resolve_post_routing (no phantom QUEUED seats)
        if routing["wake_targets"]:
            self.queue_seat_wake(session_id, routing["wake_targets"])

    # -----------------------------------------------------------------------
    # Micro-Batch Coalescing & Wave Scheduling
    # -----------------------------------------------------------------------

    def queue_seat_wake(self, session_id: str, seat_ids: Sequence[str]) -> None:
        """Add seats to the micro-batch coalescing queue and debounce the wave.
        
        Strictly filters out REMOVED seats so they are never queued or woken.
        """
        clean_ids = []
        for s in seat_ids:
            if not s:
                continue
            raw_lower = str(s).strip().lower()
            clean_s = str(s).strip().lstrip("@")
            clean_lower = clean_s.lower()
            if raw_lower in ("@all", "all") or clean_lower in NON_SEAT_CONTROL_MENTIONS:
                continue
            if self.is_seat_removed(session_id, clean_s):
                logger.info(f"Bounce Guard: seat '{clean_s}' is REMOVED; skipping wake.")
                continue
            clean_ids.append(clean_s)

        if not clean_ids:
            return

        pause_event = self._pause_events.get(session_id)
        is_paused = pause_event is not None and not pause_event.is_set()
        if is_paused:
            self._paused_coalesce_queues.setdefault(session_id, set()).update(clean_ids)
            return

        if session_id not in self._coalesce_queues:
            self._coalesce_queues[session_id] = set()

        self._coalesce_queues[session_id].update(clean_ids)

        # Mark non-running seats as QUEUED in storage & UI (never clobber active THINKING/EXECUTING seats mid-wave)
        for sid in clean_ids:
            key = (session_id, sid)
            active_task = self._active_seat_tasks.get(key)
            if active_task is not None and not active_task.done():
                continue
            prev_task = self._queued_state_tasks.get(key)
            if prev_task and not prev_task.done():
                prev_task.cancel()
            self._queued_state_tasks[key] = asyncio.create_task(
                self._update_seat_state(sid, "QUEUED", session_id)
            )

        # Reset or schedule debounce timer
        if session_id in self._coalesce_timer_tasks:
            self._coalesce_timer_tasks[session_id].cancel()

        self._coalesce_timer_tasks[session_id] = asyncio.create_task(
            self._debounce_and_flush(session_id)
        )

    async def _debounce_and_flush(self, session_id: str) -> None:
        """Wait for micro-batch debounce window, then flush coalesced wave."""
        try:
            delay_sec = max(0.1, self.debounce_ms / 1000.0)
            await asyncio.sleep(delay_sec)

            # Clear timer reference once sleep completes so watchdog doesn't count finished timer
            current_task = asyncio.current_task()
            if self._coalesce_timer_tasks.get(session_id) is current_task:
                self._coalesce_timer_tasks.pop(session_id, None)

            # Check if session is paused
            pause_event = self._pause_events.get(session_id)
            if pause_event and not pause_event.is_set():
                return

            await self._flush_coalesced_wave(session_id)
        except asyncio.CancelledError:
            pass

    async def _flush_coalesced_wave(self, session_id: str) -> None:
        """Flush the queued seats into an active parallel wave."""
        self._pending_wave_flushes[session_id] = self._pending_wave_flushes.get(session_id, 0) + 1
        need_watchdog = False
        try:
            # Acquire wave lock FIRST so concurrent wakes coalesce cleanly into the next wave
            lock = self._active_wave_locks.setdefault(session_id, asyncio.Lock())
            async with lock:
                pause_event = self._pause_events.get(session_id)
                if pause_event and not pause_event.is_set():
                    return

                session = await self._get_session(session_id)
                if session and getattr(session, "status", "RUNNING") in ("PAUSED", "BUDGET_PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
                    return

                raw_seats = list(self._coalesce_queues.pop(session_id, set()))
                seats_to_wake = []
                for sid in raw_seats:
                    if await self._is_seat_active_async(sid, session_id):
                        seats_to_wake.append(sid)

                if not seats_to_wake:
                    need_watchdog = True
                else:
                    defer_map = self._defer_watchdog_sessions
                    defer_map[session_id] = defer_map.get(session_id, 0) + 1
                    try:
                        await self._execute_wave(session_id, seats_to_wake)
                    finally:
                        rem_defer = defer_map.get(session_id, 1) - 1
                        if rem_defer <= 0:
                            defer_map.pop(session_id, None)
                        else:
                            defer_map[session_id] = rem_defer
                    need_watchdog = True
        finally:
            remaining = self._pending_wave_flushes.get(session_id, 1) - 1
            if remaining <= 0:
                self._pending_wave_flushes.pop(session_id, None)
            else:
                self._pending_wave_flushes[session_id] = remaining

        if need_watchdog:
            await self._run_watchdog(session_id)

    # -----------------------------------------------------------------------
    # Wave & Seat Turn Execution
    # -----------------------------------------------------------------------

    def _mark_wave_seat_ineligible(self, session_id: str, wave_id: int, seat_id: str) -> None:
        """Mark a seat as ineligible for silent closing-window concurrence in this wave."""
        bucket = self._wave_ineligible_close_seats.get((session_id, wave_id))
        if bucket is not None:
            bucket.add(seat_id)

    async def _execute_wave(self, session_id: str, seat_ids: List[str]) -> None:
        """Execute a wave of parallel seat turns with concurrency control."""
        # Filter active seats only
        active_seat_ids = [sid for sid in seat_ids if not self.is_seat_removed(session_id, sid)]
        if not active_seat_ids:
            return

        # Check budget limit and session status before firing wave
        session = await self._get_session(session_id)
        if not session:
            return
        status_str = getattr(session, "status", "RUNNING")
        if status_str in ("BUDGET_PAUSED", "PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
            return

        current_cost = float(getattr(session, "total_cost_usd", 0.0) or 0.0)
        budget_limit = float(getattr(session, "budget_limit_usd", 10.0) or 0.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            await self._sync_budget_paused_state(session_id, current_cost, budget_limit)
            return

        self._current_wave_ids[session_id] = self._current_wave_ids.get(session_id, 0) + 1
        wave_id = self._current_wave_ids[session_id]

        logger.info(f"Session {session_id}: Starting Wave {wave_id} with seats: {active_seat_ids}")
        await self._broadcast({
            "type": "WAVE_START",
            "session_id": session_id,
            "wave_id": wave_id,
            "woken_seats": active_seat_ids,
        })

        # Launch turns in parallel bounded by semaphore
        self._wave_posted_seats[(session_id, wave_id)] = set()
        self._wave_ineligible_close_seats[(session_id, wave_id)] = set()
        tasks = [
            self._execute_seat_turn_guarded(session_id, sid, wave_id)
            for sid in active_seat_ids
        ]
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            posted_in_wave = self._wave_posted_seats.pop((session_id, wave_id), set())
            ineligible_in_wave = self._wave_ineligible_close_seats.pop((session_id, wave_id), set())

        logger.info(f"Session {session_id}: Finished Wave {wave_id}.")
        await self._broadcast({
            "type": "WAVE_FINISH",
            "session_id": session_id,
            "wave_id": wave_id,
        })

        # Check closing window consensus after wave execution:
        # Only evaluate silent concurrence in waves strictly AFTER the closing ticket was issued,
        # and NEVER mark errored, tool-step-exhausted, aborted, or posting seats as agreeing.
        async with self._get_closing_lock(session_id):
            closing_state = self._closing_states.get(session_id)
            if closing_state and wave_id > closing_state.wave_id:
                sess = await self._get_session(session_id)
                if sess and getattr(sess, "status", "") == "CLOSING_WINDOW":
                    all_seats = await self._list_seats(session_id)
                    seat_state_map = {
                        getattr(s, "id", ""): str(getattr(s, "state", "PARKED")).upper()
                        for s in all_seats
                        if getattr(s, "id", "")
                    }
                    active_ids_now = {
                        getattr(s, "id", "")
                        for s in all_seats
                        if getattr(s, "id", "")
                        and getattr(s, "status", "ACTIVE") != "REMOVED"
                        and not self.is_seat_removed(session_id, getattr(s, "id", ""))
                    }
                    for sid in active_seat_ids:
                        if (
                            sid in active_ids_now
                            and sid in closing_state.pending_seat_ids
                            and sid not in posted_in_wave
                            and sid not in ineligible_in_wave
                            and seat_state_map.get(sid) != "ERROR"
                        ):
                            closing_state.agreed_seat_ids.add(sid)
                            closing_state.pending_seat_ids.discard(sid)

                    closing_state.pending_seat_ids.intersection_update(active_ids_now)
                    for aid in active_ids_now:
                        if aid not in closing_state.agreed_seat_ids:
                            closing_state.pending_seat_ids.add(aid)

                    agreed_active = closing_state.agreed_seat_ids & active_ids_now
                    if (
                        len(active_ids_now) > 0
                        and len(closing_state.pending_seat_ids) == 0
                        and len(agreed_active) >= len(active_ids_now)
                    ):
                        await self._complete_handoff(session_id, closing_state)

        # Run watchdog evaluation after wave completion (deferred to caller when inside _flush_coalesced_wave)
        if not getattr(self, "_defer_watchdog_sessions", {}).get(session_id, 0):
            await self._run_watchdog(session_id)

    async def _execute_seat_turn_guarded(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a seat turn guarded by concurrency semaphore."""
        if self.is_seat_removed(session_id, seat_id):
            logger.info(f"Skipping turn for removed seat {seat_id} in session {session_id}")
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        current_task = asyncio.current_task()
        if current_task:
            self._active_seat_tasks[(session_id, seat_id)] = current_task

        try:
            async with self.semaphore:
                await self._execute_seat_turn(session_id, seat_id, wave_id)
        except asyncio.CancelledError:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            logger.info(f"Turn for seat {seat_id} cancelled (likely removed mid-session).")
        except Exception as e:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            err_summary = f"{type(e).__name__}: {str(e)[:400]}"
            logger.error(f"Error in turn for seat {seat_id} (wave {wave_id}): {e}", exc_info=True)
            try:
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="SYSTEM_NOTE",
                    visibility="PUBLIC",
                    payload={
                        "content": f"Seat '{seat_id}' turn failed with {err_summary}",
                        "error": err_summary,
                        "seat_id": seat_id,
                    },
                )
            except Exception as log_err:
                logger.error(f"Failed to log error SYSTEM_NOTE for seat {seat_id}: {log_err}")
            await self._update_seat_state(seat_id, "ERROR", session_id, error=err_summary)
        finally:
            if current_task is None or self._active_seat_tasks.get((session_id, seat_id)) is current_task:
                self._active_seat_tasks.pop((session_id, seat_id), None)

    def _resolve_seat_id(self, identifier: str, seat_infos: Sequence[SeatInfo]) -> str:
        """Resolve a seat identifier or display_name (with optional @) to canonical seat_id."""
        clean = str(identifier or "").strip().lstrip("@")
        if not clean:
            return ""
        for s in seat_infos:
            if s.id == clean:
                return s.id
        clean_lower = clean.lower()
        for s in seat_infos:
            if s.id.lower() == clean_lower:
                return s.id
        for s in seat_infos:
            dn = (s.display_name or "").strip().lower()
            if dn and (dn == clean_lower or dn.replace(" ", "_") == clean_lower or dn.replace(" ", "-") == clean_lower):
                return s.id
        return clean

    def _resolve_post_routing(
        self,
        session_id: str,
        sender_id: str,
        msg: str,
        raw_mentions: Sequence[Any],
        seat_infos: Sequence[SeatInfo],
    ) -> Dict[str, Any]:
        """Resolve bounce guard, @observer/@coordinator non-waking mentions, and peer wake targets."""
        active_id_set = {s.id for s in seat_infos if not self.is_seat_removed(session_id, s.id)}
        all_active_peers = [
            s.id for s in seat_infos
            if s.id != sender_id and not self.is_seat_removed(session_id, s.id)
        ]
        peer_targets: List[str] = []
        control_targets: List[str] = []
        has_all = False
        bounce_target: Optional[str] = None

        has_explicit_mentions = any(str(m or "").strip() for m in (raw_mentions or []))
        invalid_explicit_targets: List[str] = []
        self_only_explicit = False
        self_only_prose = False

        def _process_token(raw_tok: Any, from_explicit: bool) -> Optional[str]:
            nonlocal has_all, self_only_explicit, self_only_prose
            tok_str = str(raw_tok or "").strip()
            if not tok_str:
                return None
            clean = tok_str.lstrip("@")
            low = clean.lower()
            if not low:
                return None
            if low == "all":
                has_all = True
                return None
            ctrl = NON_SEAT_CONTROL_MENTIONS.get(low)
            if ctrl:
                if ctrl not in control_targets:
                    control_targets.append(ctrl)
                return None
            if self.is_seat_removed(session_id, clean):
                return clean
            resolved = self._resolve_seat_id(clean, seat_infos)
            if self.is_seat_removed(session_id, resolved):
                return resolved
            if resolved == sender_id:
                if from_explicit:
                    self_only_explicit = True
                else:
                    self_only_prose = True
                return None
            if resolved in active_id_set:
                if resolved not in peer_targets:
                    peer_targets.append(resolved)
            elif from_explicit:
                if resolved not in invalid_explicit_targets:
                    invalid_explicit_targets.append(resolved)
            return None

        for m in raw_mentions or []:
            b = _process_token(m, from_explicit=True)
            if b:
                bounce_target = b
                break

        if not bounce_target:
            for bm in _extract_body_mentions(msg):
                if has_explicit_mentions:
                    # Privacy/routing contract: when explicit mentions are supplied,
                    # scan body prose ONLY for bounce-guard (removed seats).
                    clean_bm = str(bm or "").strip().lstrip("@")
                    if not clean_bm or clean_bm.lower() == "all" or clean_bm.lower() in NON_SEAT_CONTROL_MENTIONS:
                        continue
                    resolved_bm = self._resolve_seat_id(clean_bm, seat_infos)
                    if self.is_seat_removed(session_id, clean_bm):
                        bounce_target = clean_bm
                        break
                    if self.is_seat_removed(session_id, resolved_bm):
                        bounce_target = resolved_bm
                        break
                else:
                    b = _process_token(bm, from_explicit=False)
                    if b:
                        bounce_target = b
                        break

        stored_mentions: List[str] = []
        if has_all:
            stored_mentions.append("@all")
        for p in peer_targets:
            if p not in stored_mentions:
                stored_mentions.append(p)
        for c in control_targets:
            if c not in stored_mentions:
                stored_mentions.append(c)

        invalid_recipient = (
            has_explicit_mentions
            and not has_all
            and not control_targets
            and not peer_targets
            and (bool(invalid_explicit_targets) or self_only_explicit)
        )

        if has_all:
            wake_targets = all_active_peers
        elif peer_targets:
            wake_targets = [p for p in peer_targets if p in active_id_set]
        elif control_targets:
            # Upward report strictly to @observer / @coordinator: wake ZERO peers
            wake_targets = []
        elif invalid_recipient:
            wake_targets = []
        elif not has_explicit_mentions and self_only_prose:
            # Self-mention in prose with no peer/@all/control targets: do not wake whole council
            wake_targets = []
        else:
            wake_targets = all_active_peers

        return {
            "bounce_target": bounce_target,
            "stored_mentions": stored_mentions,
            "control_targets": control_targets,
            "wake_targets": wake_targets,
            "invalid_recipient": invalid_recipient,
            "invalid_targets": invalid_explicit_targets,
            "self_only_prose": self_only_prose,
            "active_peer_ids": all_active_peers,
        }

    async def _publish_board_post_ex(
        self,
        *,
        session_id: str,
        wave_id: int,
        seat_id: str,
        message: str,
        raw_mentions: Sequence[Any],
        seat_infos: Sequence[SeatInfo],
        cost_kwargs: Dict[str, Any],
    ) -> Tuple[Optional[str], bool, int]:
        """Validate bounce guard, log & broadcast BOARD_POST, emit @coordinator badge if tagged, and queue wakes.

        Returns (bounce_target, posted_ok, seq_id).
        """
        routing = self._resolve_post_routing(
            session_id=session_id,
            sender_id=seat_id,
            msg=message,
            raw_mentions=raw_mentions,
            seat_infos=seat_infos,
        )
        if routing["bounce_target"]:
            return routing["bounce_target"], False, 0

        stored_mentions = routing["stored_mentions"]
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="BOARD_POST",
            visibility="PUBLIC",
            target_seats=stored_mentions,
            payload={"message": message, "mentions": stored_mentions},
            **cost_kwargs,
        )
        seq_id = getattr(ev, "seq_id", 0)
        await self._broadcast({
            "type": "BOARD_POST",
            "session_id": session_id,
            "seat_id": seat_id,
            "message": message,
            "mentions": stored_mentions,
            "seq_id": seq_id,
        })
        if "@coordinator" in routing["control_targets"]:
            await self._broadcast({
                "type": "COORDINATOR_MENTION",
                "session_id": session_id,
                "seat_id": seat_id,
                "message": message[:240],
                "seq_id": seq_id,
            })
        if (session_id, wave_id) in self._wave_posted_seats:
            self._wave_posted_seats[(session_id, wave_id)].add(seat_id)
        if routing["wake_targets"]:
            self.queue_seat_wake(session_id, routing["wake_targets"])
        return None, True, seq_id

    async def _publish_board_post(
        self,
        *,
        session_id: str,
        wave_id: int,
        seat_id: str,
        message: str,
        raw_mentions: Sequence[Any],
        seat_infos: Sequence[SeatInfo],
        cost_kwargs: Dict[str, Any],
    ) -> Tuple[Optional[str], bool]:
        """Backward-compatible 2-tuple wrapper around _publish_board_post_ex()."""
        bounce_target, posted_ok, _seq_id = await self._publish_board_post_ex(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            message=message,
            raw_mentions=raw_mentions,
            seat_infos=seat_infos,
            cost_kwargs=cost_kwargs,
        )
        return bounce_target, posted_ok

    async def _get_git_head_async(self) -> Optional[str]:
        """Retrieve Git HEAD SHA without blocking the asyncio event loop."""
        if not self.git_ledger:
            return None
        try:
            fn = None
            if hasattr(self.git_ledger, "get_head_commit"):
                fn = self.git_ledger.get_head_commit
            elif hasattr(self.git_ledger, "get_head_sha"):
                fn = self.git_ledger.get_head_sha
            if fn is None:
                return None
            if inspect.iscoroutinefunction(fn):
                return await fn()
            res = await asyncio.to_thread(fn)
            if inspect.isawaitable(res):
                return await res
            return res
        except Exception:
            return None

    async def _build_prompt_package_async(
        self,
        target_info: SeatInfo,
        seat_infos: Sequence[SeatInfo],
        objective: str,
        events: Sequence[Event],
        wave_id: int,
        git_head: Optional[str],
        max_context_tokens: Optional[int] = None,
        session: Optional[Any] = None,
        session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Build prompt package off the event loop so workspace hashing never stalls asyncio."""
        kwargs: Dict[str, Any] = {
            "target_seat": target_info,
            "all_seats": seat_infos,
            "objective": objective,
            "events": events,
            "wave_id": wave_id,
            "git_head_sha": git_head,
        }
        try:
            sig = inspect.signature(self.context_builder.build_prompt_package)
            if max_context_tokens and "max_context_tokens" in sig.parameters:
                kwargs["max_context_tokens"] = int(max_context_tokens)
            if "exclusive_checkpoint" in sig.parameters:
                kwargs["exclusive_checkpoint"] = True
            resolved_sid = session_id or (getattr(session, "id", None) if session is not None else None)
            if resolved_sid and "session_id" in sig.parameters:
                kwargs["session_id"] = str(resolved_sid)
            if session is not None:
                mode = (getattr(session, "lifecycle_mode", None) or "").strip().lower()
                if mode and "lifecycle_mode" in sig.parameters:
                    kwargs["lifecycle_mode"] = mode
                if "active_caps" in sig.parameters:
                    kwargs["active_caps"] = {
                        "max_waves": getattr(session, "max_waves", None),
                        "max_waves_per_cycle": getattr(session, "max_waves_per_cycle", None),
                        "cycle_budget_usd": getattr(session, "cycle_budget_usd", None),
                        "budget_limit_usd": getattr(session, "budget_limit_usd", None),
                    }
        except (TypeError, ValueError):
            pass
        return await asyncio.to_thread(self.context_builder.build_prompt_package, **kwargs)

    async def _dispatch_tool_async(
        self,
        seat_id: str,
        tool_name: str,
        arguments: Dict[str, Any],
        seq_id: int,
        session_id: str,
    ) -> Dict[str, Any]:
        """Dispatch tool execution natively async so cancellation propagates to subprocesses."""
        kwargs: Dict[str, Any] = {
            "workspace_dir": self.workspace_dir,
            "seat_id": seat_id,
            "tool_name": tool_name,
            "arguments": arguments,
            "sandbox_runner": self.sandbox_runner,
            "git_ledger": self.git_ledger,
            "seq_id": seq_id,
        }
        target_fn = dispatch_tool if dispatch_tool is not _ORIG_DISPATCH_TOOL else dispatch_tool_async
        try:
            sig = inspect.signature(target_fn)
            accepts_kwargs = any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
            if accepts_kwargs or "session_id" in sig.parameters:
                kwargs["session_id"] = session_id
        except (TypeError, ValueError):
            kwargs["session_id"] = session_id

        if inspect.iscoroutinefunction(target_fn):
            return await target_fn(**kwargs)
        res = await asyncio.to_thread(target_fn, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _save_seat_checkpoint(
        self,
        session_id: str,
        seat_id: str,
        latest_seq: int,
        checkpoint_text: str,
        target_info: SeatInfo,
    ) -> None:
        """Persist rolling memory distillation checkpoint and update in-memory SeatInfo."""
        logger.info(f"Seat {seat_id} authored rolling memory checkpoint at seq_{latest_seq}")
        if hasattr(self.storage, "async_update_seat_checkpoint"):
            await self.storage.async_update_seat_checkpoint(
                seat_id=seat_id,
                checkpoint_seq_id=latest_seq,
                memory_checkpoint_text=checkpoint_text,
                session_id=session_id,
            )
        elif hasattr(self.storage, "update_seat_checkpoint"):
            await self._storage_call(
                self.storage.update_seat_checkpoint,
                seat_id=seat_id,
                checkpoint_seq_id=latest_seq,
                memory_checkpoint_text=checkpoint_text,
                session_id=session_id,
            )
        target_info.context_checkpoint_seq_id = latest_seq
        target_info.memory_checkpoint_text = checkpoint_text

    async def _execute_seat_turn(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a single seat turn supporting multi-step private scratchpad bursts."""
        # Drain any pending QUEUED state transition so it never overwrites THINKING/PARKED
        queued_task = self._queued_state_tasks.pop((session_id, seat_id), None)
        if queued_task and not queued_task.done():
            try:
                await queued_task
            except Exception:
                pass

        if self.is_seat_removed(session_id, seat_id):
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        seat = await self._get_seat(seat_id, session_id)
        if not seat:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            logger.error(f"Seat {seat_id} not found in session {session_id}")
            return

        if getattr(seat, "status", "ACTIVE") == "REMOVED":
            self.mark_seat_removed(session_id, seat_id)
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        # Pre-check session existence, status, and budget
        session = await self._get_session(session_id)
        if not session:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            logger.error(f"Session {session_id} not found during turn for seat {seat_id}")
            return

        init_status = getattr(session, "status", "RUNNING")
        if init_status in ("PAUSED", "BUDGET_PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
            if init_status == "BUDGET_PAUSED":
                await self._sync_budget_paused_state(
                    session_id,
                    float(getattr(session, "total_cost_usd", 0.0) or 0.0),
                    float(getattr(session, "budget_limit_usd", 10.0) or 0.0),
                )
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        cost_now = float(getattr(session, "total_cost_usd", 0.0) or 0.0)
        limit_now = float(getattr(session, "budget_limit_usd", 10.0) or 0.0)
        if not self.watchdog.check_budget_limit(cost_now, limit_now):
            await self._sync_budget_paused_state(session_id, cost_now, limit_now)
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        await self._update_seat_state(seat_id, "THINKING", session_id)

        # Multi-Step Scratchpad Burst Loop
        step = 0
        all_seats = await self._list_seats(session_id)
        seat_infos = [self._to_seat_info(s) for s in all_seats]
        target_info = next(
            (s for s in seat_infos if s.id == seat_id and str(getattr(s, "status", "ACTIVE")).upper() != "REMOVED"),
            None,
        )
        if not target_info:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
            return

        objective = getattr(session, "objective", "Sovereign Council Objective")
        provider_name = getattr(seat, "provider", "openai")
        model_id = getattr(seat, "model_id", "gpt-4o")
        seat_config = getattr(seat, "config_json", {})
        if isinstance(seat_config, str):
            try:
                seat_config = json.loads(seat_config)
            except Exception:
                seat_config = {}
        if not isinstance(seat_config, dict):
            seat_config = {}

        try:
            _adapter_params = inspect.signature(get_provider_adapter).parameters
            _accepts_img_root = (
                "allowed_image_root" in _adapter_params
                or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in _adapter_params.values())
            )
        except (TypeError, ValueError):
            _accepts_img_root = False
        provider = (
            get_provider_adapter(provider_name, allowed_image_root=self.workspace_dir)
            if _accepts_img_root
            else get_provider_adapter(provider_name)
        )
        turn_ended = False
        empty_or_truncated_streak = 0
        step_max_tokens_boost = 0
        did_tool_work = False
        parse_error_streak = 0
        bounce_hits = 0
        aborted_turn = False

        def _resolve_effective_max_steps(sess_obj: Any) -> int:
            raw_c = getattr(sess_obj, "config", None) or getattr(sess_obj, "config_json", {}) if sess_obj else {}
            if isinstance(raw_c, str):
                try:
                    raw_c = json.loads(raw_c)
                except Exception:
                    raw_c = {}
            if isinstance(raw_c, dict) and raw_c.get("max_tool_steps_per_turn") is not None:
                try:
                    return max(1, min(64, int(raw_c["max_tool_steps_per_turn"])))
                except (TypeError, ValueError):
                    pass
            return max(1, min(64, int(self.max_tool_steps_per_turn or 32)))

        effective_max_steps = _resolve_effective_max_steps(session)
        step_budget_warned = False

        while step < effective_max_steps and not turn_ended:
            step += 1

            if self.is_seat_removed(session_id, seat_id):
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                return

            # Check session status and budget on ALL steps (step >= 1)
            sess_check = await self._get_session(session_id)
            if not sess_check:
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                aborted_turn = True
                break
            effective_max_steps = _resolve_effective_max_steps(sess_check)
            sess_status = getattr(sess_check, "status", "RUNNING")
            if sess_status in ("PAUSED", "BUDGET_PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
                if sess_status == "BUDGET_PAUSED":
                    await self._sync_budget_paused_state(
                        session_id,
                        float(getattr(sess_check, "total_cost_usd", 0.0) or 0.0),
                        float(getattr(sess_check, "budget_limit_usd", 10.0) or 0.0),
                    )
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                aborted_turn = True
                break
            chk_cost = float(getattr(sess_check, "total_cost_usd", 0.0) or 0.0)
            chk_limit = float(getattr(sess_check, "budget_limit_usd", 10.0) or 0.0)
            if not self.watchdog.check_budget_limit(chk_cost, chk_limit):
                await self._sync_budget_paused_state(session_id, chk_cost, chk_limit)
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                aborted_turn = True
                break

            if step > 1:
                latest_seats = await self._list_seats(session_id)
                seat_infos = [self._to_seat_info(s) for s in latest_seats]
                refreshed_target = next(
                    (s for s in seat_infos if s.id == seat_id and str(getattr(s, "status", "ACTIVE")).upper() != "REMOVED"),
                    None,
                )
                if not refreshed_target:
                    self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                    return
                if target_info.context_checkpoint_seq_id > refreshed_target.context_checkpoint_seq_id:
                    refreshed_target.context_checkpoint_seq_id = target_info.context_checkpoint_seq_id
                    refreshed_target.memory_checkpoint_text = target_info.memory_checkpoint_text
                target_info = refreshed_target
                latest_raw_seat = next((s for s in latest_seats if getattr(s, "id", None) == seat_id), None)
                if latest_raw_seat is not None:
                    raw_cfg = getattr(latest_raw_seat, "config_json", seat_config)
                    if isinstance(raw_cfg, str):
                        try:
                            raw_cfg = json.loads(raw_cfg)
                        except Exception:
                            raw_cfg = seat_config
                    if isinstance(raw_cfg, dict):
                        seat_config = raw_cfg

            # Resolve live session + seat configuration (including inherited thinking_level)
            sess_cfg = getattr(sess_check, "config", None) or getattr(sess_check, "config_json", {})
            if isinstance(sess_cfg, str):
                try:
                    sess_cfg = json.loads(sess_cfg)
                except Exception:
                    sess_cfg = {}
            if not isinstance(sess_cfg, dict):
                sess_cfg = {}

            step_config = dict(seat_config)
            seat_thinking = str(step_config.get("thinking_level") or "").strip().lower()
            has_explicit_effort = bool(str(step_config.get("reasoning_effort") or "").strip())
            sess_thinking = str(sess_cfg.get("thinking_level") or "auto").strip().lower()
            if seat_thinking in ("", "auto") and not has_explicit_effort and sess_thinking not in ("", "auto"):
                step_config["thinking_level"] = sess_thinking
            if step_max_tokens_boost > 0:
                step_config["max_tokens"] = max(int(step_config.get("max_tokens") or 0), step_max_tokens_boost)
            if empty_or_truncated_streak >= 2 and str(step_config.get("thinking_level") or "auto").lower() in ("auto", "high", "xhigh"):
                # Briefly lower reasoning effort on retry #2 so truncated models emit concrete tool calls
                step_config["thinking_level"] = "medium"

            # 1. Stale-Turn Protection: Pull latest committed SQLite events right before dispatch
            raw_events = await self._get_events(session_id)
            events = [self._to_event(e) for e in raw_events]

            # Mid-turn checkpoint warning at effective_max_steps - 2 so seats wrap up cleanly
            if not step_budget_warned and effective_max_steps >= 4 and step == effective_max_steps - 2:
                step_budget_warned = True
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="SYSTEM_NOTE",
                    visibility="PRIVATE",
                    payload={
                        "content": (
                            f"Tool step checkpoint: 2 steps remaining before the {effective_max_steps}-step turn cap "
                            f"(non-communication tools will be unavailable on wrap-up). Finish your final edit/check "
                            f"and summarize with `post_board`, `whisper`, `signal_coordinator`, or `pass_turn`."
                        )
                    },
                )

            # 2. Build prompt package with strict visibility projection & prefix ordering
            git_head = await self._get_git_head_async()
            prompt_pkg = await self._build_prompt_package_async(
                target_info=target_info,
                seat_infos=seat_infos,
                objective=objective,
                events=events,
                wave_id=wave_id,
                git_head=git_head,
                max_context_tokens=step_config.get("max_context_tokens"),
                session=sess_check,
                session_id=session_id,
            )

            # 3. Model Dispatch
            response: LLMResponse = await provider.generate(
                model_id=model_id,
                system_prompt=prompt_pkg["system"],
                messages=prompt_pkg["messages"],
                tools=prompt_pkg["tools"],
                config=step_config,
            )

            # 4. Record token costs once; subsequent event logs pass charge_cost=False
            cost_res = await self._record_cost(
                session_id=session_id,
                seat_id=seat_id,
                cost_usd=response.cost_usd,
                input_tokens=response.input_tokens,
                cached_tokens=response.cached_tokens,
                output_tokens=response.output_tokens,
            )
            budget_hit_on_step = bool(isinstance(cost_res, dict) and cost_res.get("is_budget_exceeded"))

            if self.is_seat_removed(session_id, seat_id):
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                return

            step_cost_logged = False

            def _peek_step_cost_kwargs() -> Dict[str, Any]:
                if step_cost_logged:
                    return {}
                return {
                    "input_tokens": response.input_tokens,
                    "cached_tokens": response.cached_tokens,
                    "output_tokens": response.output_tokens,
                    "cost_usd": response.cost_usd,
                    "charge_cost": False,
                }

            def _mark_step_cost_logged() -> None:
                nonlocal step_cost_logged
                step_cost_logged = True

            def _consume_step_cost_kwargs() -> Dict[str, Any]:
                kw = _peek_step_cost_kwargs()
                if kw:
                    _mark_step_cost_logged()
                return kw

            # 5. Strip private <memory_checkpoint> blocks from response.content before public handling
            raw_content = response.content or ""
            clean_content, content_ckpts = _strip_memory_checkpoints(raw_content)
            _, thought_ckpts = _strip_memory_checkpoints(response.thought or "")

            think_ckpts: List[str] = []
            if response.tool_calls:
                for tc in response.tool_calls:
                    if tc.name == "think":
                        tc_args = parse_tool_arguments(tc.arguments)
                        _, t_blocks = _strip_memory_checkpoints(str(tc_args.get("content", "")))
                        think_ckpts.extend(t_blocks)

            all_ckpts = content_ckpts or think_ckpts or thought_ckpts
            checkpoint_match = "\n".join(all_ckpts).strip() if all_ckpts else None

            # 5a. Log model thought trace or scratchpad reasoning if provided
            thought_content = response.thought or (clean_content if response.tool_calls and clean_content else None)
            if thought_content:
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="THOUGHT",
                    visibility="PRIVATE",
                    payload={"content": thought_content},
                    **_consume_step_cost_kwargs(),
                )

            if content_ckpts:
                ckpt_blob = "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in content_ckpts)
                if not thought_content or ckpt_blob not in thought_content:
                    await self._log_event(
                        session_id=session_id,
                        wave_id=wave_id,
                        seat_id=seat_id,
                        event_type="THOUGHT",
                        visibility="PRIVATE",
                        payload={"content": ckpt_blob},
                        **_consume_step_cost_kwargs(),
                    )

            # 5b. Persist rolling memory distillation checkpoint
            if checkpoint_match:
                latest_seq = max((e.seq_id for e in events), default=0)
                await self._save_seat_checkpoint(session_id, seat_id, latest_seq, checkpoint_match, target_info)

            # 6. Process Tool Calls or Content
            if response.tool_calls:
                empty_or_truncated_streak = 0
                did_tool_work = True
                turn_terminating_tool_ran = False
                for tc in response.tool_calls:
                    tname = tc.name
                    targs = parse_tool_arguments(tc.arguments)

                    if turn_terminating_tool_ran and tname not in ("post_board", "whisper", "signal_coordinator", "pass_turn"):
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_RESULT",
                            visibility="PRIVATE",
                            payload={
                                "tool_name": tname,
                                "result": {
                                    "status": "skipped",
                                    "code": "TURN_ENDED",
                                    "message": f"Skipped '{tname}' because an earlier communication tool in this step already ended the turn. Re-issue it on your next turn if still needed.",
                                },
                            },
                        )
                        continue

                    if targs.get("_parse_error"):
                        parse_error_streak += 1
                        err_payload = {
                            "status": "error",
                            "code": "INVALID_ARGUMENTS",
                            "message": f"Malformed JSON arguments for tool '{tname}'. Emit a valid JSON object matching the tool schema.",
                            "raw_arguments": str(targs.get("raw", ""))[:300],
                        }
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_RESULT",
                            visibility="PRIVATE",
                            payload={"tool_name": tname, "result": err_payload},
                            **_consume_step_cost_kwargs(),
                        )
                        if parse_error_streak >= 2:
                            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                            turn_ended = True
                            break
                        continue

                    parse_error_streak = 0

                    # A. Internal Monologue via think()
                    if tname == "think":
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="THOUGHT",
                            visibility="PRIVATE",
                            payload={"content": targs.get("content", "")},
                            **_consume_step_cost_kwargs(),
                        )
                        # Continues scratchpad burst!

                    # B. Public Board Post via post_board()
                    elif tname == "post_board":
                        raw_msg = str(targs.get("message", "") or "")
                        msg, msg_ckpts = _strip_memory_checkpoints(raw_msg)
                        if msg_ckpts:
                            msg_ckpt_text = "\n".join(msg_ckpts).strip()
                            latest_seq = max((e.seq_id for e in events), default=0)
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="THOUGHT",
                                visibility="PRIVATE",
                                payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in msg_ckpts)},
                                **_consume_step_cost_kwargs(),
                            )
                            await self._save_seat_checkpoint(session_id, seat_id, latest_seq, msg_ckpt_text, target_info)
                            if not msg:
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="TOOL_RESULT",
                                    visibility="PRIVATE",
                                    payload={
                                        "tool_name": "post_board",
                                        "result": {
                                            "status": "success",
                                            "private_only": True,
                                            "message": "Memory checkpoint recorded privately; no public message remained to post.",
                                        },
                                    },
                                )
                                continue

                        raw_mentions = targs.get("mentions", [])
                        if isinstance(raw_mentions, str):
                            raw_mentions = [raw_mentions] if raw_mentions.strip() else []
                        elif not isinstance(raw_mentions, list):
                            raw_mentions = []

                        if not msg.strip():
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={
                                    "tool_name": "post_board",
                                    "result": {
                                        "status": "error",
                                        "code": "INVALID_ARGUMENTS",
                                        "message": "post_board requires a non-empty 'message' string.",
                                    },
                                },
                                **_consume_step_cost_kwargs(),
                            )
                            continue

                        pre_routing = self._resolve_post_routing(
                            session_id=session_id,
                            sender_id=seat_id,
                            msg=msg,
                            raw_mentions=raw_mentions,
                            seat_infos=seat_infos,
                        )
                        if pre_routing["bounce_target"]:
                            bounce_target = pre_routing["bounce_target"]
                            posted_ok = False
                        elif pre_routing["invalid_recipient"]:
                            bad = ", ".join(pre_routing["invalid_targets"]) or seat_id
                            peers_hint = ", ".join(pre_routing["active_peer_ids"]) or "none"
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={
                                    "tool_name": "post_board",
                                    "result": {
                                        "status": "error",
                                        "code": "INVALID_RECIPIENT",
                                        "message": f"No valid active peer recipients found for mentions [{bad}]. Active peer seat_ids: [{peers_hint}]. Use '@observer'/'@coordinator' for non-waking reports or omit mentions to wake all peers.",
                                    },
                                },
                                **_consume_step_cost_kwargs(),
                            )
                            continue
                        else:
                            bounce_target, posted_ok = await self._publish_board_post(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                message=msg,
                                raw_mentions=raw_mentions,
                                seat_infos=seat_infos,
                                cost_kwargs=_consume_step_cost_kwargs(),
                            )
                        if bounce_target:
                            bounce_hits += 1
                            logger.info(f"Bounce Guard triggered on post_board by {seat_id}: {bounce_target} is REMOVED.")
                            bounce_err = f"{bounce_target} is no longer in this council"
                            bounce_payload = {
                                "status": "error",
                                "code": "SEAT_REMOVED",
                                "error": bounce_err,
                                "message": bounce_err,
                            }
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={"tool_name": "post_board", "result": bounce_payload},
                                **_consume_step_cost_kwargs(),
                            )
                            if bounce_hits >= 2:
                                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                                turn_ended = True
                                break
                            continue

                        if posted_ok:
                            if pre_routing["invalid_targets"]:
                                ignored_str = ", ".join(pre_routing["invalid_targets"])
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="TOOL_RESULT",
                                    visibility="PRIVATE",
                                    payload={
                                        "tool_name": "post_board",
                                        "result": {
                                            "status": "warning",
                                            "code": "UNKNOWN_MENTIONS_IGNORED",
                                            "ignored_mentions": pre_routing["invalid_targets"],
                                            "message": f"Board post published, but unknown mention(s) were ignored: [{ignored_str}]. Active peer seat_ids: [{', '.join(pre_routing['active_peer_ids']) or 'none'}].",
                                        },
                                    },
                                )
                            turn_ended = True
                            turn_terminating_tool_ran = True

                    # C. Private Whisper via whisper()
                    elif tname == "whisper":
                        raw_to_seats = targs.get("to_seats", [])
                        if isinstance(raw_to_seats, str):
                            raw_to_seats = [raw_to_seats] if raw_to_seats.strip() else []
                        elif not isinstance(raw_to_seats, list):
                            raw_to_seats = []
                        raw_w_msg = str(targs.get("message", "") or "")
                        msg, w_ckpts = _strip_memory_checkpoints(raw_w_msg)
                        if w_ckpts:
                            w_ckpt_text = "\n".join(w_ckpts).strip()
                            latest_seq = max((e.seq_id for e in events), default=0)
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="THOUGHT",
                                visibility="PRIVATE",
                                payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in w_ckpts)},
                                **_consume_step_cost_kwargs(),
                            )
                            await self._save_seat_checkpoint(session_id, seat_id, latest_seq, w_ckpt_text, target_info)
                            if not msg.strip():
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="TOOL_RESULT",
                                    visibility="PRIVATE",
                                    payload={
                                        "tool_name": "whisper",
                                        "result": {
                                            "status": "success",
                                            "private_only": True,
                                            "message": "Memory checkpoint recorded privately; no whisper content remained to send.",
                                        },
                                    },
                                )
                                continue

                        if not raw_to_seats or not msg.strip():
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={
                                    "tool_name": "whisper",
                                    "result": {
                                        "status": "error",
                                        "code": "INVALID_ARGUMENTS",
                                        "message": "whisper requires non-empty 'to_seats' list and 'message' string.",
                                    },
                                },
                                **_consume_step_cost_kwargs(),
                            )
                            continue

                        # Bounce Guard Check:
                        bounce_target = None
                        resolved_recipients: List[str] = []
                        for ts in raw_to_seats:
                            clean_ts = str(ts or "").strip().lstrip("@")
                            if not clean_ts:
                                continue
                            if self.is_seat_removed(session_id, clean_ts):
                                bounce_target = clean_ts
                                break
                            resolved_id = self._resolve_seat_id(clean_ts, seat_infos)
                            if self.is_seat_removed(session_id, resolved_id):
                                bounce_target = resolved_id
                                break
                            resolved_recipients.append(resolved_id)

                        if bounce_target:
                            bounce_hits += 1
                            logger.info(f"Bounce Guard triggered on whisper by {seat_id}: {bounce_target} is REMOVED.")
                            bounce_err = f"{bounce_target} is no longer in this council"
                            bounce_payload = {
                                "status": "error",
                                "code": "SEAT_REMOVED",
                                "error": bounce_err,
                                "message": bounce_err,
                            }
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={"tool_name": "whisper", "result": bounce_payload},
                                **_consume_step_cost_kwargs(),
                            )
                            if bounce_hits >= 2:
                                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                                turn_ended = True
                                break
                            continue

                        active_peer_id_set = {
                            s.id for s in seat_infos
                            if s.id != seat_id and not self.is_seat_removed(session_id, s.id)
                        }
                        active_recipients = [
                            r for r in resolved_recipients
                            if r in active_peer_id_set
                        ]
                        if not active_recipients:
                            peers_hint = ", ".join(sorted(active_peer_id_set)) or "none"
                            targeted_ctrl = any(
                                str(ts or "").strip().lstrip("@").lower() in NON_SEAT_CONTROL_MENTIONS
                                for ts in raw_to_seats
                            )
                            ctrl_hint = (
                                " To message the Observer or Coordinator, use `post_board(mentions=['@observer'])` or `signal_coordinator(...)` instead of `whisper`."
                                if targeted_ctrl
                                else ""
                            )
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={
                                    "tool_name": "whisper",
                                    "result": {
                                        "status": "error",
                                        "code": "INVALID_RECIPIENT",
                                        "message": f"No valid active peer recipients found in to_seats={raw_to_seats}. Active peer seat_ids: [{peers_hint}].{ctrl_hint}",
                                    },
                                },
                                **_consume_step_cost_kwargs(),
                            )
                            continue
                        ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="WHISPER",
                            visibility="WHISPER",
                            target_seats=active_recipients,
                            payload={"message": msg, "to_seats": active_recipients},
                            **_consume_step_cost_kwargs(),
                        )
                        await self._broadcast({
                            "type": "WHISPER",
                            "session_id": session_id,
                            "from_seat": seat_id,
                            "to_seats": active_recipients,
                            "message": msg,
                            "seq_id": getattr(ev, "seq_id", 0),
                        })
                        if (session_id, wave_id) in self._wave_posted_seats:
                            self._wave_posted_seats[(session_id, wave_id)].add(seat_id)

                        self.queue_seat_wake(session_id, active_recipients)
                        turn_ended = True
                        turn_terminating_tool_ran = True

                    # D. Voluntary Silence via pass_turn()
                    elif tname == "pass_turn":
                        raw_reason = str(targs.get("reason", "") or "")
                        reason, pass_ckpts = _strip_memory_checkpoints(raw_reason)
                        if pass_ckpts:
                            pass_ckpt_text = "\n".join(pass_ckpts).strip()
                            latest_seq = max((e.seq_id for e in events), default=0)
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="THOUGHT",
                                visibility="PRIVATE",
                                payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in pass_ckpts)},
                                **_consume_step_cost_kwargs(),
                            )
                            await self._save_seat_checkpoint(session_id, seat_id, latest_seq, pass_ckpt_text, target_info)
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="PASS",
                            visibility="PRIVATE",
                            payload={"reason": reason},
                            **_consume_step_cost_kwargs(),
                        )
                        await self._handle_seat_passed(session_id, seat_id, reason=reason, wave_id=wave_id)
                        turn_ended = True
                        turn_terminating_tool_ran = True

                    # E. Non-blocking Checkpoint, Review & Assistance Primitive via signal_coordinator()
                    elif tname == "signal_coordinator":
                        sig_type = str(targs.get("signal_type", "MILESTONE_READY") or "MILESTONE_READY")
                        summary = str(targs.get("summary", "") or "")
                        label = str(targs.get("label", "") or "")
                        artifacts = targs.get("artifact_paths", [])
                        if not isinstance(artifacts, list):
                            artifacts = []

                        res = await self._dispatch_signal_coordinator(
                            session_id=session_id,
                            seat_id=seat_id,
                            signal_type=sig_type,
                            summary=summary,
                            artifact_paths=artifacts,
                            label=label,
                            wave_id=wave_id,
                            step_cost_kwargs=_peek_step_cost_kwargs(),
                        )
                        if res.get("event_logged"):
                            _mark_step_cost_logged()
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={"tool_name": tname, "result": res},
                            )
                        else:
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={"tool_name": tname, "result": res},
                                **_consume_step_cost_kwargs(),
                            )
                        if res.get("end_turn"):
                            turn_ended = True
                            turn_terminating_tool_ran = True

                    # F. Workspace & Compute Tools (list_files, read_file, write_file, patch_file, git_inspect, run_command, inspect_image, discover_tools)
                    else:
                        await self._update_seat_state(seat_id, "EXECUTING", session_id)
                        # Log tool invocation
                        tc_ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_CALL",
                            visibility="PRIVATE",
                            payload={"tool_name": tname, "arguments": targs},
                            **_consume_step_cost_kwargs(),
                        )

                        # Execute tool asynchronously so task cancellation aborts running subprocesses immediately
                        call_seq_id = getattr(tc_ev, "seq_id", None) or (events[-1].seq_id if events else step)
                        tool_res = await self._dispatch_tool_async(
                            seat_id=seat_id,
                            tool_name=tname,
                            arguments=targs,
                            seq_id=call_seq_id,
                            session_id=session_id,
                        )

                        tool_git_sha = (
                            tool_res.get("git_commit_sha")
                            if isinstance(tool_res, dict)
                            and isinstance(tool_res.get("git_commit_sha"), str)
                            and tool_res.get("git_commit_sha")
                            else None
                        )

                        # Log tool result
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_RESULT",
                            visibility="PRIVATE",
                            payload={"tool_name": tname, "result": tool_res},
                            git_commit_sha=tool_git_sha,
                        )

                        if tool_git_sha and isinstance(tool_res, dict) and tool_res.get("status") != "error":
                            edit_path = str(tool_res.get("path") or targs.get("path") or "")
                            edit_scope = str(tool_res.get("scope") or targs.get("scope") or "shared")
                            commit_msg = f"{tname} committed {edit_path}".strip()
                            git_ev = await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="GIT_COMMIT",
                                visibility="PUBLIC",
                                payload={
                                    "git_commit_sha": tool_git_sha,
                                    "tool_name": tname,
                                    "scope": edit_scope,
                                    "path": edit_path,
                                    "message": commit_msg,
                                },
                                git_commit_sha=tool_git_sha,
                            )
                            await self._broadcast({
                                "type": "GIT_COMMIT",
                                "session_id": session_id,
                                "seat_id": seat_id,
                                "git_commit_sha": tool_git_sha,
                                "scope": edit_scope,
                                "path": edit_path,
                                "message": commit_msg,
                                "seq_id": getattr(git_ev, "seq_id", 0),
                            })

                        await self._update_seat_state(seat_id, "THINKING", session_id)

            else:
                # No tool calls made; model emitted plain text (or empty response)
                content = clean_content
                if content:
                    if getattr(response, "finish_reason", None) == "length":
                        content = f"{content}\n\n[Note: Response truncated due to max_tokens (finish_reason=length).]"
                    # Check bounce guard for raw post mentions (ignoring emails/decorators/code)
                    bounce_target, posted_ok = await self._publish_board_post(
                        session_id=session_id,
                        wave_id=wave_id,
                        seat_id=seat_id,
                        message=content,
                        raw_mentions=[],
                        seat_infos=seat_infos,
                        cost_kwargs=_consume_step_cost_kwargs(),
                    )
                    if bounce_target:
                        logger.info(f"Bounce Guard triggered on raw post by {seat_id}: {bounce_target} is REMOVED.")
                        bounce_err = f"{bounce_target} is no longer in this council"
                        bounce_payload = {
                            "status": "error",
                            "code": "SEAT_REMOVED",
                            "error": bounce_err,
                            "message": bounce_err,
                        }
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_RESULT",
                            visibility="PRIVATE",
                            payload={"tool_name": "post_board", "result": bounce_payload},
                            **_consume_step_cost_kwargs(),
                        )
                        self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                        turn_ended = True
                    elif posted_ok:
                        turn_ended = True
                elif content_ckpts and not thought_content and getattr(response, "finish_reason", None) != "length":
                    # Purely private <memory_checkpoint> distillation block: handled privately without public broadcast
                    self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                    turn_ended = True
                else:
                    # Thinking-only, token-truncated, or empty response without tool calls: nudge up to 2x with boosted tokens
                    finish_reason = getattr(response, "finish_reason", None)
                    truncated = finish_reason == "length" or bool(thought_content and not clean_content)
                    empty_or_truncated_streak += 1
                    if empty_or_truncated_streak <= 2 and step < effective_max_steps:
                        step_max_tokens_boost = max(step_max_tokens_boost, 32768)
                        nudge_text = (
                            "Your previous turn produced internal thinking without any public post or tool call"
                            + (f" (finish_reason={finish_reason})." if finish_reason else ".")
                            + " Keep internal reasoning concise and immediately execute a concrete tool call (`write_file`, `patch_file`, `run_command`, `post_board`, `signal_coordinator`, or `pass_turn`) now."
                        )
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="SYSTEM_NOTE",
                            visibility="PRIVATE",
                            payload={"content": nudge_text},
                            **_consume_step_cost_kwargs(),
                        )
                    else:
                        reason_msg = (
                            "Reasoning output truncated before emitting tool call after retries; parking gracefully."
                            if truncated
                            else "Empty model response after retries; parking gracefully."
                        )
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="PASS",
                            visibility="PRIVATE",
                            payload={"reason": reason_msg, "finish_reason": finish_reason},
                            **_consume_step_cost_kwargs(),
                        )
                        turn_ended = True

            if budget_hit_on_step:
                await self._sync_budget_paused_state(
                    session_id,
                    cost_res.get("total_cost_usd"),
                    cost_res.get("budget_limit_usd"),
                )
                self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                aborted_turn = True
                break

        # If seat ran tool work up to effective_max_steps without posting or passing, give it 1 concise wrap-up turn
        if not turn_ended and not aborted_turn and did_tool_work and not self.is_seat_removed(session_id, seat_id):
            sess_wrap = await self._get_session(session_id)
            if not sess_wrap:
                aborted_turn = True
            else:
                wrap_status = getattr(sess_wrap, "status", "RUNNING")
                wrap_cost = float(getattr(sess_wrap, "total_cost_usd", 0.0) or 0.0)
                wrap_limit = float(getattr(sess_wrap, "budget_limit_usd", 10.0) or 0.0)
                if wrap_status in ("PAUSED", "BUDGET_PAUSED", "QUIET_PARKED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
                    if wrap_status == "BUDGET_PAUSED":
                        await self._sync_budget_paused_state(session_id, wrap_cost, wrap_limit)
                    self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                    aborted_turn = True
                elif not self.watchdog.check_budget_limit(wrap_cost, wrap_limit):
                    await self._sync_budget_paused_state(session_id, wrap_cost, wrap_limit)
                    self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)
                    aborted_turn = True

        if not turn_ended and not aborted_turn and did_tool_work and not self.is_seat_removed(session_id, seat_id):
            await self._log_event(
                session_id=session_id,
                wave_id=wave_id,
                seat_id=seat_id,
                event_type="SYSTEM_NOTE",
                visibility="PRIVATE",
                payload={
                    "content": f"Reached {effective_max_steps} tool steps for this turn. Summarize your progress or files on the board (`post_board`), notify peers (or `@observer` if finished/capped without needing peer replies), or call `pass_turn` now."
                },
            )
            try:
                raw_events_w = await self._get_events(session_id)
                events_w = [self._to_event(e) for e in raw_events_w]
                git_head_w = await self._get_git_head_async()
                pkg_w = await self._build_prompt_package_async(
                    target_info=target_info,
                    seat_infos=seat_infos,
                    objective=objective,
                    events=events_w,
                    wave_id=wave_id,
                    git_head=git_head_w,
                    max_context_tokens=seat_config.get("max_context_tokens"),
                    session=sess_wrap,
                    session_id=session_id,
                )
                comm_tools = [
                    t for t in (pkg_w.get("tools") or [])
                    if (t.get("function") or t).get("name") in ("post_board", "whisper", "signal_coordinator", "pass_turn")
                ]
                wrap_resp: LLMResponse = await provider.generate(
                    model_id=model_id,
                    system_prompt=pkg_w["system"],
                    messages=pkg_w["messages"],
                    tools=comm_tools or pkg_w["tools"],
                    config={**seat_config, "thinking_level": "low"},
                )
                await self._record_cost(
                    session_id=session_id,
                    seat_id=seat_id,
                    cost_usd=wrap_resp.cost_usd,
                    input_tokens=wrap_resp.input_tokens,
                    cached_tokens=wrap_resp.cached_tokens,
                    output_tokens=wrap_resp.output_tokens,
                )
                wrap_cost_logged = False

                def _peek_wrap_cost() -> Dict[str, Any]:
                    if wrap_cost_logged:
                        return {}
                    return {
                        "input_tokens": wrap_resp.input_tokens,
                        "cached_tokens": wrap_resp.cached_tokens,
                        "output_tokens": wrap_resp.output_tokens,
                        "cost_usd": wrap_resp.cost_usd,
                        "charge_cost": False,
                    }

                def _mark_wrap_cost_logged() -> None:
                    nonlocal wrap_cost_logged
                    wrap_cost_logged = True

                def _consume_wrap_cost() -> Dict[str, Any]:
                    kw = _peek_wrap_cost()
                    if kw:
                        _mark_wrap_cost_logged()
                    return kw

                wrap_posted = False
                if wrap_resp.tool_calls:
                    for tc in wrap_resp.tool_calls:
                        targs = parse_tool_arguments(tc.arguments)
                        if tc.name == "post_board":
                            msg, wrap_ckpts = _strip_memory_checkpoints(str(targs.get("message") or targs.get("content") or ""))
                            if wrap_ckpts:
                                latest_seq_w = max((e.seq_id for e in events_w), default=0)
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="THOUGHT",
                                    visibility="PRIVATE",
                                    payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in wrap_ckpts)},
                                    **_consume_wrap_cost(),
                                )
                                await self._save_seat_checkpoint(session_id, seat_id, latest_seq_w, "\n".join(wrap_ckpts).strip(), target_info)
                            if msg:
                                mentions = targs.get("mentions", []) or []
                                if isinstance(mentions, str):
                                    mentions = [mentions] if mentions.strip() else []
                                wrap_route = self._resolve_post_routing(
                                    session_id=session_id,
                                    sender_id=seat_id,
                                    msg=msg,
                                    raw_mentions=mentions,
                                    seat_infos=seat_infos,
                                )
                                if wrap_route["bounce_target"]:
                                    b_err = f"{wrap_route['bounce_target']} is no longer in this council"
                                    await self._log_event(
                                        session_id=session_id,
                                        wave_id=wave_id,
                                        seat_id=seat_id,
                                        event_type="TOOL_RESULT",
                                        visibility="PRIVATE",
                                        payload={
                                            "tool_name": "post_board",
                                            "result": {
                                                "status": "error",
                                                "code": "SEAT_REMOVED",
                                                "error": b_err,
                                                "message": f"Wrap-up post_board blocked: {b_err}. Remove that mention before retrying.",
                                            },
                                        },
                                        **_consume_wrap_cost(),
                                    )
                                elif wrap_route["invalid_recipient"]:
                                    bad = ", ".join(wrap_route["invalid_targets"]) or seat_id
                                    peers_hint = ", ".join(wrap_route["active_peer_ids"]) or "none"
                                    await self._log_event(
                                        session_id=session_id,
                                        wave_id=wave_id,
                                        seat_id=seat_id,
                                        event_type="TOOL_RESULT",
                                        visibility="PRIVATE",
                                        payload={
                                            "tool_name": "post_board",
                                            "result": {
                                                "status": "error",
                                                "code": "INVALID_RECIPIENT",
                                                "message": f"Wrap-up post_board failed: no valid active peer recipients found for mentions [{bad}]. Active peer seat_ids: [{peers_hint}]. Use '@observer'/'@coordinator' for non-waking reports or omit mentions.",
                                            },
                                        },
                                        **_consume_wrap_cost(),
                                    )
                                else:
                                    b_t, ok = await self._publish_board_post(
                                        session_id=session_id,
                                        wave_id=wave_id,
                                        seat_id=seat_id,
                                        message=msg,
                                        raw_mentions=mentions,
                                        seat_infos=seat_infos,
                                        cost_kwargs=_peek_wrap_cost(),
                                    )
                                    if ok:
                                        _mark_wrap_cost_logged()
                                        if wrap_route["invalid_targets"]:
                                            await self._log_event(
                                                session_id=session_id,
                                                wave_id=wave_id,
                                                seat_id=seat_id,
                                                event_type="TOOL_RESULT",
                                                visibility="PRIVATE",
                                                payload={
                                                    "tool_name": "post_board",
                                                    "result": {
                                                        "status": "warning",
                                                        "code": "UNKNOWN_MENTIONS_IGNORED",
                                                        "ignored_mentions": wrap_route["invalid_targets"],
                                                        "message": f"Wrap-up board post published, but unknown mention(s) were ignored: [{', '.join(wrap_route['invalid_targets'])}].",
                                                    },
                                                },
                                            )
                                        wrap_posted = True
                                    else:
                                        err_msg = (
                                            f"Wrap-up post_board bounced: {b_t} is no longer in this council."
                                            if b_t
                                            else "Wrap-up post_board failed to publish."
                                        )
                                        await self._log_event(
                                            session_id=session_id,
                                            wave_id=wave_id,
                                            seat_id=seat_id,
                                            event_type="TOOL_RESULT",
                                            visibility="PRIVATE",
                                            payload={
                                                "tool_name": "post_board",
                                                "result": {
                                                    "status": "error",
                                                    "code": "SEAT_REMOVED" if b_t else "POST_FAILED",
                                                    "message": err_msg,
                                                },
                                            },
                                            **_consume_wrap_cost(),
                                        )
                        elif tc.name == "whisper":
                            raw_to = targs.get("to_seats", []) or []
                            if isinstance(raw_to, str):
                                raw_to = [raw_to] if raw_to.strip() else []
                            w_msg = str(targs.get("message", "") or "")
                            if raw_to and w_msg.strip():
                                w_res = await self.whisper(
                                    session_id=session_id,
                                    seat_id=seat_id,
                                    to_seats=raw_to,
                                    message=w_msg,
                                )
                                if w_res.get("status") == "success":
                                    if (session_id, wave_id) in self._wave_posted_seats:
                                        self._wave_posted_seats[(session_id, wave_id)].add(seat_id)
                                    await self._log_event(
                                        session_id=session_id,
                                        wave_id=wave_id,
                                        seat_id=seat_id,
                                        event_type="TOOL_RESULT",
                                        visibility="PRIVATE",
                                        payload={"tool_name": "whisper", "result": w_res},
                                        **_consume_wrap_cost(),
                                    )
                                    wrap_posted = True
                                else:
                                    await self._log_event(
                                        session_id=session_id,
                                        wave_id=wave_id,
                                        seat_id=seat_id,
                                        event_type="TOOL_RESULT",
                                        visibility="PRIVATE",
                                        payload={"tool_name": "whisper", "result": w_res},
                                        **_consume_wrap_cost(),
                                    )
                        elif tc.name == "signal_coordinator":
                            sig_type = str(targs.get("signal_type", "MILESTONE_READY") or "MILESTONE_READY")
                            summary = str(targs.get("summary", "") or "")
                            label = str(targs.get("label", "") or "")
                            artifacts = targs.get("artifact_paths", [])
                            if not isinstance(artifacts, list):
                                artifacts = []
                            s_res = await self._dispatch_signal_coordinator(
                                session_id=session_id,
                                seat_id=seat_id,
                                signal_type=sig_type,
                                summary=summary,
                                artifact_paths=artifacts,
                                label=label,
                                wave_id=wave_id,
                                step_cost_kwargs=_peek_wrap_cost(),
                            )
                            if s_res.get("event_logged"):
                                _mark_wrap_cost_logged()
                                if s_res.get("status") == "success":
                                    wrap_posted = True
                            else:
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="TOOL_RESULT",
                                    visibility="PRIVATE",
                                    payload={"tool_name": "signal_coordinator", "result": s_res},
                                    **_consume_wrap_cost(),
                                )
                        elif tc.name == "pass_turn":
                            reason, wp_ckpts = _strip_memory_checkpoints(str(targs.get("reason", "Passing after tool burst.")))
                            if wp_ckpts:
                                latest_seq_w = max((e.seq_id for e in events_w), default=0)
                                await self._log_event(
                                    session_id=session_id,
                                    wave_id=wave_id,
                                    seat_id=seat_id,
                                    event_type="THOUGHT",
                                    visibility="PRIVATE",
                                    payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in wp_ckpts)},
                                    **_consume_wrap_cost(),
                                )
                                await self._save_seat_checkpoint(session_id, seat_id, latest_seq_w, "\n".join(wp_ckpts).strip(), target_info)
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="PASS",
                                visibility="PRIVATE",
                                payload={"reason": reason},
                                **_consume_wrap_cost(),
                            )
                            await self._handle_seat_passed(session_id, seat_id, reason=reason, wave_id=wave_id)
                            wrap_posted = True
                elif (wrap_resp.content or "").strip():
                    clean_w, wc_ckpts = _strip_memory_checkpoints(wrap_resp.content)
                    if wc_ckpts:
                        latest_seq_w = max((e.seq_id for e in events_w), default=0)
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="THOUGHT",
                            visibility="PRIVATE",
                            payload={"content": "\n".join(f"<memory_checkpoint>{c}</memory_checkpoint>" for c in wc_ckpts)},
                            **_consume_wrap_cost(),
                        )
                        await self._save_seat_checkpoint(session_id, seat_id, latest_seq_w, "\n".join(wc_ckpts).strip(), target_info)
                    if clean_w:
                        if getattr(wrap_resp, "finish_reason", None) == "length":
                            clean_w = f"{clean_w}\n\n[Note: Response truncated due to max_tokens (finish_reason=length).]"
                        _b, ok = await self._publish_board_post(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            message=clean_w,
                            raw_mentions=[],
                            seat_infos=seat_infos,
                            cost_kwargs=_peek_wrap_cost(),
                        )
                        if ok:
                            _mark_wrap_cost_logged()
                            wrap_posted = True
                if not wrap_cost_logged:
                    await self._log_event(
                        session_id=session_id,
                        wave_id=wave_id,
                        seat_id=seat_id,
                        event_type="PASS",
                        visibility="PRIVATE",
                        payload={"reason": "Wrap-up turn completed without emitting a supported communication action."},
                        **_consume_wrap_cost(),
                    )
                if wrap_posted:
                    turn_ended = True
            except Exception as wrap_err:
                logger.debug(f"Wrap-up summary step failed for {seat_id}: {wrap_err}")

        if not turn_ended or aborted_turn:
            self._mark_wave_seat_ineligible(session_id, wave_id, seat_id)

        # Transition cleanly to Zero-Token Parked state (or QUEUED if already queued for next wave)
        if not self.is_seat_removed(session_id, seat_id):
            next_state = "PARKED"
            if seat_id in self._coalesce_queues.get(session_id, set()):
                sess_now = await self._get_session(session_id)
                if sess_now and getattr(sess_now, "status", "RUNNING") in ("RUNNING", "CLOSING_WINDOW"):
                    next_state = "QUEUED"
            await self._update_seat_state(seat_id, next_state, session_id)

    # -----------------------------------------------------------------------
    # 1-Tick CLOSING_WINDOW State Machine & Upward Handoff Handlers
    # -----------------------------------------------------------------------

    async def _handle_objective_complete(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        artifact_paths: List[str],
        wave_id: int,
        signal_type: str = "OBJECTIVE_COMPLETE",
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Handle signal_coordinator(OBJECTIVE_COMPLETE / AGREE_TO_CLOSE): initiate or confirm closing window."""
        cost_kw = dict(step_cost_kwargs or {})
        async with self._get_closing_lock(session_id):
            if self.is_seat_removed(session_id, seat_id):
                return {
                    "status": "error",
                    "code": "SEAT_REMOVED",
                    "message": f"{seat_id} is no longer in this council",
                }

            sess = await self._get_session(session_id)
            sess_status = getattr(sess, "status", "") if sess else ""
            if not sess or sess_status in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW", "BUDGET_PAUSED"):
                return {
                    "status": "error",
                    "code": "INVALID_SESSION_STATUS",
                    "message": f"Cannot signal {signal_type} when session status is '{sess_status or 'NOT_FOUND'}'.",
                }

            closing_state = self._closing_states.get(session_id)
            if closing_state:
                closing_state.agreed_seat_ids.add(seat_id)
                closing_state.pending_seat_ids.discard(seat_id)

                all_seats = await self._list_seats(session_id)
                active_seats = [
                    s for s in all_seats
                    if getattr(s, "status", "ACTIVE") != "REMOVED"
                    and not self.is_seat_removed(session_id, getattr(s, "id", ""))
                ]
                active_id_set = {getattr(s, "id", "") for s in active_seats if getattr(s, "id", "")}
                for aid in active_id_set:
                    if aid not in closing_state.agreed_seat_ids:
                        closing_state.pending_seat_ids.add(aid)
                closing_state.pending_seat_ids.intersection_update(active_id_set)

                total_active = len(active_seats)
                agreed_count = len(closing_state.agreed_seat_ids & active_id_set)
                logger.info(f"Seat {seat_id} agreed to closing ({agreed_count}/{total_active}). Pending: {closing_state.pending_seat_ids}")

                ev = await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="SIGNAL_COORDINATOR",
                    visibility="PUBLIC",
                    payload={
                        "signal_type": signal_type,
                        "summary": summary,
                        "artifact_paths": artifact_paths,
                        "agreed_count": agreed_count,
                        "total_active": total_active,
                    },
                    **cost_kw,
                )

                seat_obj = next((s for s in active_seats if s.id == seat_id), None)
                display_name = getattr(seat_obj, "display_name", seat_id) if seat_obj else seat_id
                progress_msg = f"[ROOM] Seat '{display_name}' agreed to the Closing Ticket ({agreed_count}/{total_active} members agreed)."
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=None,
                    event_type="SYSTEM_NOTE",
                    visibility="PUBLIC",
                    payload={"message": progress_msg, "agreed_count": agreed_count, "total_active": total_active},
                )
                await self._broadcast({
                    "type": "ROOM_EVENT",
                    "session_id": session_id,
                    "message": progress_msg,
                    "agreed_count": agreed_count,
                    "total_active": total_active,
                })

                if total_active > 0 and agreed_count >= total_active and len(closing_state.pending_seat_ids) == 0:
                    consensus_msg = (
                        f"[ROOM] All council members ({agreed_count}/{total_active}) have unanimously agreed "
                        f"to the Closing Ticket. Asking Coordinator to handle from here."
                    )
                    await self._log_event(
                        session_id=session_id,
                        wave_id=wave_id,
                        seat_id=None,
                        event_type="SYSTEM_NOTE",
                        visibility="PUBLIC",
                        payload={"message": consensus_msg},
                    )
                    await self._broadcast({
                        "type": "ROOM_EVENT",
                        "session_id": session_id,
                        "message": consensus_msg,
                    })
                    await self._complete_handoff(session_id, closing_state)

                return {
                    "status": "success",
                    "signal_type": signal_type,
                    "message": f"Closing confirmation recorded ({agreed_count}/{total_active} members agreed).",
                    "seq_id": getattr(ev, "seq_id", 0),
                }

            # 1. Transition session to CLOSING_WINDOW and record closing_initiator_seat_id
            if hasattr(self.storage, "set_closing_window"):
                await self._storage_call(self.storage.set_closing_window, session_id, seat_id)
            elif hasattr(self.storage, "update_session_status"):
                await self._storage_call(self.storage.update_session_status, "CLOSING_WINDOW", session_id, seat_id)
            elif hasattr(self.storage, "update_session"):
                await self._storage_call(self.storage.update_session, session_id=session_id, status="CLOSING_WINDOW", closing_initiator_seat_id=seat_id)
            else:
                await self._update_session_status(session_id, "CLOSING_WINDOW")

            await self._broadcast({
                "type": "SESSION_STATUS",
                "session_id": session_id,
                "status": "CLOSING_WINDOW",
                "closing_initiator_seat_id": seat_id,
            })

            # 2. Get active seats to determine other seats to wake
            all_seats = await self._list_seats(session_id)
            active_seats = [
                s for s in all_seats
                if getattr(s, "status", "ACTIVE") != "REMOVED"
                and not self.is_seat_removed(session_id, getattr(s, "id", ""))
            ]
            initiator_seat = next((s for s in active_seats if s.id == seat_id), None)
            initiator_display = getattr(initiator_seat, "display_name", seat_id) if initiator_seat else seat_id
            other_active_ids = {s.id for s in active_seats if s.id != seat_id}

            # 3. Log initiator's signal event
            sig_ev = await self._log_event(
                session_id=session_id,
                wave_id=wave_id,
                seat_id=seat_id,
                event_type="SIGNAL_COORDINATOR",
                visibility="PUBLIC",
                payload={
                    "signal_type": signal_type,
                    "summary": summary,
                    "artifact_paths": artifact_paths,
                },
                **cost_kw,
            )

            # 4. Post neutral room event
            room_msg = (
                f"[ROOM] Seat '{initiator_display}' signaled OBJECTIVE_COMPLETE and issued a Closing Ticket. "
                f"All {len(active_seats)} members must agree before asking the Coordinator to handle from here. "
                f"Call signal_coordinator('OBJECT_TO_CLOSE') to keep the session open, "
                f"or call signal_coordinator('OBJECTIVE_COMPLETE' or 'AGREE_TO_CLOSE') / pass_turn to confirm closure."
            )
            room_ev = await self._log_event(
                session_id=session_id,
                wave_id=wave_id,
                seat_id=None,
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload={
                    "message": room_msg,
                    "signal_type": signal_type,
                    "initiator_seat_id": seat_id,
                    "summary": summary,
                    "artifact_paths": artifact_paths,
                },
            )
            await self._broadcast({
                "type": "ROOM_EVENT",
                "session_id": session_id,
                "message": room_msg,
                "signal_type": signal_type,
                "initiator": seat_id,
                "seq_id": getattr(room_ev, "seq_id", 0),
            })

            # 5. Check if no other active seats (e.g. single-seat council)
            new_state = ClosingWindowState(
                session_id=session_id,
                initiator_seat_id=seat_id,
                initiator_display_name=initiator_display,
                summary=summary,
                artifact_paths=artifact_paths,
                pending_seat_ids=set(other_active_ids),
                agreed_seat_ids={seat_id},
                wave_id=wave_id,
            )

            if len(other_active_ids) == 0:
                logger.info(f"Session {session_id}: Single-seat council; all members agreed; completing handoff immediately.")
                await self._complete_handoff(session_id, new_state)
                return {
                    "status": "success",
                    "signal_type": signal_type,
                    "message": "Single active seat handoff completed with unanimous consensus.",
                    "seq_id": getattr(sig_ev, "seq_id", 0),
                }

            # 6. Record state and wake all other ACTIVE seats once
            self._closing_states[session_id] = new_state
            self.queue_seat_wake(session_id, list(other_active_ids))

            return {
                "status": "success",
                "signal_type": signal_type,
                "message": f"Closing ticket issued (1/{len(active_seats)} agreed). Waking active peers for confirmation.",
                "seq_id": getattr(sig_ev, "seq_id", 0),
            }

    async def _handle_object_to_close_locked(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        wave_id: int,
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Locked implementation of OBJECT_TO_CLOSE transition."""
        sess = await self._get_session(session_id)
        sess_status = getattr(sess, "status", "") if sess else ""
        if not sess or sess_status in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
            return {
                "status": "error",
                "code": "INVALID_SESSION_STATUS",
                "message": f"Cannot object to closing when session status is '{sess_status or 'NOT_FOUND'}'.",
            }

        cost_kw = dict(step_cost_kwargs or {})
        sig_ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="SIGNAL_COORDINATOR",
            visibility="PUBLIC",
            payload={
                "signal_type": "OBJECT_TO_CLOSE",
                "summary": summary,
            },
            **cost_kw,
        )

        # Cancel closing window state
        self._closing_states.pop(session_id, None)

        # Revert session status to RUNNING, Coordinator remains dormant (0 calls)
        if hasattr(self.storage, "update_session"):
            await self._storage_call(self.storage.update_session, session_id=session_id, status="RUNNING", closing_initiator_seat_id=None)
        elif hasattr(self.storage, "update_session_status"):
            await self._storage_call(self.storage.update_session_status, "RUNNING", session_id=session_id, closing_initiator_seat_id=None)
        else:
            await self._update_session_status(session_id, "RUNNING")

        await self._broadcast({
            "type": "SESSION_STATUS",
            "session_id": session_id,
            "status": "RUNNING",
        })

        # Post neutral room event note
        seat = await self._get_seat(seat_id, session_id)
        display_name = getattr(seat, "display_name", seat_id) if seat else seat_id
        note = f"[ROOM] Seat '{display_name}' objected to closing: {summary}. Session returned to RUNNING."

        room_ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=None,
            event_type="SYSTEM_NOTE",
            visibility="PUBLIC",
            payload={
                "message": note,
                "signal_type": "OBJECT_TO_CLOSE",
                "objector_seat_id": seat_id,
                "summary": summary,
            },
        )
        await self._broadcast({
            "type": "ROOM_EVENT",
            "session_id": session_id,
            "message": note,
            "signal_type": "OBJECT_TO_CLOSE",
            "seat_id": seat_id,
            "seq_id": getattr(room_ev, "seq_id", 0),
        })

        logger.info(f"Session {session_id}: Closing window cancelled by seat {seat_id}. Reverted to RUNNING.")
        return {
            "status": "success",
            "signal_type": "OBJECT_TO_CLOSE",
            "message": "Closing window cancelled. Session returned to RUNNING.",
            "seq_id": getattr(sig_ev, "seq_id", 0),
        }

    async def _handle_object_to_close(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        wave_id: int,
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Handle signal_coordinator(OBJECT_TO_CLOSE): abort closing window immediately and revert to RUNNING."""
        async with self._get_closing_lock(session_id):
            return await self._handle_object_to_close_locked(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                wave_id=wave_id,
                step_cost_kwargs=step_cost_kwargs,
            )

    async def cancel_closing_window(
        self,
        session_id: str,
        reason: str = "",
    ) -> Dict[str, Any]:
        """Cancel an active CLOSING_WINDOW on behalf of the Observer/Coordinator and restore RUNNING."""
        async with self._get_closing_lock(session_id):
            sess = await self._get_session(session_id)
            sess_status = getattr(sess, "status", "") if sess else ""
            if not sess:
                return {"status": "error", "message": f"Session '{session_id}' not found."}
            if sess_status != "CLOSING_WINDOW":
                self._closing_states.pop(session_id, None)
                return {
                    "status": "no_op",
                    "session_status": sess_status,
                    "message": f"Session '{session_id}' is in status '{sess_status}', not CLOSING_WINDOW.",
                }

            self._closing_states.pop(session_id, None)
            if hasattr(self.storage, "update_session"):
                await self._storage_call(
                    self.storage.update_session,
                    session_id=session_id,
                    status="RUNNING",
                    closing_initiator_seat_id=None,
                )
            elif hasattr(self.storage, "update_session_status"):
                await self._storage_call(
                    self.storage.update_session_status,
                    "RUNNING",
                    session_id=session_id,
                    closing_initiator_seat_id=None,
                )
            else:
                await self._update_session_status(session_id, "RUNNING")

            await self._broadcast({
                "type": "SESSION_STATUS",
                "session_id": session_id,
                "status": "RUNNING",
            })

            note_reason = reason.strip() or "Cancelled by Observer Control-Plane."
            note = f"[ROOM] Closing window cancelled ({note_reason}). Session returned to RUNNING."
            current_wave = self._current_wave_ids.get(session_id, 0)
            room_ev = await self._log_event(
                session_id=session_id,
                wave_id=current_wave,
                seat_id="OBSERVER",
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload={
                    "message": note,
                    "signal_type": "CANCEL_CLOSING_WINDOW",
                    "reason": note_reason,
                },
            )
            await self._broadcast({
                "type": "ROOM_EVENT",
                "session_id": session_id,
                "message": note,
                "signal_type": "CANCEL_CLOSING_WINDOW",
                "seq_id": getattr(room_ev, "seq_id", 0),
            })
            return {
                "status": "success",
                "session_id": session_id,
                "session_status": "RUNNING",
                "seq_id": getattr(room_ev, "seq_id", 0),
            }

    async def _handle_request_assistance(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        artifact_paths: List[str],
        wave_id: int,
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Handle non-blocking REQUEST_ASSISTANCE petition."""
        cost_kw = dict(step_cost_kwargs or {})
        safe_artifacts = _filter_public_artifact_paths(artifact_paths)
        payload = {
            "session_id": session_id,
            "seat_id": seat_id,
            "summary": summary,
            "artifact_paths": safe_artifacts,
            "signal_type": "REQUEST_ASSISTANCE",
        }

        # Log COORDINATOR_PETITION event in storage
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="COORDINATOR_PETITION",
            visibility="PUBLIC",
            payload=payload,
            **cost_kw,
        )

        # Broadcast petition event to UI / WebSocket
        await self._broadcast({
            "type": "COORDINATOR_PETITION",
            "session_id": session_id,
            "seat_id": seat_id,
            "summary": summary,
            "artifact_paths": safe_artifacts,
            "seq_id": getattr(ev, "seq_id", 0),
        })

        # Non-blocking notification to coordinator callback
        if self.coordinator_callback:
            try:
                res = self.coordinator_callback(session_id, payload)
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                logger.error(f"Error in coordinator_callback: {e}")

        if hasattr(self, "coordinator") and self.coordinator:
            try:
                if hasattr(self.coordinator, "on_petition"):
                    res = self.coordinator.on_petition(session_id, payload)
                    if inspect.isawaitable(res):
                        await res
            except Exception as e:
                logger.error(f"Error notifying coordinator of petition: {e}")

        return {
            "status": "success",
            "signal_type": "REQUEST_ASSISTANCE",
            "message": "Petition delivered to Coordinator. Council execution continues uninterrupted.",
            "seq_id": getattr(ev, "seq_id", 0),
        }

    async def _handle_seat_passed(
        self,
        session_id: str,
        seat_id: str,
        reason: str = "",
        wave_id: Optional[int] = None,
    ) -> None:
        """Handle seat pass turn during CLOSING_WINDOW state machine."""
        async with self._get_closing_lock(session_id):
            closing_state = self._closing_states.get(session_id)
            if not closing_state:
                return

            sess = await self._get_session(session_id)
            if not sess or getattr(sess, "status", "") != "CLOSING_WINDOW":
                return

            if self.is_seat_removed(session_id, seat_id):
                return

            # Check if the pass reason explicitly indicates an un-negated objection or unreadiness
            effective_wave_id = wave_id if wave_id is not None else closing_state.wave_id
            if _reason_objects_to_close(reason):
                logger.info(f"Seat {seat_id} objected to closing during pass_turn: {reason}")
                await self._handle_object_to_close_locked(
                    session_id=session_id,
                    seat_id=seat_id,
                    summary=f"Objected to closing during pass_turn: {reason}",
                    wave_id=effective_wave_id,
                )
                return

            # Same-wave pass_turn inside an active wave cannot confirm a ticket issued in that same wave
            if wave_id is not None and wave_id <= closing_state.wave_id:
                logger.info(
                    f"Seat {seat_id} passed in wave {wave_id} <= closing ticket wave {closing_state.wave_id}; "
                    f"deferring close agreement until peer sees the ticket."
                )
                return

            closing_state.agreed_seat_ids.add(seat_id)
            closing_state.pending_seat_ids.discard(seat_id)

            all_seats = await self._list_seats(session_id)
            active_seats = [
                s for s in all_seats
                if getattr(s, "status", "ACTIVE") != "REMOVED"
                and not self.is_seat_removed(session_id, getattr(s, "id", ""))
            ]
            active_id_set = {getattr(s, "id", "") for s in active_seats if getattr(s, "id", "")}
            for aid in active_id_set:
                if aid not in closing_state.agreed_seat_ids:
                    closing_state.pending_seat_ids.add(aid)
            closing_state.pending_seat_ids.intersection_update(active_id_set)

            total_active = len(active_seats)
            agreed_count = len(closing_state.agreed_seat_ids & active_id_set)

            logger.info(f"Seat {seat_id} concurred in CLOSING_WINDOW ({agreed_count}/{total_active}). Pending: {closing_state.pending_seat_ids}")

            seat_obj = next((s for s in active_seats if s.id == seat_id), None)
            display_name = getattr(seat_obj, "display_name", seat_id) if seat_obj else seat_id
            progress_msg = f"[ROOM] Seat '{display_name}' agreed to the Closing Ticket ({agreed_count}/{total_active} members agreed)."
            await self._log_event(
                session_id=session_id,
                wave_id=effective_wave_id,
                seat_id=None,
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload={"message": progress_msg, "agreed_count": agreed_count, "total_active": total_active},
            )
            await self._broadcast({
                "type": "ROOM_EVENT",
                "session_id": session_id,
                "message": progress_msg,
                "agreed_count": agreed_count,
                "total_active": total_active,
            })

            # Check if ALL active members have agreed
            if total_active > 0 and agreed_count >= total_active and len(closing_state.pending_seat_ids) == 0:
                consensus_msg = (
                    f"[ROOM] All council members ({agreed_count}/{total_active}) have unanimously agreed "
                    f"to the Closing Ticket. Asking Coordinator to handle from here."
                )
                await self._log_event(
                    session_id=session_id,
                    wave_id=closing_state.wave_id,
                    seat_id=None,
                    event_type="SYSTEM_NOTE",
                    visibility="PUBLIC",
                    payload={"message": consensus_msg},
                )
                await self._broadcast({
                    "type": "ROOM_EVENT",
                    "session_id": session_id,
                    "message": consensus_msg,
                })
                await self._complete_handoff(session_id, closing_state)

    async def _complete_handoff(
        self,
        session_id: str,
        closing_state: Optional[ClosingWindowState] = None,
    ) -> None:
        """Complete upward handoff transition idempotently when closing window is uncontested."""
        # Idempotency guard BEFORE any await so concurrent callers cannot fire duplicate handoffs
        if session_id in self._handoff_in_progress:
            return
        self._handoff_in_progress.add(session_id)
        popped_state = self._closing_states.pop(session_id, None)
        effective_state = closing_state or popped_state

        try:
            session = await self._get_session(session_id)
            if not session:
                return
            current_status = getattr(session, "status", "")
            if current_status in ("COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
                return

            auto_close = getattr(session, "auto_close_on_handoff", False)
            if not auto_close and hasattr(session, "config"):
                auto_close = session.config.get("auto_close_on_handoff", False)
            if not auto_close and hasattr(session, "config_json"):
                try:
                    cfg = json.loads(session.config_json) if isinstance(session.config_json, str) else session.config_json
                    auto_close = cfg.get("auto_close_on_handoff", False)
                except Exception:
                    pass

            final_status = "COMPLETED" if auto_close else "AWAITING_REVIEW"

            # Pause all seats and clear pending wake queues in the engine
            if session_id in self._pause_events:
                self._pause_events[session_id].clear()
            timer = self._coalesce_timer_tasks.pop(session_id, None)
            if timer and not timer.done():
                timer.cancel()
            self._coalesce_queues.pop(session_id, None)
            self._paused_coalesce_queues.pop(session_id, None)

            # Update session status in storage
            if final_status == "COMPLETED" and hasattr(self.storage, "set_completed"):
                await self._storage_call(self.storage.set_completed, session_id=session_id)
            elif final_status == "AWAITING_REVIEW" and hasattr(self.storage, "set_awaiting_review"):
                await self._storage_call(self.storage.set_awaiting_review, session_id=session_id)
            elif hasattr(self.storage, "update_session_status"):
                await self._storage_call(self.storage.update_session_status, final_status, session_id=session_id)
            elif hasattr(self.storage, "update_session"):
                await self._storage_call(self.storage.update_session, session_id=session_id, status=final_status)
            else:
                await self._update_session_status(session_id, final_status)

            # Park all active seats
            seats = await self._list_seats(session_id)
            for s in seats:
                sid = getattr(s, "id", "")
                if sid and getattr(s, "status", "ACTIVE") != "REMOVED" and not self.is_seat_removed(session_id, sid):
                    await self._update_seat_state(sid, "PARKED", session_id)

            # Broadcast session status
            await self._broadcast({
                "type": "SESSION_STATUS",
                "session_id": session_id,
                "status": final_status,
            })

            # Log handoff event
            initiator = effective_state.initiator_seat_id if effective_state else getattr(session, "closing_initiator_seat_id", "council")
            summary = effective_state.summary if effective_state else ""
            artifacts = effective_state.artifact_paths if effective_state else []

            handoff_payload = {
                "session_id": session_id,
                "status": final_status,
                "initiator_seat_id": initiator,
                "summary": summary,
                "artifact_paths": artifacts,
                "auto_closed": bool(auto_close),
            }

            await self._log_event(
                session_id=session_id,
                wave_id=self._current_wave_ids.get(session_id, 0),
                seat_id=initiator,
                event_type="HANDOFF",
                visibility="PUBLIC",
                payload=handoff_payload,
            )

            await self._broadcast({
                "type": "HANDOFF_AWAITING_REVIEW" if final_status == "AWAITING_REVIEW" else "COUNCIL_COMPLETED",
                "session_id": session_id,
                "payload": handoff_payload,
            })

            # Notify Coordinator / CouncilManager
            await self._notify_handoff(session_id, handoff_payload)
            logger.info(f"Session {session_id}: Upward handoff complete -> {final_status}. Initiator: {initiator}")
        finally:
            self._handoff_in_progress.discard(session_id)

    async def _notify_handoff(self, session_id: str, payload: Dict[str, Any]) -> None:
        """Notify Coordinator and/or CouncilManager about council handoff."""
        if self.handoff_callback:
            try:
                res = self.handoff_callback(session_id, payload)
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                logger.error(f"Error in handoff_callback for session {session_id}: {e}")

        if hasattr(self, "council_manager") and self.council_manager:
            try:
                if hasattr(self.council_manager, "on_handoff"):
                    res = self.council_manager.on_handoff(session_id, payload)
                    if inspect.isawaitable(res):
                        await res
            except Exception as e:
                logger.error(f"Error notifying council_manager for session {session_id}: {e}")

        if hasattr(self, "coordinator") and self.coordinator:
            try:
                if hasattr(self.coordinator, "on_council_handoff"):
                    res = self.coordinator.on_council_handoff(session_id, payload)
                    if inspect.isawaitable(res):
                        await res
                elif hasattr(self.coordinator, "handle_handoff"):
                    res = self.coordinator.handle_handoff(session_id, payload)
                    if inspect.isawaitable(res):
                        await res
            except Exception as e:
                logger.error(f"Error notifying coordinator for session {session_id}: {e}")

    # -----------------------------------------------------------------------
    # Direct Engine Invocation Primitives (API / Test Convenience)
    # -----------------------------------------------------------------------

    async def _handle_milestone_ready(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        artifact_paths: List[str],
        label: str,
        wave_id: int,
        signal_type: str = "MILESTONE_READY",
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Handle non-blocking MILESTONE_READY or READY_FOR_REVIEW checkpoint (zero voting, never pauses)."""
        cost_kw = dict(step_cost_kwargs or {})
        tag_info: Optional[Dict[str, str]] = None
        if self.git_ledger and (signal_type == "MILESTONE_READY" or label):
            try:
                tag_info = await asyncio.to_thread(
                    self.git_ledger.create_milestone_tag,
                    label=label,
                    message=summary,
                    seat_id=seat_id,
                    wave_id=wave_id,
                )
            except Exception as exc:
                logger.warning(f"Failed creating milestone Git tag for {session_id}: {exc}")

        git_tag = tag_info.get("tag") if tag_info else None
        commit_sha = tag_info.get("commit_sha") if tag_info else None
        safe_artifacts = _filter_public_artifact_paths(artifact_paths)
        payload: Dict[str, Any] = {
            "session_id": session_id,
            "seat_id": seat_id,
            "signal_type": signal_type,
            "label": label or (git_tag or f"w{wave_id}"),
            "summary": summary,
            "artifact_paths": safe_artifacts,
            "git_tag": git_tag,
            "commit_sha": commit_sha,
            "wave_id": wave_id,
        }

        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="MILESTONE_READY" if signal_type == "MILESTONE_READY" else "READY_FOR_REVIEW",
            visibility="PUBLIC",
            payload=payload,
            git_commit_sha=commit_sha,
            **cost_kw,
        )

        card_msg = {
            "type": "MILESTONE_CARD",
            "session_id": session_id,
            "seat_id": seat_id,
            "signal_type": signal_type,
            "label": payload["label"],
            "summary": summary,
            "artifact_paths": payload["artifact_paths"],
            "git_tag": git_tag,
            "commit_sha": commit_sha,
            "wave_id": wave_id,
            "seq_id": getattr(ev, "seq_id", 0),
        }
        await self._broadcast(card_msg)

        if self.coordinator_callback:
            try:
                cb_res = self.coordinator_callback(session_id, card_msg)
                if inspect.isawaitable(cb_res):
                    await cb_res
            except Exception as exc:
                logger.error(f"Error in coordinator_callback for {signal_type}: {exc}")

        return {
            "status": "success",
            "signal_type": signal_type,
            "label": payload["label"],
            "git_tag": git_tag,
            "commit_sha": commit_sha,
            "seq_id": getattr(ev, "seq_id", 0),
            "event_logged": True,
            "end_turn": False,
            "message": (
                f"Milestone '{payload['label']}' recorded"
                + (f" (Git tag: {git_tag})" if git_tag else "")
                + ". Room remains open — continue working or pass_turn to rest cleanly at QUIET_PARKED."
                if signal_type == "MILESTONE_READY"
                else "Flagged ready for Observer review (no closing vote required). Room remains open — pass_turn when done."
            ),
        }

    async def _dispatch_signal_coordinator(
        self,
        *,
        session_id: str,
        seat_id: str,
        signal_type: str,
        summary: str,
        artifact_paths: List[str],
        label: str = "",
        wave_id: int = 0,
        step_cost_kwargs: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Unified v2.4 non-voting signal_coordinator dispatcher (with graceful legacy compatibility)."""
        sig = str(signal_type or "MILESTONE_READY").strip().upper()
        sess = await self._get_session(session_id)
        sess_status = getattr(sess, "status", "RUNNING") if sess else "RUNNING"
        mode = (getattr(sess, "lifecycle_mode", None) or "").strip().lower()

        if sig == "MILESTONE_READY":
            return await self._handle_milestone_ready(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifact_paths,
                label=label,
                wave_id=wave_id,
                signal_type="MILESTONE_READY",
                step_cost_kwargs=step_cost_kwargs,
            )

        if sig == "READY_FOR_REVIEW":
            mapped = "MILESTONE_READY" if mode in ("continuous", "bounded") else "READY_FOR_REVIEW"
            return await self._handle_milestone_ready(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifact_paths,
                label=label,
                wave_id=wave_id,
                signal_type=mapped,
                step_cost_kwargs=step_cost_kwargs,
            )

        if sig == "REQUEST_ASSISTANCE":
            res = await self._handle_request_assistance(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifact_paths,
                wave_id=wave_id,
                step_cost_kwargs=step_cost_kwargs,
            )
            res["event_logged"] = (res.get("status") == "success")
            res["end_turn"] = False
            return res

        # Graceful legacy handling for old prompts/models/tests
        if sig in ("OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE"):
            if sess_status == "CLOSING_WINDOW":
                res = await self._handle_objective_complete(
                    session_id=session_id,
                    seat_id=seat_id,
                    summary=summary,
                    artifact_paths=artifact_paths,
                    wave_id=wave_id,
                    signal_type=sig,
                    step_cost_kwargs=step_cost_kwargs,
                )
                res["event_logged"] = (res.get("status") == "success")
                res["end_turn"] = True
                return res
            mapped = "MILESTONE_READY" if mode in ("continuous", "bounded") else "READY_FOR_REVIEW"
            res = await self._handle_milestone_ready(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifact_paths,
                label=label,
                wave_id=wave_id,
                signal_type=mapped,
                step_cost_kwargs=step_cost_kwargs,
            )
            res["deprecated_signal"] = sig
            res["message"] = (
                f"Legacy '{sig}' mapped to non-blocking '{mapped}' (closing votes are retired). "
                + res["message"]
            )
            return res

        if sig == "OBJECT_TO_CLOSE":
            if sess_status == "CLOSING_WINDOW":
                res = await self._handle_object_to_close(
                    session_id=session_id,
                    seat_id=seat_id,
                    summary=summary,
                    wave_id=wave_id,
                    step_cost_kwargs=step_cost_kwargs,
                )
                res["event_logged"] = (res.get("status") == "success")
                res["end_turn"] = True
                return res
            return {
                "status": "success",
                "signal_type": "OBJECT_TO_CLOSE",
                "deprecated_signal": "OBJECT_TO_CLOSE",
                "event_logged": False,
                "end_turn": False,
                "message": "Closing votes are retired — the council stays open automatically. Use post_board or REQUEST_ASSISTANCE if work remains.",
            }

        return {
            "status": "error",
            "code": "INVALID_SIGNAL_TYPE",
            "event_logged": False,
            "end_turn": False,
            "message": f"Unknown signal_type '{signal_type}'. Expected MILESTONE_READY, READY_FOR_REVIEW, or REQUEST_ASSISTANCE.",
        }

    async def signal_coordinator(
        self,
        session_id: str,
        seat_id: str,
        signal_type: str,
        summary: str,
        artifact_paths: Optional[List[str]] = None,
        wave_id: Optional[int] = None,
        label: str = "",
    ) -> Dict[str, Any]:
        """Direct signal_coordinator invocation handler."""
        w_id = wave_id if wave_id is not None else self._current_wave_ids.get(session_id, 0)
        return await self._dispatch_signal_coordinator(
            session_id=session_id,
            seat_id=seat_id,
            signal_type=signal_type,
            summary=summary,
            artifact_paths=artifact_paths or [],
            label=label,
            wave_id=w_id,
        )

    async def post_board(
        self,
        session_id: str,
        seat_id: str,
        message: str,
        mentions: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Post a public message to council board via shared _publish_board_post() routing."""
        raw_mentions = list(mentions or [])
        all_seats = await self._list_seats(session_id)
        seat_infos = [self._to_seat_info(s) for s in all_seats]
        wave_id = self._current_wave_ids.get(session_id, 0)

        pre_routing = self._resolve_post_routing(
            session_id=session_id,
            sender_id=seat_id,
            msg=message,
            raw_mentions=raw_mentions,
            seat_infos=seat_infos,
        )
        if pre_routing["bounce_target"]:
            target_err = pre_routing["bounce_target"]
            return {
                "status": "error",
                "code": "SEAT_REMOVED",
                "error": f"{target_err} is no longer in this council",
                "message": f"{target_err} is no longer in this council",
            }
        if pre_routing["invalid_recipient"]:
            bad = ", ".join(pre_routing["invalid_targets"]) or seat_id
            peers_hint = ", ".join(pre_routing["active_peer_ids"]) or "none"
            return {
                "status": "error",
                "code": "INVALID_RECIPIENT",
                "error": f"No valid active peer recipients found for mentions [{bad}].",
                "message": f"No valid active peer recipients found for mentions [{bad}]. Active peer seat_ids: [{peers_hint}].",
            }

        bounce_target, posted_ok, seq_id = await self._publish_board_post_ex(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            message=message,
            raw_mentions=raw_mentions,
            seat_infos=seat_infos,
            cost_kwargs={},
        )
        if bounce_target:
            return {
                "status": "error",
                "code": "SEAT_REMOVED",
                "error": f"{bounce_target} is no longer in this council",
                "message": f"{bounce_target} is no longer in this council",
            }
        if not posted_ok:
            return {"status": "error", "message": "Failed to publish board post."}
        res: Dict[str, Any] = {"status": "success", "seq_id": seq_id}
        if pre_routing["invalid_targets"]:
            res["ignored_unknown_mentions"] = pre_routing["invalid_targets"]
        return res

    async def whisper(
        self,
        session_id: str,
        seat_id: str,
        to_seats: List[str],
        message: str,
    ) -> Dict[str, Any]:
        """Send a private whisper with normalized bounce checking and checkpoint stripping."""
        clean_msg, _ = _strip_memory_checkpoints(str(message or ""))
        if not clean_msg.strip():
            return {
                "status": "error",
                "code": "INVALID_ARGUMENTS",
                "error": "Whisper message must be non-empty after stripping private memory checkpoints.",
                "message": "Whisper message must be non-empty after stripping private memory checkpoints.",
            }
        all_seats = await self._list_seats(session_id)
        seat_infos = [self._to_seat_info(s) for s in all_seats]

        resolved_recipients: List[str] = []
        for ts in to_seats:
            clean_ts = str(ts or "").strip().lstrip("@")
            if not clean_ts:
                continue
            resolved_id = self._resolve_seat_id(clean_ts, seat_infos)
            if self.is_seat_removed(session_id, clean_ts) or self.is_seat_removed(session_id, resolved_id):
                target_err = resolved_id if self.is_seat_removed(session_id, resolved_id) else clean_ts
                return {
                    "status": "error",
                    "code": "SEAT_REMOVED",
                    "error": f"{target_err} is no longer in this council",
                    "message": f"{target_err} is no longer in this council",
                }
            resolved_recipients.append(resolved_id)

        wave_id = self._current_wave_ids.get(session_id, 0)
        active_peer_id_set = {
            s.id for s in seat_infos
            if s.id != seat_id and not self.is_seat_removed(session_id, s.id)
        }
        active_recipients = [
            r for r in resolved_recipients
            if r in active_peer_id_set
        ]
        if not active_recipients:
            peers_hint = ", ".join(sorted(active_peer_id_set)) or "none"
            targeted_ctrl = any(
                str(ts or "").strip().lstrip("@").lower() in NON_SEAT_CONTROL_MENTIONS
                for ts in to_seats
            )
            ctrl_hint = (
                " To message the Observer or Coordinator, use `post_board(mentions=['@observer'])` or `signal_coordinator(...)` instead of `whisper`."
                if targeted_ctrl
                else ""
            )
            return {
                "status": "error",
                "code": "INVALID_RECIPIENT",
                "error": f"No valid active peer recipients found in to_seats={to_seats}.{ctrl_hint}",
                "message": f"No valid active peer recipients found in to_seats={to_seats}. Active peer seat_ids: [{peers_hint}].{ctrl_hint}",
            }
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="WHISPER",
            visibility="WHISPER",
            target_seats=active_recipients,
            payload={"message": clean_msg, "to_seats": active_recipients},
        )
        await self._broadcast({
            "type": "WHISPER",
            "session_id": session_id,
            "from_seat": seat_id,
            "to_seats": active_recipients,
            "message": clean_msg,
            "seq_id": getattr(ev, "seq_id", 0),
        })

        self.queue_seat_wake(session_id, active_recipients)
        return {"status": "success", "seq_id": getattr(ev, "seq_id", 0)}

    async def pass_turn(
        self,
        session_id: str,
        seat_id: str,
        reason: str = "",
    ) -> Dict[str, Any]:
        """Voluntarily pass turn and transition seat to PARKED."""
        wave_id = self._current_wave_ids.get(session_id, 0)
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="PASS",
            visibility="PRIVATE",
            payload={"reason": reason},
        )
        await self._update_seat_state(seat_id, "PARKED", session_id)
        await self._handle_seat_passed(session_id, seat_id, reason=reason, wave_id=None)
        return {"status": "success", "seat_id": seat_id, "state": "PARKED", "seq_id": getattr(ev, "seq_id", 0)}

    # -----------------------------------------------------------------------
    # Storage & Helper Wrappers
    # -----------------------------------------------------------------------

    @staticmethod
    def _supports_kwarg(fn: Any, kwarg: str) -> bool:
        try:
            sig = inspect.signature(fn)
            if kwarg in sig.parameters:
                return True
            return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        except (TypeError, ValueError):
            return False

    async def _storage_call(self, func: Callable, *args: Any, **kwargs: Any) -> Any:
        """Call a storage method that may be sync or async."""
        res = func(*args, **kwargs)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _get_session(self, session_id: str) -> Any:
        if hasattr(self.storage, "async_get_session"):
            return await self.storage.async_get_session(session_id)
        res = self.storage.get_session(session_id)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _update_session_status(self, session_id: str, status: str) -> None:
        if hasattr(self.storage, "async_update_session"):
            await self.storage.async_update_session(session_id, status=status)
        elif hasattr(self.storage, "update_session"):
            res = self.storage.update_session(session_id, status=status)
            if inspect.isawaitable(res):
                await res

    async def _list_seats(self, session_id: str) -> List[Any]:
        if hasattr(self.storage, "async_list_seats"):
            return await self.storage.async_list_seats(session_id)
        res = self.storage.list_seats(session_id)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _get_seat(self, seat_id: str, session_id: Optional[str] = None) -> Any:
        if hasattr(self.storage, "async_get_seat"):
            return await self.storage.async_get_seat(seat_id, session_id=session_id)
        res = self.storage.get_seat(seat_id, session_id=session_id)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _update_seat_state(
        self,
        seat_id: str,
        state: str,
        session_id: Optional[str] = None,
        error: Optional[str] = None,
    ) -> None:
        if state == "QUEUED" and session_id:
            session = await self._get_session(session_id)
            if session and getattr(session, "status", "RUNNING") in ("PAUSED", "QUIET_PARKED", "AWAITING_REVIEW", "COMPLETED", "TERMINATED", "BUDGET_PAUSED"):
                return
            active_task = self._active_seat_tasks.get((session_id, seat_id))
            if active_task is not None and not active_task.done() and active_task is not asyncio.current_task():
                return

        if hasattr(self.storage, "async_update_seat_state"):
            await self.storage.async_update_seat_state(seat_id, state, session_id=session_id)
        elif hasattr(self.storage, "update_seat_state"):
            res = self.storage.update_seat_state(seat_id, state, session_id=session_id)
            if inspect.isawaitable(res):
                await res
        bcast: Dict[str, Any] = {
            "type": "SEAT_STATE",
            "seat_id": seat_id,
            "state": state,
            "session_id": session_id,
        }
        if error:
            bcast["error"] = error
        await self._broadcast(bcast)

    async def _get_events(self, session_id: str) -> List[Any]:
        if hasattr(self.storage, "async_get_events"):
            return await self.storage.async_get_events(session_id)
        res = self.storage.get_events(session_id)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _log_event(
        self,
        session_id: str,
        wave_id: int,
        seat_id: Optional[str],
        event_type: str,
        visibility: str,
        payload: Dict[str, Any],
        target_seats: Optional[List[str]] = None,
        git_commit_sha: Optional[str] = None,
        input_tokens: int = 0,
        cached_tokens: int = 0,
        output_tokens: int = 0,
        cost_usd: float = 0.0,
        charge_cost: bool = True,
    ) -> Any:
        target_fn = self.storage.async_log_event if hasattr(self.storage, "async_log_event") else self.storage.log_event
        call_kwargs: Dict[str, Any] = {
            "session_id": session_id,
            "wave_id": wave_id,
            "seat_id": seat_id,
            "event_type": event_type,
            "visibility": visibility,
            "target_seats": target_seats or [],
            "payload": payload,
            "git_commit_sha": git_commit_sha,
            "input_tokens": input_tokens,
            "cached_tokens": cached_tokens,
            "output_tokens": output_tokens,
            "cost_usd": cost_usd,
        }
        if not charge_cost:
            if self._supports_kwarg(target_fn, "charge_cost"):
                call_kwargs["charge_cost"] = False
            else:
                call_kwargs["cost_usd"] = 0.0

        res = target_fn(**call_kwargs)
        if inspect.isawaitable(res):
            return await res
        return res

    async def _record_cost(
        self,
        session_id: str,
        seat_id: str,
        cost_usd: float,
        input_tokens: int,
        cached_tokens: int,
        output_tokens: int,
    ) -> Optional[Dict[str, Any]]:
        res: Any = None
        if hasattr(self.storage, "async_record_cost"):
            res = await self.storage.async_record_cost(
                session_id=session_id,
                seat_id=seat_id,
                cost_usd=cost_usd,
                input_tokens=input_tokens,
                cached_tokens=cached_tokens,
                output_tokens=output_tokens,
            )
        elif hasattr(self.storage, "record_cost"):
            res = self.storage.record_cost(
                session_id=session_id,
                seat_id=seat_id,
                cost_usd=cost_usd,
                input_tokens=input_tokens,
                cached_tokens=cached_tokens,
                output_tokens=output_tokens,
            )
            if inspect.isawaitable(res):
                res = await res
        return res if isinstance(res, dict) else None

    async def _sync_budget_paused_state(
        self,
        session_id: str,
        current_cost: Optional[float] = None,
        budget_limit: Optional[float] = None,
    ) -> None:
        """Ensure Watchdog BUDGET_PAUSED notification & SYSTEM_NOTE fire even if storage flipped status."""
        if session_id in self._budget_paused_notified:
            return
        session = await self._get_session(session_id)
        if not session:
            return
        status_str = getattr(session, "status", "RUNNING")
        if status_str in ("COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
            return

        tot = float(getattr(session, "total_cost_usd", current_cost or 0.0) or 0.0)
        lim = float(getattr(session, "budget_limit_usd", budget_limit or 0.0) or 0.0)
        if self.watchdog.check_budget_limit(tot, lim):
            return

        if session_id in self._pause_events:
            self._pause_events[session_id].clear()
        timer = self._coalesce_timer_tasks.pop(session_id, None)
        if timer and not timer.done():
            timer.cancel()

        self._budget_paused_notified.add(session_id)

        if status_str != "BUDGET_PAUSED":
            await self.watchdog.evaluate(session_id, self.storage)
            return

        # Storage already flipped status to BUDGET_PAUSED before Watchdog ran
        msg = f"Budget limit reached (${tot:.4f} / ${lim:.2f}). Session paused to protect wallet."
        logger.warning(f"Watchdog sync: {msg} for session {session_id}")
        await self._log_event(
            session_id=session_id,
            wave_id=0,
            seat_id=None,
            event_type="SYSTEM_NOTE",
            visibility="PUBLIC",
            payload={
                "content": msg,
                "current_cost_usd": tot,
                "budget_limit_usd": lim,
            },
        )
        await self._handle_watchdog_event({
            "event": "BUDGET_PAUSED",
            "session_id": session_id,
            "message": msg,
            "current_cost_usd": tot,
            "budget_limit_usd": lim,
        })
        await self._broadcast({
            "type": "SESSION_STATUS",
            "session_id": session_id,
            "status": "BUDGET_PAUSED",
        })

    async def _run_watchdog(self, session_id: str) -> None:
        if not hasattr(self, "_watchdog_locks"):
            self._watchdog_locks = {}
        wlock = self._watchdog_locks.setdefault(session_id, asyncio.Lock())
        async with wlock:
            await self._run_watchdog_locked(session_id)

    async def _run_watchdog_locked(self, session_id: str) -> None:
        pending_waves = self._pending_waves_count(session_id)
        sess_before = await self._get_session(session_id)
        prev_status = getattr(sess_before, "status", "") if sess_before else ""

        # Check v2.4 bounded / continuous per-cycle guardrails before quiet-room park,
        # but ALWAYS enforce hard wallet budget_limit_usd first so BUDGET_PAUSED is never masked.
        if sess_before and prev_status == "RUNNING":
            cur_cost = float(getattr(sess_before, "total_cost_usd", 0.0) or 0.0)
            budget_limit = float(getattr(sess_before, "budget_limit_usd", 10.0) or 0.0)
            if self.watchdog.check_budget_limit(cur_cost, budget_limit):
                mode = (getattr(sess_before, "lifecycle_mode", None) or "").strip().lower()
                cur_wave = self._current_wave_ids.get(session_id, 0)
                cycle_start_wave = int(getattr(sess_before, "cycle_start_wave", 0) or 0)
                cycle_start_cost = float(getattr(sess_before, "cycle_start_cost_usd", 0.0) or 0.0)
                waves_this_cycle = max(0, cur_wave - cycle_start_wave)
                cost_this_cycle = max(0.0, cur_cost - cycle_start_cost)

                max_waves_total = getattr(sess_before, "max_waves", None)
                max_waves_cycle = getattr(sess_before, "max_waves_per_cycle", None)
                cycle_budget = getattr(sess_before, "cycle_budget_usd", None)

                hit_reason: Optional[str] = None
                if max_waves_total is not None and int(max_waves_total) > 0 and cur_wave >= int(max_waves_total):
                    hit_reason = f"Reached max_waves cap ({cur_wave}/{int(max_waves_total)})"
                elif max_waves_cycle is not None and int(max_waves_cycle) > 0 and waves_this_cycle >= int(max_waves_cycle):
                    hit_reason = f"Reached max_waves_per_cycle cap ({waves_this_cycle}/{int(max_waves_cycle)})"
                elif cycle_budget is not None and float(cycle_budget) > 0.0 and cost_this_cycle >= float(cycle_budget):
                    hit_reason = f"Reached cycle_budget_usd cap (${cost_this_cycle:.4f}/${float(cycle_budget):.2f})"

                if hit_reason and mode == "bounded":
                    logger.info(f"Bounded cap hit for {session_id}: {hit_reason}")
                    if session_id in self._pause_events:
                        self._pause_events[session_id].clear()
                    self._coalesce_queues.pop(session_id, None)
                    self._paused_coalesce_queues.pop(session_id, None)
                    await self._update_session_status(session_id, "AWAITING_REVIEW")
                    await self._log_event(
                        session_id=session_id,
                        wave_id=cur_wave,
                        seat_id=None,
                        event_type="SYSTEM_NOTE",
                        visibility="PUBLIC",
                        payload={"message": f"[ROOM] {hit_reason}. Transitioned to AWAITING_REVIEW for synthesis.", "reason": "bounded_cap_reached"},
                    )
                    await self._broadcast({
                        "type": "SESSION_STATUS",
                        "session_id": session_id,
                        "status": "AWAITING_REVIEW",
                        "reason": "bounded_cap_reached",
                        "message": hit_reason,
                    })
                    if self.handoff_callback:
                        try:
                            res = self.handoff_callback(session_id, {"reason": "bounded_cap_reached", "summary": hit_reason, "mode": "bounded"})
                            if inspect.isawaitable(res):
                                await res
                        except Exception as exc:
                            logger.error(f"Error in handoff_callback for bounded cap on {session_id}: {exc}")
                    return

                if hit_reason and mode == "continuous":
                    logger.info(f"Continuous cycle cap hit for {session_id}: {hit_reason}")
                    if session_id in self._pause_events:
                        self._pause_events[session_id].clear()
                    self._coalesce_queues.pop(session_id, None)
                    self._paused_coalesce_queues.pop(session_id, None)
                    await self._update_session_status(session_id, "QUIET_PARKED")
                    await self._log_event(
                        session_id=session_id,
                        wave_id=cur_wave,
                        seat_id=None,
                        event_type="SYSTEM_NOTE",
                        visibility="PUBLIC",
                        payload={"message": f"[ROOM] {hit_reason}. Resting cleanly at QUIET_PARKED (Idle & Synced, 0 tokens). Wake anytime for the next cycle.", "reason": "cycle_cap_reached"},
                    )
                    cap_event = {
                        "type": "QUIET_PARKED",
                        "session_id": session_id,
                        "status": "QUIET_PARKED",
                        "reason": "cycle_cap_reached",
                        "message": hit_reason,
                        "mode": "continuous",
                    }
                    await self._broadcast(cap_event)
                    if self.coordinator_callback:
                        try:
                            cb_res = self.coordinator_callback(session_id, cap_event)
                            if inspect.isawaitable(cb_res):
                                await cb_res
                        except Exception as exc:
                            logger.error(f"Error in coordinator_callback for cycle cap on {session_id}: {exc}")
                    return

        wd_status = await self.watchdog.evaluate(session_id, self.storage, pending_waves=pending_waves)
        if getattr(wd_status, "action_taken", None) == "BUDGET_PAUSED":
            if prev_status == "BUDGET_PAUSED":
                await self._sync_budget_paused_state(
                    session_id,
                    getattr(wd_status, "current_cost_usd", None),
                    getattr(wd_status, "budget_limit_usd", None),
                )
            else:
                self._budget_paused_notified.add(session_id)

    async def _handle_watchdog_event(self, event_data: Dict[str, Any]) -> None:
        await self._broadcast(event_data)

    async def _broadcast(self, msg: Dict[str, Any]) -> None:
        if self.event_broadcaster:
            try:
                res = self.event_broadcaster(msg)
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                logger.error(f"Broadcaster error: {e}")

    def _to_seat_info(self, s: Any) -> SeatInfo:
        raw_cfg = getattr(s, "config_json", None)
        if raw_cfg is None:
            raw_cfg = getattr(s, "config", None)
        if isinstance(raw_cfg, str):
            try:
                cfg = json.loads(raw_cfg)
            except Exception:
                cfg = {}
        elif isinstance(raw_cfg, dict):
            cfg = dict(raw_cfg)
        else:
            cfg = {}
        if not isinstance(cfg, dict):
            cfg = {}

        raw_joined = getattr(s, "joined_at_seq_id", None)
        if raw_joined is None:
            raw_joined = cfg.get("joined_at_seq_id", 0)
        try:
            joined_at_seq_id = int(raw_joined or 0)
        except (TypeError, ValueError):
            joined_at_seq_id = 0

        onboarding_mode = str(
            getattr(s, "onboarding_mode", None)
            or cfg.get("onboarding_mode")
            or "full_public"
        ).strip().lower() or "full_public"

        status_val = str(getattr(s, "status", "ACTIVE") or "ACTIVE")

        info = SeatInfo(
            id=getattr(s, "id", ""),
            display_name=getattr(s, "display_name", ""),
            provider=getattr(s, "provider", "openai"),
            model_id=getattr(s, "model_id", "gpt-4o"),
            role_brief=getattr(s, "role_brief", ""),
            state=getattr(s, "state", "PARKED"),
            last_seen_seq_id=getattr(s, "last_seen_seq_id", 0),
            context_checkpoint_seq_id=getattr(s, "context_checkpoint_seq_id", 0),
            memory_checkpoint_text=getattr(s, "memory_checkpoint_text", None),
            total_cost_usd=getattr(s, "total_cost_usd", 0.0),
            config=cfg,
            status=status_val,
            joined_at_seq_id=joined_at_seq_id,
            onboarding_mode=onboarding_mode,
        )
        return info

    def _to_event(self, e: Any) -> Event:
        targets = getattr(e, "target_seats", [])
        if isinstance(targets, str):
            try:
                targets = json.loads(targets)
            except Exception:
                targets = []

        payload = getattr(e, "payload", {})
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except Exception:
                payload = {"content": payload}

        return Event(
            seq_id=getattr(e, "seq_id", 0),
            session_id=getattr(e, "session_id", ""),
            wave_id=getattr(e, "wave_id", 0),
            seat_id=getattr(e, "seat_id", None),
            event_type=getattr(e, "event_type", "SYSTEM_NOTE"),
            visibility=getattr(e, "visibility", "PUBLIC"),
            target_seats=targets if isinstance(targets, list) else [],
            payload=payload if isinstance(payload, dict) else {},
            git_commit_sha=getattr(e, "git_commit_sha", None),
            input_tokens=getattr(e, "input_tokens", 0),
            cached_tokens=getattr(e, "cached_tokens", 0),
            output_tokens=getattr(e, "output_tokens", 0),
            cost_usd=getattr(e, "cost_usd", 0.0),
            created_at=getattr(e, "created_at", ""),
        )
