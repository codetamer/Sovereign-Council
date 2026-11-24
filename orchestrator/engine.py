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
   - Up to max_tool_steps_per_turn (default: 8) private tool calls per wake turn
7. Zero-Token Idle Parking:
   - Completely silent when parked; zero background LLM polling
8. v2.1 1-Tick CLOSING_WINDOW State Machine & Upward Handoff Protocol
9. Dynamic Roster Locks & Zero-Token Bounce Guard for soft-removed seats
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple, Union

from orchestrator.context_builder import ContextBuilder, Event, SeatInfo
from orchestrator.providers import (
    LLMResponse,
    ToolCall,
    get_provider_adapter,
)
from orchestrator.tools import dispatch_tool
from orchestrator.watchdog import Watchdog

logger = logging.getLogger("council.engine")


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
        max_tool_steps_per_turn: int = 8,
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

        self.context_builder = ContextBuilder(workspace_dir=self.workspace_dir)
        self.watchdog = Watchdog(event_callback=self._handle_watchdog_event)

        # Active session runtime tracking
        self._session_tasks: Dict[str, asyncio.Task] = {}
        self._coalesce_queues: Dict[str, Set[str]] = {}
        self._coalesce_timer_tasks: Dict[str, asyncio.Task] = {}
        self._pause_events: Dict[str, asyncio.Event] = {}
        self._current_wave_ids: Dict[str, int] = {}
        self._active_wave_locks: Dict[str, asyncio.Lock] = {}

        # v2.1 Closing Window & Bounce Guard tracking
        self._closing_states: Dict[str, ClosingWindowState] = {}
        self._removed_seats: Dict[str, Set[str]] = {}
        self._active_seat_tasks: Dict[Tuple[str, str], asyncio.Task] = {}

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
            except Exception:
                pass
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
        task = self._active_seat_tasks.get((session_id, clean_id))
        if task and not task.done():
            task.cancel()

    async def remove_seat(self, session_id: str, seat_id: str, reason: str = "") -> Dict[str, Any]:
        """Hot-remove a seat: cancel active task, set status='REMOVED', unlink socket."""
        clean_id = seat_id.lstrip("@")
        async with self.get_roster_lock(session_id):
            self.mark_seat_removed(session_id, clean_id)

            if hasattr(self.storage, "soft_remove_seat"):
                await self._storage_call(self.storage.soft_remove_seat, clean_id, session_id=session_id)
            elif hasattr(self.storage, "async_update_seat_state"):
                await self.storage.async_update_seat_state(clean_id, "PARKED", session_id=session_id)

            if hasattr(self, "ipc_broker") and self.ipc_broker and hasattr(self.ipc_broker, "unregister_seat_socket"):
                try:
                    self.ipc_broker.unregister_seat_socket(session_id, clean_id)
                except Exception as e:
                    logger.error(f"Error unregistering socket for {clean_id}: {e}")

            # Check if closing window pending seats need updating
            closing_state = self._closing_states.get(session_id)
            if closing_state:
                closing_state.pending_seat_ids.discard(clean_id)
                closing_state.agreed_seat_ids.discard(clean_id)
                all_seats = await self._list_seats(session_id)
                active_seats = [s for s in all_seats if not self.is_seat_removed(session_id, getattr(s, "id", ""))]
                if len(closing_state.pending_seat_ids) == 0 and len(closing_state.agreed_seat_ids) >= len(active_seats) and len(active_seats) > 0:
                    await self._complete_handoff(session_id, closing_state)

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

    async def start_session(self, session_id: str) -> bool:
        """Start or unpause a council session."""
        session = await self._get_session(session_id)
        if not session:
            logger.error(f"Cannot start session {session_id}: not found in storage.")
            return False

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
            asyncio.create_task(self._flush_coalesced_wave(session_id))
        else:
            # If already running or resumed, check watchdog
            await self._run_watchdog(session_id)

        return True

    async def pause_session(self, session_id: str) -> None:
        """Pause a running council session."""
        if session_id in self._pause_events:
            self._pause_events[session_id].clear()

        # Cancel any pending coalesce timer
        if session_id in self._coalesce_timer_tasks:
            self._coalesce_timer_tasks[session_id].cancel()
            self._coalesce_timer_tasks.pop(session_id, None)

        await self._update_session_status(session_id, "PAUSED")
        await self._broadcast({"type": "SESSION_STATUS", "session_id": session_id, "status": "PAUSED"})
        logger.info(f"Session {session_id} paused.")

    async def step_session(self, session_id: str, count: int = 1) -> None:
        """Execute a fixed number of waves and pause."""
        session = await self._get_session(session_id)
        if not session:
            return

        await self._update_session_status(session_id, "RUNNING")
        for _ in range(count):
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
                    if getattr(s, "id", "") and not self.is_seat_removed(session_id, getattr(s, "id", ""))
                ]

            self._coalesce_queues.pop(session_id, None)
            if queued_seats:
                await self._execute_wave(session_id, queued_seats)

        await self.pause_session(session_id)

    # -----------------------------------------------------------------------
    # External Injections (User DMs & Observer Broadcasts)
    # -----------------------------------------------------------------------

    async def send_user_dm(self, session_id: str, target_seat_id: str, message: str) -> None:
        """Send off-board 1-on-1 private message from Observer to target seat.
        
        Wakes strictly the target seat without posting to the board.
        """
        clean_target = target_seat_id.lstrip("@")
        if self.is_seat_removed(session_id, clean_target):
            logger.warning(f"send_user_dm blocked by Bounce Guard: {clean_target} is REMOVED.")
            return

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
        payload = {"message": message, "mentions": mentions, "from": "Observer"}
        event = await self._log_event(
            session_id=session_id,
            wave_id=self._current_wave_ids.get(session_id, 0),
            seat_id="Observer",
            event_type="OBSERVER_POST",
            visibility="PUBLIC",
            target_seats=mentions,
            payload=payload,
        )
        await self._broadcast({
            "type": "OBSERVER_POST",
            "session_id": session_id,
            "message": message,
            "mentions": mentions,
            "seq_id": getattr(event, "seq_id", 0),
        })

        # Routing: mentions determine wake targets (filtered for active seats)
        if not mentions or "@all" in mentions:
            seats = await self._list_seats(session_id)
            all_ids = [
                getattr(s, "id", "")
                for s in seats
                if getattr(s, "id", "") and not self.is_seat_removed(session_id, getattr(s, "id", ""))
            ]
            self.queue_seat_wake(session_id, all_ids)
        else:
            clean_targets = [
                m.lstrip("@")
                for m in mentions
                if m and not self.is_seat_removed(session_id, m.lstrip("@"))
            ]
            self.queue_seat_wake(session_id, clean_targets)

    # -----------------------------------------------------------------------
    # Micro-Batch Coalescing & Wave Scheduling
    # -----------------------------------------------------------------------

    def queue_seat_wake(self, session_id: str, seat_ids: Sequence[str]) -> None:
        """Add seats to the micro-batch coalescing queue and debounce the wave.
        
        Strictly filters out REMOVED seats so they are never queued or woken.
        """
        clean_ids = []
        for s in seat_ids:
            if not s or s == "@all":
                continue
            clean_s = s.lstrip("@")
            if self.is_seat_removed(session_id, clean_s):
                logger.info(f"Bounce Guard: seat '{clean_s}' is REMOVED; skipping wake.")
                continue
            clean_ids.append(clean_s)

        if not clean_ids:
            return

        if session_id not in self._coalesce_queues:
            self._coalesce_queues[session_id] = set()

        self._coalesce_queues[session_id].update(clean_ids)

        # Mark seats as QUEUED in storage & UI
        for sid in clean_ids:
            asyncio.create_task(self._update_seat_state(sid, "QUEUED", session_id))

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

            # Check if session is paused
            pause_event = self._pause_events.get(session_id)
            if pause_event and not pause_event.is_set():
                return

            await self._flush_coalesced_wave(session_id)
        except asyncio.CancelledError:
            pass

    async def _flush_coalesced_wave(self, session_id: str) -> None:
        """Flush the queued seats into an active parallel wave."""
        raw_seats = list(self._coalesce_queues.pop(session_id, set()))
        seats_to_wake = []
        for sid in raw_seats:
            if await self._is_seat_active_async(sid, session_id):
                seats_to_wake.append(sid)

        if not seats_to_wake:
            await self._run_watchdog(session_id)
            return

        # Acquire wave lock so waves don't interleave
        lock = self._active_wave_locks.setdefault(session_id, asyncio.Lock())
        async with lock:
            await self._execute_wave(session_id, seats_to_wake)

    # -----------------------------------------------------------------------
    # Wave & Seat Turn Execution
    # -----------------------------------------------------------------------

    async def _execute_wave(self, session_id: str, seat_ids: List[str]) -> None:
        """Execute a wave of parallel seat turns with concurrency control."""
        # Filter active seats only
        active_seat_ids = [sid for sid in seat_ids if not self.is_seat_removed(session_id, sid)]
        if not active_seat_ids:
            return

        # Check budget limit before firing wave
        session = await self._get_session(session_id)
        if not session:
            return
        status_str = getattr(session, "status", "RUNNING")
        if status_str in ("BUDGET_PAUSED", "PAUSED", "COMPLETED", "AWAITING_REVIEW", "TERMINATED"):
            return

        current_cost = getattr(session, "total_cost_usd", 0.0)
        budget_limit = getattr(session, "budget_limit_usd", 10.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            await self.watchdog.evaluate(session_id, self.storage)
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
        tasks = [
            self._execute_seat_turn_guarded(session_id, sid, wave_id)
            for sid in active_seat_ids
        ]
        await asyncio.gather(*tasks, return_exceptions=True)

        logger.info(f"Session {session_id}: Finished Wave {wave_id}.")
        await self._broadcast({
            "type": "WAVE_FINISH",
            "session_id": session_id,
            "wave_id": wave_id,
        })

        # Check closing window consensus after wave execution
        closing_state = self._closing_states.get(session_id)
        if closing_state:
            sess = await self._get_session(session_id)
            if sess and getattr(sess, "status", "") == "CLOSING_WINDOW":
                for sid in active_seat_ids:
                    if sid in closing_state.pending_seat_ids:
                        closing_state.agreed_seat_ids.add(sid)
                        closing_state.pending_seat_ids.discard(sid)
                if len(closing_state.pending_seat_ids) == 0:
                    await self._complete_handoff(session_id, closing_state)

        # Run watchdog evaluation after wave completion
        pending_waves = len(self._coalesce_queues.get(session_id, set()))
        await self.watchdog.evaluate(session_id, self.storage, pending_waves=pending_waves)

    async def _execute_seat_turn_guarded(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a seat turn guarded by concurrency semaphore."""
        if self.is_seat_removed(session_id, seat_id):
            logger.info(f"Skipping turn for removed seat {seat_id} in session {session_id}")
            return

        current_task = asyncio.current_task()
        if current_task:
            self._active_seat_tasks[(session_id, seat_id)] = current_task

        async with self.semaphore:
            try:
                await self._execute_seat_turn(session_id, seat_id, wave_id)
            except asyncio.CancelledError:
                logger.info(f"Turn for seat {seat_id} cancelled (likely removed mid-session).")
            except Exception as e:
                logger.error(f"Error in turn for seat {seat_id} (wave {wave_id}): {e}", exc_info=True)
                await self._update_seat_state(seat_id, "ERROR", session_id)
            finally:
                self._active_seat_tasks.pop((session_id, seat_id), None)

    async def _execute_seat_turn(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a single seat turn supporting multi-step private scratchpad bursts."""
        if self.is_seat_removed(session_id, seat_id):
            return

        seat = await self._get_seat(seat_id, session_id)
        if not seat:
            logger.error(f"Seat {seat_id} not found in session {session_id}")
            return

        if getattr(seat, "status", "ACTIVE") == "REMOVED":
            self.mark_seat_removed(session_id, seat_id)
            return

        # Pre-check budget
        session = await self._get_session(session_id)
        cost_now = getattr(session, "total_cost_usd", 0.0)
        limit_now = getattr(session, "budget_limit_usd", 10.0)
        if not self.watchdog.check_budget_limit(cost_now, limit_now):
            await self.watchdog.evaluate(session_id, self.storage)
            return

        await self._update_seat_state(seat_id, "THINKING", session_id)

        # Multi-Step Scratchpad Burst Loop
        step = 0
        all_seats = await self._list_seats(session_id)
        active_seats = [s for s in all_seats if not self.is_seat_removed(session_id, getattr(s, "id", ""))]
        seat_infos = [self._to_seat_info(s) for s in active_seats]
        target_info = next((s for s in seat_infos if s.id == seat_id), None)
        if not target_info:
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

        provider = get_provider_adapter(provider_name)
        turn_ended = False

        while step < self.max_tool_steps_per_turn and not turn_ended:
            step += 1

            # 1. Stale-Turn Protection: Pull latest committed SQLite events right before dispatch
            raw_events = await self._get_events(session_id)
            events = [self._to_event(e) for e in raw_events]

            # 2. Build prompt package with strict visibility projection & prefix ordering
            git_head = None
            if self.git_ledger:
                try:
                    if hasattr(self.git_ledger, "get_head_commit"):
                        git_head = self.git_ledger.get_head_commit()
                    elif hasattr(self.git_ledger, "get_head_sha"):
                        git_head = self.git_ledger.get_head_sha()
                except Exception:
                    pass

            prompt_pkg = self.context_builder.build_prompt_package(
                target_seat=target_info,
                all_seats=seat_infos,
                objective=objective,
                events=events,
                wave_id=wave_id,
                git_head_sha=git_head,
            )

            # 3. Model Dispatch
            response: LLMResponse = await provider.generate(
                model_id=model_id,
                system_prompt=prompt_pkg["system"],
                messages=prompt_pkg["messages"],
                tools=prompt_pkg["tools"],
                config=seat_config,
            )

            # 4. Record token costs
            await self._record_cost(
                session_id=session_id,
                seat_id=seat_id,
                cost_usd=response.cost_usd,
                input_tokens=response.input_tokens,
                cached_tokens=response.cached_tokens,
                output_tokens=response.output_tokens,
            )

            # 5. Handle model thought trace or scratchpad reasoning if provided
            thought_content = response.thought or (response.content.strip() if response.tool_calls and response.content and response.content.strip() else None)
            if thought_content:
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="THOUGHT",
                    visibility="PRIVATE",
                    payload={"content": thought_content},
                    input_tokens=response.input_tokens,
                    cached_tokens=response.cached_tokens,
                    output_tokens=response.output_tokens,
                    cost_usd=response.cost_usd,
                )

            # 5b. Handle rolling memory distillation checkpoint
            checkpoint_match = None
            text_sources = [response.thought or "", response.content or ""]
            if response.tool_calls:
                for tc in response.tool_calls:
                    if tc.name == "think":
                        text_sources.append(tc.arguments.get("content", ""))

            for txt in text_sources:
                m = re.search(r"<memory_checkpoint>(.*?)</memory_checkpoint>", txt, re.DOTALL | re.IGNORECASE)
                if m:
                    checkpoint_match = m.group(1).strip()
                    break

            if checkpoint_match:
                latest_seq = events[-1].seq_id if events else 0
                logger.info(f"Seat {seat_id} authored rolling memory checkpoint at seq_{latest_seq}")
                if hasattr(self.storage, "async_update_seat_checkpoint"):
                    await self.storage.async_update_seat_checkpoint(
                        seat_id=seat_id,
                        checkpoint_seq_id=latest_seq,
                        memory_checkpoint_text=checkpoint_match,
                        session_id=session_id,
                    )
                elif hasattr(self.storage, "update_seat_checkpoint"):
                    await self._storage_call(
                        self.storage.update_seat_checkpoint,
                        seat_id=seat_id,
                        checkpoint_seq_id=latest_seq,
                        memory_checkpoint_text=checkpoint_match,
                        session_id=session_id,
                    )

            # 6. Process Tool Calls or Content
            if response.tool_calls:
                for tc in response.tool_calls:
                    tname = tc.name
                    targs = tc.arguments

                    # A. Internal Monologue via think()
                    if tname == "think":
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="THOUGHT",
                            visibility="PRIVATE",
                            payload={"content": targs.get("content", "")},
                        )
                        # Continues scratchpad burst!

                    # B. Public Board Post via post_board()
                    elif tname == "post_board":
                        msg = targs.get("message", "")
                        mentions = targs.get("mentions", [])

                        # Bounce Guard Check:
                        bounce_target = None
                        for m in mentions:
                            clean_m = m.lstrip("@")
                            if self.is_seat_removed(session_id, clean_m):
                                bounce_target = clean_m
                                break
                        if not bounce_target:
                            body_mentions = re.findall(r"@([a-zA-Z0-9_-]+)", msg)
                            for bm in body_mentions:
                                if bm != "all" and self.is_seat_removed(session_id, bm):
                                    bounce_target = bm
                                    break

                        if bounce_target:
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
                            )
                            continue

                        ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="BOARD_POST",
                            visibility="PUBLIC",
                            target_seats=mentions,
                            payload={"message": msg, "mentions": mentions},
                        )
                        await self._broadcast({
                            "type": "BOARD_POST",
                            "session_id": session_id,
                            "seat_id": seat_id,
                            "message": msg,
                            "mentions": mentions,
                            "seq_id": getattr(ev, "seq_id", 0),
                        })

                        # Routing: Empty mentions wakes whole active council (excluding sender)
                        if not mentions or "@all" in mentions:
                            all_peer_ids = [s.id for s in seat_infos if s.id != seat_id and not self.is_seat_removed(session_id, s.id)]
                            self.queue_seat_wake(session_id, all_peer_ids)
                        else:
                            peer_targets = [m.lstrip("@") for m in mentions if m.lstrip("@") != seat_id and not self.is_seat_removed(session_id, m.lstrip("@"))]
                            self.queue_seat_wake(session_id, peer_targets)

                        turn_ended = True
                        break

                    # C. Private Whisper via whisper()
                    elif tname == "whisper":
                        to_seats = targs.get("to_seats", [])
                        msg = targs.get("message", "")

                        # Bounce Guard Check:
                        bounce_target = None
                        for ts in to_seats:
                            clean_ts = ts.lstrip("@")
                            if self.is_seat_removed(session_id, clean_ts):
                                bounce_target = clean_ts
                                break

                        if bounce_target:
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
                            )
                            continue

                        active_recipients = [s.lstrip("@") for s in to_seats if s.lstrip("@") != seat_id and not self.is_seat_removed(session_id, s.lstrip("@"))]
                        ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="WHISPER",
                            visibility="WHISPER",
                            target_seats=active_recipients,
                            payload={"message": msg, "to_seats": to_seats},
                        )
                        await self._broadcast({
                            "type": "WHISPER",
                            "session_id": session_id,
                            "from_seat": seat_id,
                            "to_seats": active_recipients,
                            "message": msg,
                            "seq_id": getattr(ev, "seq_id", 0),
                        })

                        self.queue_seat_wake(session_id, active_recipients)
                        turn_ended = True
                        break

                    # D. Voluntary Silence via pass_turn()
                    elif tname == "pass_turn":
                        reason = targs.get("reason", "")
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="PASS",
                            visibility="PRIVATE",
                            payload={"reason": reason},
                        )
                        await self._handle_seat_passed(session_id, seat_id, reason=reason)
                        turn_ended = True
                        break

                    # E. Upward Handoff Primitive via signal_coordinator()
                    elif tname == "signal_coordinator":
                        sig_type = targs.get("signal_type", "OBJECTIVE_COMPLETE")
                        summary = targs.get("summary", "")
                        artifacts = targs.get("artifact_paths", [])

                        if sig_type in ("OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE"):
                            await self._handle_objective_complete(
                                session_id=session_id,
                                seat_id=seat_id,
                                summary=summary,
                                artifact_paths=artifacts,
                                wave_id=wave_id,
                                signal_type=sig_type,
                            )
                            turn_ended = True
                            break

                        elif sig_type == "OBJECT_TO_CLOSE":
                            await self._handle_object_to_close(
                                session_id=session_id,
                                seat_id=seat_id,
                                summary=summary,
                                wave_id=wave_id,
                            )
                            turn_ended = True
                            break

                        elif sig_type == "REQUEST_ASSISTANCE":
                            res = await self._handle_request_assistance(
                                session_id=session_id,
                                seat_id=seat_id,
                                summary=summary,
                                artifact_paths=artifacts,
                                wave_id=wave_id,
                            )
                            await self._log_event(
                                session_id=session_id,
                                wave_id=wave_id,
                                seat_id=seat_id,
                                event_type="TOOL_RESULT",
                                visibility="PRIVATE",
                                payload={"tool_name": tname, "result": res},
                            )
                            # Non-blocking: continues scratchpad burst

                    # F. Workspace & Compute Tools (list_files, read_file, write_file, patch_file, git_inspect, run_command, inspect_image, discover_tools)
                    else:
                        await self._update_seat_state(seat_id, "EXECUTING", session_id)
                        # Log tool invocation
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_CALL",
                            visibility="PRIVATE",
                            payload={"tool_name": tname, "arguments": targs},
                        )

                        # Execute tool
                        tool_res = dispatch_tool(
                            workspace_dir=self.workspace_dir,
                            seat_id=seat_id,
                            tool_name=tname,
                            arguments=targs,
                            sandbox_runner=self.sandbox_runner,
                            git_ledger=self.git_ledger,
                            seq_id=events[-1].seq_id if events else step,
                        )

                        # Log tool result
                        await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="TOOL_RESULT",
                            visibility="PRIVATE",
                            payload={"tool_name": tname, "result": tool_res},
                        )

                        await self._update_seat_state(seat_id, "THINKING", session_id)

            else:
                # No tool calls made; model emitted plain text
                content = response.content.strip()
                if content:
                    # Check bounce guard for raw post mentions
                    body_mentions = re.findall(r"@([a-zA-Z0-9_-]+)", content)
                    bounce_target = None
                    for bm in body_mentions:
                        if bm != "all" and self.is_seat_removed(session_id, bm):
                            bounce_target = bm
                            break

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
                        )
                    else:
                        ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="BOARD_POST",
                            visibility="PUBLIC",
                            target_seats=[],
                            payload={"message": content, "mentions": []},
                        )
                        await self._broadcast({
                            "type": "BOARD_POST",
                            "session_id": session_id,
                            "seat_id": seat_id,
                            "message": content,
                            "mentions": [],
                            "seq_id": getattr(ev, "seq_id", 0),
                        })
                        all_peer_ids = [s.id for s in seat_infos if s.id != seat_id and not self.is_seat_removed(session_id, s.id)]
                        self.queue_seat_wake(session_id, all_peer_ids)

                turn_ended = True

        # Transition cleanly to Zero-Token Parked state
        await self._update_seat_state(seat_id, "PARKED", session_id)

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
    ) -> Dict[str, Any]:
        """Handle signal_coordinator(OBJECTIVE_COMPLETE / AGREE_TO_CLOSE): initiate or confirm closing window."""
        closing_state = self._closing_states.get(session_id)
        if closing_state:
            closing_state.agreed_seat_ids.add(seat_id)
            closing_state.pending_seat_ids.discard(seat_id)

            all_seats = await self._list_seats(session_id)
            active_seats = [s for s in all_seats if not self.is_seat_removed(session_id, getattr(s, "id", ""))]
            total_active = len(active_seats)
            agreed_count = len(closing_state.agreed_seat_ids)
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

            if agreed_count >= total_active or len(closing_state.pending_seat_ids) == 0:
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
        active_seats = [s for s in all_seats if not self.is_seat_removed(session_id, getattr(s, "id", ""))]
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
        )

        # 4. Post neutral room event:
        # All members must agree before asking the Coordinator to handle from here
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

    async def _handle_object_to_close(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        wave_id: int,
    ) -> Dict[str, Any]:
        """Handle signal_coordinator(OBJECT_TO_CLOSE): abort closing window immediately and revert to RUNNING."""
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

    async def _handle_request_assistance(
        self,
        session_id: str,
        seat_id: str,
        summary: str,
        artifact_paths: List[str],
        wave_id: int,
    ) -> Dict[str, Any]:
        """Handle non-blocking REQUEST_ASSISTANCE petition."""
        payload = {
            "session_id": session_id,
            "seat_id": seat_id,
            "summary": summary,
            "artifact_paths": artifact_paths,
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
        )

        # Broadcast petition event to UI / WebSocket
        await self._broadcast({
            "type": "COORDINATOR_PETITION",
            "session_id": session_id,
            "seat_id": seat_id,
            "summary": summary,
            "artifact_paths": artifact_paths,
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

    async def _handle_seat_passed(self, session_id: str, seat_id: str, reason: str = "") -> None:
        """Handle seat pass turn during CLOSING_WINDOW state machine."""
        closing_state = self._closing_states.get(session_id)
        if not closing_state:
            return

        # Check if the pass reason explicitly indicates an objection or unreadiness
        if reason and re.search(r"\b(object|disagree|not ready|do not close|veto|incomplete|unfinished)\b", reason, re.I):
            logger.info(f"Seat {seat_id} objected to closing during pass_turn: {reason}")
            await self._handle_object_to_close(
                session_id=session_id,
                seat_id=seat_id,
                summary=f"Objected to closing during pass_turn: {reason}",
                wave_id=closing_state.wave_id,
            )
            return

        closing_state.agreed_seat_ids.add(seat_id)
        closing_state.pending_seat_ids.discard(seat_id)

        all_seats = await self._list_seats(session_id)
        active_seats = [s for s in all_seats if not self.is_seat_removed(session_id, getattr(s, "id", ""))]
        total_active = len(active_seats)
        agreed_count = len(closing_state.agreed_seat_ids)

        logger.info(f"Seat {seat_id} concurred in CLOSING_WINDOW ({agreed_count}/{total_active}). Pending: {closing_state.pending_seat_ids}")

        seat_obj = next((s for s in active_seats if s.id == seat_id), None)
        display_name = getattr(seat_obj, "display_name", seat_id) if seat_obj else seat_id
        progress_msg = f"[ROOM] Seat '{display_name}' agreed to the Closing Ticket ({agreed_count}/{total_active} members agreed)."
        await self._log_event(
            session_id=session_id,
            wave_id=closing_state.wave_id,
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
        if agreed_count >= total_active or len(closing_state.pending_seat_ids) == 0:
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
        """Complete upward handoff transition when closing window is uncontested."""
        session = await self._get_session(session_id)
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

        # Pause all seats in the engine
        if session_id in self._pause_events:
            self._pause_events[session_id].clear()
        if session_id in self._coalesce_timer_tasks:
            self._coalesce_timer_tasks[session_id].cancel()
            self._coalesce_timer_tasks.pop(session_id, None)
        self._coalesce_queues.pop(session_id, None)

        # Park all active seats
        seats = await self._list_seats(session_id)
        for s in seats:
            sid = getattr(s, "id", "")
            if sid and not self.is_seat_removed(session_id, sid):
                await self._update_seat_state(sid, "PARKED", session_id)

        # Clear closing window state
        self._closing_states.pop(session_id, None)

        # Broadcast session status
        await self._broadcast({
            "type": "SESSION_STATUS",
            "session_id": session_id,
            "status": final_status,
        })

        # Log handoff event
        initiator = closing_state.initiator_seat_id if closing_state else getattr(session, "closing_initiator_seat_id", "council")
        summary = closing_state.summary if closing_state else ""
        artifacts = closing_state.artifact_paths if closing_state else []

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

    async def signal_coordinator(
        self,
        session_id: str,
        seat_id: str,
        signal_type: str,
        summary: str,
        artifact_paths: Optional[List[str]] = None,
        wave_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Direct signal_coordinator invocation handler."""
        w_id = wave_id if wave_id is not None else self._current_wave_ids.get(session_id, 0)
        artifacts = artifact_paths or []

        if signal_type in ("OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE"):
            return await self._handle_objective_complete(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifacts,
                wave_id=w_id,
                signal_type=signal_type,
            )
        elif signal_type == "OBJECT_TO_CLOSE":
            return await self._handle_object_to_close(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                wave_id=w_id,
            )
        elif signal_type == "REQUEST_ASSISTANCE":
            return await self._handle_request_assistance(
                session_id=session_id,
                seat_id=seat_id,
                summary=summary,
                artifact_paths=artifacts,
                wave_id=w_id,
            )
        else:
            return {"status": "error", "message": f"Unknown signal_type: {signal_type}"}

    async def post_board(
        self,
        session_id: str,
        seat_id: str,
        message: str,
        mentions: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Post a public message to council board with bounce checking."""
        mentions = mentions or []
        for m in mentions:
            clean_m = m.lstrip("@")
            if self.is_seat_removed(session_id, clean_m):
                return {
                    "status": "error",
                    "code": "SEAT_REMOVED",
                    "error": f"{clean_m} is no longer in this council",
                    "message": f"{clean_m} is no longer in this council",
                }
        body_mentions = re.findall(r"@([a-zA-Z0-9_-]+)", message)
        for bm in body_mentions:
            if bm != "all" and self.is_seat_removed(session_id, bm):
                return {
                    "status": "error",
                    "code": "SEAT_REMOVED",
                    "error": f"{bm} is no longer in this council",
                    "message": f"{bm} is no longer in this council",
                }

        wave_id = self._current_wave_ids.get(session_id, 0)
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="BOARD_POST",
            visibility="PUBLIC",
            target_seats=mentions,
            payload={"message": message, "mentions": mentions},
        )
        await self._broadcast({
            "type": "BOARD_POST",
            "session_id": session_id,
            "seat_id": seat_id,
            "message": message,
            "mentions": mentions,
            "seq_id": getattr(ev, "seq_id", 0),
        })

        if not mentions or "@all" in mentions:
            seats = await self._list_seats(session_id)
            active_ids = [getattr(s, "id", "") for s in seats if getattr(s, "id", "") != seat_id and not self.is_seat_removed(session_id, getattr(s, "id", ""))]
            self.queue_seat_wake(session_id, active_ids)
        else:
            peer_targets = [m.lstrip("@") for m in mentions if m.lstrip("@") != seat_id and not self.is_seat_removed(session_id, m.lstrip("@"))]
            self.queue_seat_wake(session_id, peer_targets)

        return {"status": "success", "seq_id": getattr(ev, "seq_id", 0)}

    async def whisper(
        self,
        session_id: str,
        seat_id: str,
        to_seats: List[str],
        message: str,
    ) -> Dict[str, Any]:
        """Send a private whisper with bounce checking."""
        for ts in to_seats:
            clean_ts = ts.lstrip("@")
            if self.is_seat_removed(session_id, clean_ts):
                return {
                    "status": "error",
                    "code": "SEAT_REMOVED",
                    "error": f"{clean_ts} is no longer in this council",
                    "message": f"{clean_ts} is no longer in this council",
                }

        wave_id = self._current_wave_ids.get(session_id, 0)
        active_recipients = [s.lstrip("@") for s in to_seats if s.lstrip("@") != seat_id and not self.is_seat_removed(session_id, s.lstrip("@"))]
        ev = await self._log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type="WHISPER",
            visibility="WHISPER",
            target_seats=active_recipients,
            payload={"message": message, "to_seats": to_seats},
        )
        await self._broadcast({
            "type": "WHISPER",
            "session_id": session_id,
            "from_seat": seat_id,
            "to_seats": active_recipients,
            "message": message,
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
        await self._handle_seat_passed(session_id, seat_id, reason=reason)
        return {"status": "success", "seat_id": seat_id, "state": "PARKED", "seq_id": getattr(ev, "seq_id", 0)}

    # -----------------------------------------------------------------------
    # Storage & Helper Wrappers
    # -----------------------------------------------------------------------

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

    async def _update_seat_state(self, seat_id: str, state: str, session_id: Optional[str] = None) -> None:
        if state == "QUEUED" and session_id:
            session = await self._get_session(session_id)
            if session and getattr(session, "status", "RUNNING") in ("PAUSED", "AWAITING_REVIEW", "COMPLETED", "TERMINATED", "BUDGET_PAUSED"):
                return

        if hasattr(self.storage, "async_update_seat_state"):
            await self.storage.async_update_seat_state(seat_id, state, session_id=session_id)
        elif hasattr(self.storage, "update_seat_state"):
            res = self.storage.update_seat_state(seat_id, state, session_id=session_id)
            if inspect.isawaitable(res):
                await res
        await self._broadcast({
            "type": "SEAT_STATE",
            "seat_id": seat_id,
            "state": state,
            "session_id": session_id,
        })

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
    ) -> Any:
        if hasattr(self.storage, "async_log_event"):
            return await self.storage.async_log_event(
                session_id=session_id,
                wave_id=wave_id,
                seat_id=seat_id,
                event_type=event_type,
                visibility=visibility,
                target_seats=target_seats or [],
                payload=payload,
                git_commit_sha=git_commit_sha,
                input_tokens=input_tokens,
                cached_tokens=cached_tokens,
                output_tokens=output_tokens,
                cost_usd=cost_usd,
            )
        res = self.storage.log_event(
            session_id=session_id,
            wave_id=wave_id,
            seat_id=seat_id,
            event_type=event_type,
            visibility=visibility,
            target_seats=target_seats or [],
            payload=payload,
            git_commit_sha=git_commit_sha,
            input_tokens=input_tokens,
            cached_tokens=cached_tokens,
            output_tokens=output_tokens,
            cost_usd=cost_usd,
        )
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
    ) -> None:
        if hasattr(self.storage, "async_record_cost"):
            await self.storage.async_record_cost(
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
                await res

    async def _run_watchdog(self, session_id: str) -> None:
        pending_waves = len(self._coalesce_queues.get(session_id, set()))
        await self.watchdog.evaluate(session_id, self.storage, pending_waves=pending_waves)

    async def _handle_watchdog_event(self, event_data: Dict[str, Any]) -> None:
        await self._broadcast(event_data)

    async def _broadcast(self, msg: Dict[str, Any]) -> None:
        if self.event_broadcaster:
            try:
                res = self.event_broadcaster(msg)
                if asyncio.iscoroutine(res):
                    await res
            except Exception as e:
                logger.error(f"Broadcaster error: {e}")

    def _to_seat_info(self, s: Any) -> SeatInfo:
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
        )
        setattr(info, "status", getattr(s, "status", "ACTIVE"))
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
