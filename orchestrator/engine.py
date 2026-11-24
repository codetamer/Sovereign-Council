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
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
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
    ):
        self.workspace_dir = Path(workspace_dir)
        self.storage = storage
        self.sandbox_runner = sandbox_runner
        self.git_ledger = git_ledger
        self.event_broadcaster = event_broadcaster
        self.max_tool_steps_per_turn = max_tool_steps_per_turn
        self.debounce_ms = debounce_ms
        self.semaphore = asyncio.Semaphore(max_concurrent_seats)

        self.context_builder = ContextBuilder(workspace_dir=self.workspace_dir)
        self.watchdog = Watchdog(event_callback=self._handle_watchdog_event)

        # Active session runtime tracking
        self._session_tasks: Dict[str, asyncio.Task] = {}
        self._coalesce_queues: Dict[str, Set[str]] = {}
        self._coalesce_timer_tasks: Dict[str, asyncio.Task] = {}
        self._pause_events: Dict[str, asyncio.Event] = {}
        self._current_wave_ids: Dict[str, int] = {}
        self._active_wave_locks: Dict[str, asyncio.Lock] = {}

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
            all_seat_ids = [getattr(s, "id", "") for s in seats if getattr(s, "id", "")]
            # Queue all seats to wake in parallel with empty board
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
            queued_seats = list(self._coalesce_queues.get(session_id, set()))
            if not queued_seats:
                # If no queued seats, wake all parked seats
                seats = await self._list_seats(session_id)
                queued_seats = [getattr(s, "id", "") for s in seats]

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
        payload = {"message": message, "from": "Observer"}
        event = await self._log_event(
            session_id=session_id,
            wave_id=self._current_wave_ids.get(session_id, 0),
            seat_id="Observer",
            event_type="USER_DM",
            visibility="USER_DM",
            target_seats=[target_seat_id],
            payload=payload,
        )
        logger.info(f"User DM logged to {target_seat_id} at seq_{getattr(event, 'seq_id', 0)}")
        await self._broadcast({
            "type": "USER_DM",
            "session_id": session_id,
            "target_seat": target_seat_id,
            "message": message,
            "seq_id": getattr(event, "seq_id", 0),
        })

        # Wakes ONLY target seat
        self.queue_seat_wake(session_id, [target_seat_id])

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

        # Routing: mentions determine wake targets
        if not mentions or "@all" in mentions:
            seats = await self._list_seats(session_id)
            all_ids = [getattr(s, "id", "") for s in seats]
            self.queue_seat_wake(session_id, all_ids)
        else:
            self.queue_seat_wake(session_id, mentions)

    # -----------------------------------------------------------------------
    # Micro-Batch Coalescing & Wave Scheduling
    # -----------------------------------------------------------------------

    def queue_seat_wake(self, session_id: str, seat_ids: Sequence[str]) -> None:
        """Add seats to the micro-batch coalescing queue and debounce the wave."""
        clean_ids = [s for s in seat_ids if s]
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
        seats_to_wake = list(self._coalesce_queues.pop(session_id, set()))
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
        # Check budget limit before firing wave
        session = await self._get_session(session_id)
        if not session:
            return
        status_str = getattr(session, "status", "RUNNING")
        if status_str in ("BUDGET_PAUSED", "PAUSED", "COMPLETED"):
            return

        current_cost = getattr(session, "total_cost_usd", 0.0)
        budget_limit = getattr(session, "budget_limit_usd", 10.0)
        if not self.watchdog.check_budget_limit(current_cost, budget_limit):
            await self.watchdog.evaluate(session_id, self.storage)
            return

        self._current_wave_ids[session_id] = self._current_wave_ids.get(session_id, 0) + 1
        wave_id = self._current_wave_ids[session_id]

        logger.info(f"Session {session_id}: Starting Wave {wave_id} with seats: {seat_ids}")
        await self._broadcast({
            "type": "WAVE_START",
            "session_id": session_id,
            "wave_id": wave_id,
            "woken_seats": seat_ids,
        })

        # Launch turns in parallel bounded by semaphore
        tasks = [
            self._execute_seat_turn_guarded(session_id, sid, wave_id)
            for sid in seat_ids
        ]
        await asyncio.gather(*tasks, return_exceptions=True)

        logger.info(f"Session {session_id}: Finished Wave {wave_id}.")
        await self._broadcast({
            "type": "WAVE_FINISH",
            "session_id": session_id,
            "wave_id": wave_id,
        })

        # Run watchdog evaluation after wave completion
        pending_waves = len(self._coalesce_queues.get(session_id, set()))
        await self.watchdog.evaluate(session_id, self.storage, pending_waves=pending_waves)

    async def _execute_seat_turn_guarded(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a seat turn guarded by concurrency semaphore."""
        async with self.semaphore:
            try:
                await self._execute_seat_turn(session_id, seat_id, wave_id)
            except Exception as e:
                logger.error(f"Error in turn for seat {seat_id} (wave {wave_id}): {e}", exc_info=True)
                await self._update_seat_state(seat_id, "ERROR", session_id)

    async def _execute_seat_turn(self, session_id: str, seat_id: str, wave_id: int) -> None:
        """Execute a single seat turn supporting multi-step private scratchpad bursts."""
        seat = await self._get_seat(seat_id, session_id)
        if not seat:
            logger.error(f"Seat {seat_id} not found in session {session_id}")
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
        seat_infos = [self._to_seat_info(s) for s in all_seats]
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

            # 5. Handle model thought trace if provided
            if response.thought:
                await self._log_event(
                    session_id=session_id,
                    wave_id=wave_id,
                    seat_id=seat_id,
                    event_type="THOUGHT",
                    visibility="PRIVATE",
                    payload={"content": response.thought},
                    input_tokens=response.input_tokens,
                    cached_tokens=response.cached_tokens,
                    output_tokens=response.output_tokens,
                    cost_usd=response.cost_usd,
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

                        # Routing: Empty mentions wakes whole council (excluding sender)
                        if not mentions or "@all" in mentions:
                            all_peer_ids = [s.id for s in seat_infos if s.id != seat_id]
                            self.queue_seat_wake(session_id, all_peer_ids)
                        else:
                            # Directed mentions: wakes only listed peers immediately
                            peer_targets = [m for m in mentions if m != seat_id]
                            self.queue_seat_wake(session_id, peer_targets)

                        turn_ended = True
                        break

                    # C. Private Whisper via whisper()
                    elif tname == "whisper":
                        to_seats = targs.get("to_seats", [])
                        msg = targs.get("message", "")
                        ev = await self._log_event(
                            session_id=session_id,
                            wave_id=wave_id,
                            seat_id=seat_id,
                            event_type="WHISPER",
                            visibility="WHISPER",
                            target_seats=to_seats,
                            payload={"message": msg, "to_seats": to_seats},
                        )
                        await self._broadcast({
                            "type": "WHISPER",
                            "session_id": session_id,
                            "from_seat": seat_id,
                            "to_seats": to_seats,
                            "message": msg,
                            "seq_id": getattr(ev, "seq_id", 0),
                        })

                        # Wakes strictly the recipients
                        recipients = [s for s in to_seats if s != seat_id]
                        self.queue_seat_wake(session_id, recipients)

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
                        turn_ended = True
                        break

                    # E. Workspace & Compute Tools (list_files, read_file, write_file, patch_file, git_inspect, run_command, inspect_image, discover_tools)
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
                            seq_id=step,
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
                    # Treat raw text response as a public board post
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
                    # Wakes whole council
                    all_peer_ids = [s.id for s in seat_infos if s.id != seat_id]
                    self.queue_seat_wake(session_id, all_peer_ids)

                turn_ended = True

        # Transition cleanly to Zero-Token Parked state
        await self._update_seat_state(seat_id, "PARKED", session_id)

    # -----------------------------------------------------------------------
    # Storage & Helper Wrappers
    # -----------------------------------------------------------------------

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
        return SeatInfo(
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
