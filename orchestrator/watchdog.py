"""Sovereign Multi-Seat AI Council — Deterministic Watchdog.

Implements:
1. Zero-LLM deterministic quiet-room detector: monitors whether all seats have
   entered PARKED status while session is RUNNING, pausing the session deterministically
   without injecting an AI manager.
2. Dollar budget monitor: enforces hard session budget cap, halting dispatches and
   transitioning to BUDGET_PAUSED when current_cost_usd reaches budget_limit_usd.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence, Union

logger = logging.getLogger("council.watchdog")


@dataclass
class WatchdogStatus:
    """Status assessment returned by watchdog evaluations."""
    session_id: str
    session_status: str
    current_cost_usd: float
    budget_limit_usd: float
    is_budget_exceeded: bool
    is_quiet_room: bool
    all_seats_parked: bool
    active_seat_count: int
    parked_seat_count: int
    action_taken: Optional[str] = None  # None | "BUDGET_PAUSED" | "QUIET_PARKED"
    message: str = ""


class Watchdog:
    """Deterministic watchdog monitor for sovereign council sessions."""

    def __init__(
        self,
        event_callback: Optional[Callable[[Dict[str, Any]], Any]] = None,
    ):
        self.event_callback = event_callback

    def check_budget_limit(
        self,
        current_cost_usd: float,
        budget_limit_usd: float,
    ) -> bool:
        """Return True if session is strictly within budget, False if budget exceeded."""
        if budget_limit_usd <= 0.0:
            return True  # 0.0 or negative denotes unlimited budget
        return current_cost_usd < budget_limit_usd

    QUIESCENT_SEAT_STATES = frozenset({"PARKED", "ERROR"})

    def is_quiet_room(
        self,
        seat_states: Sequence[str],
        session_status: str,
        pending_waves: int = 0,
    ) -> bool:
        """Deterministic check for a completely quiet / stalled room.
        
        True when:
        1. Session status is RUNNING or CLOSING_WINDOW
        2. There is at least 1 active seat
        3. Every active seat is in a quiescent state (PARKED or ERROR)
        4. Zero pending waves or coalescing micro-batches
        """
        if session_status not in ("RUNNING", "CLOSING_WINDOW"):
            return False
        if not seat_states:
            return False
        if pending_waves > 0:
            return False
        return all(str(state).upper() in self.QUIESCENT_SEAT_STATES for state in seat_states)

    async def evaluate(
        self,
        session_id: str,
        storage: Any,
        pending_waves: int = 0,
    ) -> WatchdogStatus:
        """Perform atomic deterministic evaluation of a session."""
        # 1. Load session and seats from storage
        session = None
        if hasattr(storage, "async_get_session"):
            session = await storage.async_get_session(session_id)
        elif hasattr(storage, "get_session"):
            session = storage.get_session(session_id)
            if inspect.isawaitable(session):
                session = await session

        if not session:
            return WatchdogStatus(
                session_id=session_id,
                session_status="NOT_FOUND",
                current_cost_usd=0.0,
                budget_limit_usd=0.0,
                is_budget_exceeded=False,
                is_quiet_room=False,
                all_seats_parked=False,
                active_seat_count=0,
                parked_seat_count=0,
                message="Session not found in storage.",
            )

        status_str = getattr(session, "status", "RUNNING")
        current_cost = getattr(session, "total_cost_usd", 0.0)
        budget_limit = getattr(session, "budget_limit_usd", 10.0)

        # Load active seats (exclude soft-removed seats)
        seats = []
        if hasattr(storage, "async_list_seats"):
            seats = await storage.async_list_seats(session_id)
        elif hasattr(storage, "list_seats"):
            seats = storage.list_seats(session_id)
            if inspect.isawaitable(seats):
                seats = await seats

        active_seats = [
            s for s in seats
            if str(getattr(s, "status", "ACTIVE")).upper() != "REMOVED"
        ]
        seat_states = [str(getattr(s, "state", "PARKED")) for s in active_seats]
        parked_count = sum(1 for s in seat_states if s.upper() == "PARKED")
        error_count = sum(1 for s in seat_states if s.upper() == "ERROR")
        quiescent_count = sum(1 for s in seat_states if s.upper() in self.QUIESCENT_SEAT_STATES)
        total_seats = len(active_seats)

        budget_exceeded = not self.check_budget_limit(current_cost, budget_limit)
        quiet_room = self.is_quiet_room(seat_states, status_str, pending_waves)
        all_parked = (parked_count == total_seats and total_seats > 0)

        action_taken = None
        msg = "Session operating within normal bounds."

        lifecycle_mode = (getattr(session, "lifecycle_mode", None) or "").strip().lower()

        # 2. Check Dollar Budget Limit
        if budget_exceeded:
            action_taken = "BUDGET_PAUSED"
            msg = f"Budget limit reached (${current_cost:.4f} / ${budget_limit:.2f}). Session paused to protect wallet."
            if status_str not in ("BUDGET_PAUSED", "COMPLETED", "TERMINATED", "AWAITING_REVIEW"):
                logger.warning(f"Watchdog: {msg} for session {session_id}")
                await self._transition_session(
                    storage=storage,
                    session_id=session_id,
                    new_status="BUDGET_PAUSED",
                    system_payload={
                        "content": msg,
                        "current_cost_usd": current_cost,
                        "budget_limit_usd": budget_limit,
                    },
                    callback_payload={
                        "event": "BUDGET_PAUSED",
                        "session_id": session_id,
                        "message": msg,
                        "current_cost_usd": current_cost,
                        "budget_limit_usd": budget_limit,
                    },
                )

        # 3. Check Quiet Room (including stalled legacy CLOSING_WINDOW or ERROR-quiescent seats)
        # Use elif so a hard BUDGET_PAUSED stop on the same wave is never overwritten by QUIET_PARKED.
        elif quiet_room and status_str in ("RUNNING", "CLOSING_WINDOW"):
            action_taken = "QUIET_PARKED"
            closing_stalled = (status_str == "CLOSING_WINDOW")
            if closing_stalled:
                msg = (
                    f"Legacy closing window stalled: all {total_seats} active seats "
                    f"({parked_count} parked, {error_count} errored) are quiescent. Parked as Idle & Synced for Observer review."
                )
                park_reason = "legacy_closing_stalled"
            elif error_count > 0:
                msg = (
                    f"Idle & Synced with errors: {parked_count} parked, {error_count} errored "
                    f"(all {total_seats} active seats quiescent). Resting at 0 tokens."
                )
                park_reason = "idle_with_errors"
            else:
                msg = (
                    f"Idle & Synced: all {total_seats} seats have finished and parked cleanly (0 tokens, 0 CPU)."
                )
                park_reason = "idle_synced"
            logger.info(f"Watchdog: {msg} for session {session_id}")
            await self._transition_session(
                storage=storage,
                session_id=session_id,
                new_status="QUIET_PARKED",
                system_payload={
                    "content": msg,
                    "parked_seats": parked_count,
                    "error_seats": error_count,
                    "previous_status": status_str,
                    "closing_stalled": closing_stalled,
                    "reason": park_reason,
                    "lifecycle_mode": lifecycle_mode or None,
                },
                callback_payload={
                    "event": "QUIET_PARKED",
                    "session_id": session_id,
                    "message": msg,
                    "previous_status": status_str,
                    "closing_stalled": closing_stalled,
                    "error_seats": error_count,
                    "reason": park_reason,
                    "lifecycle_mode": lifecycle_mode or None,
                },
            )

        return WatchdogStatus(
            session_id=session_id,
            session_status=action_taken or status_str,
            current_cost_usd=current_cost,
            budget_limit_usd=budget_limit,
            is_budget_exceeded=budget_exceeded,
            is_quiet_room=quiet_room,
            all_seats_parked=all_parked,
            active_seat_count=total_seats - quiescent_count,
            parked_seat_count=parked_count,
            action_taken=action_taken,
            message=msg,
        )

    async def _transition_session(
        self,
        storage: Any,
        session_id: str,
        new_status: str,
        system_payload: Dict[str, Any],
        callback_payload: Dict[str, Any],
    ) -> None:
        """Persist session transition, append SYSTEM_NOTE, and notify event_callback."""
        if hasattr(storage, "async_update_session"):
            await storage.async_update_session(session_id, status=new_status)
        elif hasattr(storage, "update_session"):
            res = storage.update_session(session_id, status=new_status)
            if inspect.isawaitable(res):
                await res

        if hasattr(storage, "async_log_event"):
            await storage.async_log_event(
                session_id=session_id,
                wave_id=0,
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload=system_payload,
            )
        elif hasattr(storage, "log_event"):
            res = storage.log_event(
                session_id=session_id,
                wave_id=0,
                event_type="SYSTEM_NOTE",
                visibility="PUBLIC",
                payload=system_payload,
            )
            if inspect.isawaitable(res):
                await res

        if self.event_callback:
            try:
                res = self.event_callback(callback_payload)
                if inspect.isawaitable(res):
                    await res
            except Exception as e:
                logger.error(f"Error in watchdog event_callback: {e}")
