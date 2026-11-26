"""Sovereign Multi-Seat AI Council — Context Builder & Visibility Projection.

Implements:
1. Strict visibility projection (public vs private vs whisper vs user_dm)
2. Prefix-cache deterministic ordering:
   - Immutable Prefix: Static Environment Physics -> Pinned 11-Tool Kernel -> Seat Role Brief & Objective
   - Append-Only Chronological Event Stream
   - Volatile Tail: Workspace manifest, active roster, git head
3. Pointer-first workspace & toolbox manifest generation
4. Self-authored rolling distillation prompt at 75% context ceiling
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Sequence, Set, Tuple, Union

from orchestrator.tools import (
    compute_file_sha256,
    get_tool_schemas,
    resolve_scope_path,
)


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

@dataclass
class Event:
    """Represents a discrete historical event in council.db."""
    seq_id: int
    session_id: str
    wave_id: int
    seat_id: Optional[str]
    event_type: str  # THOUGHT | BOARD_POST | WHISPER | USER_DM | OBSERVER_POST | TOOL_CALL | TOOL_RESULT | GIT_COMMIT | PASS | SYSTEM_NOTE
    visibility: str  # PUBLIC | PRIVATE | WHISPER | USER_DM
    target_seats: List[str] = field(default_factory=list)
    payload: Dict[str, Any] = field(default_factory=dict)
    git_commit_sha: Optional[str] = None
    input_tokens: int = 0
    cached_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0
    created_at: str = ""

    @classmethod
    def from_row(cls, row: Union[Dict[str, Any], Sequence[Any]]) -> Event:
        """Create an Event from a SQLite row dictionary or tuple."""
        if isinstance(row, dict):
            targets = row.get("target_seats_json", "[]")
            if isinstance(targets, str):
                try:
                    targets = json.loads(targets)
                except Exception:
                    targets = []
            payload = row.get("payload_json", "{}")
            if isinstance(payload, str):
                try:
                    payload = json.loads(payload)
                except Exception:
                    payload = {"content": payload}

            return cls(
                seq_id=row.get("seq_id", 0),
                session_id=row.get("session_id", ""),
                wave_id=row.get("wave_id", 0),
                seat_id=row.get("seat_id"),
                event_type=row.get("event_type", "SYSTEM_NOTE"),
                visibility=row.get("visibility", "PUBLIC"),
                target_seats=targets if isinstance(targets, list) else [],
                payload=payload if isinstance(payload, dict) else {},
                git_commit_sha=row.get("git_commit_sha"),
                input_tokens=row.get("input_tokens", 0),
                cached_tokens=row.get("cached_tokens", 0),
                output_tokens=row.get("output_tokens", 0),
                cost_usd=row.get("cost_usd", 0.0),
                created_at=row.get("created_at", ""),
            )
        else:
            # Assume standard tuple ordering:
            # (seq_id, session_id, wave_id, seat_id, event_type, visibility, target_seats_json, payload_json, git_commit_sha, input_tokens, cached_tokens, output_tokens, cost_usd, created_at)
            seq_id, sid, wave, seat, etype, vis, targets_raw, payload_raw, git_sha, in_tok, cache_tok, out_tok, cost, created = row[:14]
            targets = json.loads(targets_raw) if isinstance(targets_raw, str) else []
            payload = json.loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
            return cls(
                seq_id=seq_id,
                session_id=sid,
                wave_id=wave,
                seat_id=seat,
                event_type=etype,
                visibility=vis,
                target_seats=targets,
                payload=payload if isinstance(payload, dict) else {},
                git_commit_sha=git_sha,
                input_tokens=in_tok or 0,
                cached_tokens=cache_tok or 0,
                output_tokens=out_tok or 0,
                cost_usd=cost or 0.0,
                created_at=created or "",
            )


@dataclass
class SeatInfo:
    """Metadata representing a council seat."""
    id: str
    display_name: str
    provider: str
    model_id: str
    role_brief: str
    state: str = "PARKED"  # PARKED | QUEUED | THINKING | EXECUTING | ERROR
    last_seen_seq_id: int = 0
    context_checkpoint_seq_id: int = 0
    memory_checkpoint_text: Optional[str] = None
    total_cost_usd: float = 0.0
    config: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Strict Visibility Projection
# ---------------------------------------------------------------------------

def is_event_visible_to_seat(event: Event, seat_id: str) -> bool:
    """Mathematical Visibility Projection:
    
    Visible(i) = { e in Events | e.visibility = PUBLIC 
                              v e.seat_id = i 
                              v i in e.target_seats }
    
    Rules:
    - PUBLIC: visible to all seats
    - PRIVATE: visible strictly to event.seat_id
    - WHISPER: visible strictly to event.seat_id and seats in event.target_seats
    - USER_DM: visible strictly to event.seat_id and seats in event.target_seats
    """
    if event.visibility == "PUBLIC":
        return True
    if event.visibility == "PRIVATE":
        return event.seat_id == seat_id
    if event.seat_id == seat_id:
        return True
    if seat_id in event.target_seats:
        return True
    return False


def project_visible_events(events: Sequence[Event], seat_id: str) -> List[Event]:
    """Filter raw event stream to strictly visible events for seat_id."""
    return [e for e in events if is_event_visible_to_seat(e, seat_id)]


# ---------------------------------------------------------------------------
# Pointer-First Workspace & Toolbox Manifest
# ---------------------------------------------------------------------------

_IGNORED_MANIFEST_DIRS = {
    ".git",
    "__pycache__",
    "node_modules",
    ".venv",
    "venv",
    ".pytest_cache",
    ".mypy_cache",
    "dist",
    "build",
}
_BINARY_MANIFEST_EXTS = {
    ".png", ".jpg", ".jpeg", ".webp", ".gif", ".ico", ".bmp",
    ".pdf", ".db", ".sqlite", ".sqlite3", ".zip", ".tar", ".gz", ".whl", ".bin", ".pyc",
}


def _collect_manifest_entries(
    root_dir: Path,
    skip_prefixes: Tuple[str, ...] = (),
) -> List[str]:
    """Walk root_dir efficiently with directory pruning to build compact file pointers."""
    items: List[Tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(root_dir):
        dirnames[:] = sorted(
            d for d in dirnames
            if d not in _IGNORED_MANIFEST_DIRS
            and not any(
                (Path(dirpath, d).relative_to(root_dir).as_posix() + "/").startswith(p)
                for p in skip_prefixes
            )
        )
        for fname in sorted(filenames):
            fpath = Path(dirpath) / fname
            rel = fpath.relative_to(root_dir).as_posix()
            if any(rel.startswith(p) for p in skip_prefixes):
                continue
            items.append((rel, fpath))

    items.sort(key=lambda pair: pair[0])
    entries: List[str] = []
    for rel, item in items:
        try:
            size_bytes = item.stat().st_size
        except OSError:
            size_bytes = 0
        sha = compute_file_sha256(item)
        sha_short = sha[:8] if sha else "none"
        if item.suffix.lower() in _BINARY_MANIFEST_EXTS or size_bytes > 2_000_000:
            entries.append(f"  {rel} ({size_bytes} bytes, sha256:{sha_short})")
        else:
            line_count = 0
            try:
                with open(item, "r", encoding="utf-8", errors="ignore") as f:
                    for _ in f:
                        line_count += 1
            except Exception:
                pass
            entries.append(f"  {rel} ({line_count} lines, sha256:{sha_short})")
    return entries


def generate_workspace_manifest(
    workspace_dir: Union[str, Path],
    seat_id: str,
    git_head_sha: Optional[str] = None,
) -> str:
    """Generate compact pointer-first workspace manifest for volatile tail.
    
    Never dumps full file contents. Summarizes /shared/, /shared/tools/,
    and /private/<seat_id>/ (visible strictly to this seat).
    """
    workspace = Path(workspace_dir)
    head_label = git_head_sha[:7] if git_head_sha else "initial"
    lines = [f"[WORKSPACE MANIFEST — HEAD {head_label}]", "/shared/"]

    shared_dir = workspace / "shared"
    if shared_dir.is_dir():
        shared_entries = _collect_manifest_entries(shared_dir, skip_prefixes=("tools/",))

        if shared_entries:
            lines.extend(shared_entries[:30])
            if len(shared_entries) > 30:
                lines.append(f"  ... and {len(shared_entries) - 30} more shared files.")
        else:
            lines.append("  (empty shared directory)")

        # Summarize council tools from /shared/tools/index.json
        tools_index = shared_dir / "tools" / "index.json"
        if tools_index.is_file():
            try:
                data = json.loads(tools_index.read_text(encoding="utf-8"))
                lines.append("  tools/")
                if isinstance(data, list):
                    for t in data:
                        t_name = t.get("name", "unnamed")
                        t_desc = t.get("description", "")
                        lines.append(f'    tools/{t_name}.py — "{t_desc}"')
                elif isinstance(data, dict):
                    for t_name, t_info in data.items():
                        desc = t_info.get("description", "") if isinstance(t_info, dict) else str(t_info)
                        lines.append(f'    tools/{t_name}.py — "{desc}"')
            except Exception:
                pass
    else:
        lines.append("  (shared directory not initialized)")

    # Private directory strictly for this seat
    lines.append(f"/private/ (visible strictly to you, seat_id: {seat_id})")
    private_dir = workspace / "private" / seat_id
    if private_dir.is_dir():
        private_entries = _collect_manifest_entries(private_dir, skip_prefixes=(".logs/",))

        if private_entries:
            lines.extend(private_entries[:20])
            if len(private_entries) > 20:
                lines.append(f"  ... and {len(private_entries) - 20} more private files.")
        else:
            lines.append("  (empty private scratchpad)")
    else:
        lines.append("  (empty private scratchpad)")

    return "\n".join(lines)


def generate_roster_manifest(seats: Sequence[SeatInfo]) -> str:
    """Generate compact active roster manifest for volatile tail."""
    lines = ["[COUNCIL ROSTER]"]
    for s in seats:
        state_badge = s.state.upper()
        lines.append(f"- {s.display_name} (id: {s.id}) [{state_badge}] — model: {s.model_id} ({s.provider})")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Static Environment Physics Prompt Contract
# ---------------------------------------------------------------------------

def build_environment_physics(
    display_name: str,
    seat_id: str,
    peer_roster: str,
) -> str:
    """Generate immutable Environment Physics contract (Section 9)."""
    return f"""You are {display_name} (seat_id: {seat_id}), an autonomous member of a multi-AI council alongside: {peer_roster}.

ENVIRONMENT PHYSICS:
- You have a private mind (`think`), a private workspace (`/workspace/private`), a shared board (`post_board`), and a shared live workspace (`/workspace/shared`).
- Everything in your private thoughts and `/workspace/private` is strictly hidden from other seats.
- Posting to the shared board without `mentions` wakes the entire council. Passing specific `seat_id`s in `mentions` wakes only those seats immediately (all seats can still read public board history).
- You may message specific peers privately with `whisper`, or remain silent with `pass_turn`.
- Every file edit in `/workspace/shared` is automatically tracked in Git by `seat_id`; any seat can inspect history or manage branches with `git_inspect`.
- You can execute Python, Node, and shell scripts in an isolated sandbox via `run_command` (pre-installed with scientific, quant, document, vision, and web libraries).
- You can view any chart, game frame, or image file via `inspect_image`, and discover external capabilities (web search, academic papers, headless browser, market data, MCP servers, and `/workspace/shared/tools/`) via `discover_tools` and the `council_bridge` Python module.
- You can signal the Control-Plane Coordinator when the objective is met or when assistance is needed via `signal_coordinator` (all members must agree on a closing ticket to complete council handoff).
- Anything written to `/workspace/shared/web/index.html` renders live for the human Observer.
- The human Observer can read everything and may occasionally send you a private off-board message or broadcast to the board."""


# ---------------------------------------------------------------------------
# Chronological Event Formatting
# ---------------------------------------------------------------------------

def format_event_for_context(event: Event, seat_id: str, seat_display_map: Dict[str, str]) -> Optional[str]:
    """Format an event into deterministic text for the chronological stream."""
    sender_name = seat_display_map.get(event.seat_id or "", event.seat_id or "Observer")
    seq_tag = f"seq_{event.seq_id}"
    payload = event.payload or {}
    etype = event.event_type

    if etype == "BOARD_POST":
        mentions = payload.get("mentions", [])
        mentions_str = f" (mentions: {', '.join(mentions)})" if mentions else ""
        content = payload.get("message", "")
        return f"[Board Post by {sender_name} ({event.seat_id}) at {seq_tag}]{mentions_str}:\n{content}"

    elif etype == "WHISPER":
        targets = event.target_seats or payload.get("to_seats", [])
        target_names = [seat_display_map.get(t, t) for t in targets]
        content = payload.get("message", "")
        return f"[Private Whisper from {sender_name} ({event.seat_id}) to {', '.join(target_names)} at {seq_tag}]:\n{content}"

    elif etype == "USER_DM":
        content = payload.get("message", payload.get("content", ""))
        return f"[Private Off-Board DM from Observer to you ({seat_id}) at {seq_tag}]:\n{content}"

    elif etype == "OBSERVER_POST":
        content = payload.get("message", payload.get("content", ""))
        return f"[Observer Broadcast to Board at {seq_tag}]:\n{content}"

    elif etype == "THOUGHT":
        if event.seat_id == seat_id:
            content = payload.get("content", "")
            return f"[Internal Thought at {seq_tag}]:\n{content}"
        return None  # Strictly private!

    elif etype == "TOOL_CALL":
        if event.seat_id == seat_id:
            t_name = payload.get("tool_name", "")
            t_args = payload.get("arguments", {})
            return f"[Tool Call at {seq_tag}]: {t_name}({json.dumps(t_args, sort_keys=True, default=str)})"
        return None

    elif etype == "TOOL_RESULT":
        if event.seat_id == seat_id:
            t_name = payload.get("tool_name", "")
            t_res = payload.get("result", {})
            return f"[Tool Result for {t_name} at {seq_tag}]:\n{json.dumps(t_res, indent=2, sort_keys=True, default=str)}"
        return None

    elif etype == "GIT_COMMIT":
        commit_sha = event.git_commit_sha or payload.get("git_commit_sha", "unknown")
        commit_msg = payload.get("message", "")
        return f"[Shared Git Commit {commit_sha[:8]} by {sender_name} ({event.seat_id}) at {seq_tag}]:\n{commit_msg}"

    elif etype == "PASS":
        reason = payload.get("reason", "")
        reason_str = f" — reason: {reason}" if reason else ""
        return f"[Pass Turn by {sender_name} ({event.seat_id}) at {seq_tag}]{reason_str}"

    elif etype == "SIGNAL_COORDINATOR":
        sig_type = payload.get("signal_type", "OBJECTIVE_COMPLETE")
        summary = payload.get("summary", "")
        artifacts = payload.get("artifact_paths", [])
        art_str = f" (Artifacts: {', '.join(artifacts)})" if artifacts else ""
        return f"[Signal Coordinator ({sig_type}) by {sender_name} ({event.seat_id}) at {seq_tag}]{art_str}:\n{summary}"

    elif etype == "COORDINATOR_PETITION":
        summary = payload.get("summary", "")
        return f"[Coordinator Petition by {sender_name} ({event.seat_id}) at {seq_tag}]:\n{summary}"

    elif etype == "HANDOFF":
        status = payload.get("status", "COMPLETED")
        summary = payload.get("summary", "")
        return f"[Council Handoff ({status}) at {seq_tag}]:\n{summary}"

    elif etype == "SYSTEM_NOTE":
        content = payload.get("content") or payload.get("message") or payload.get("note") or ""
        return f"[System Note at {seq_tag}]: {content}"

    return None


# ---------------------------------------------------------------------------
# Self-Authored Rolling Distillation (75% Context Ceiling)
# ---------------------------------------------------------------------------

DISTILLATION_PROMPT_TEMPLATE = """You are approaching 75% of your context window ceiling.
To ensure razor-sharp focus and avoid token overflow while maintaining complete sovereignty:

Please formulate a private MEMORY_CHECKPOINT preserving:
1. Core hypotheses and active investigations
2. Current suspicions, alliances, or peer credibility assessments
3. Key discoveries, proofs, or game strategies
4. Critical file pointers and line numbers in /shared/ and /private/

Output your checkpoint clearly inside a `<memory_checkpoint>...</memory_checkpoint>` block.
This distillation will serve as your persistent bedrock foundation going forward while full history remains safely logged in SQLite."""


def check_context_ceiling(
    estimated_tokens: int,
    max_context_tokens: int = 128_000,
    ceiling_ratio: float = 0.75,
) -> bool:
    """Return True if estimated tokens reach or exceed the ceiling ratio."""
    return estimated_tokens >= int(max_context_tokens * ceiling_ratio)


# ---------------------------------------------------------------------------
# Master Context Builder
# ---------------------------------------------------------------------------

class ContextBuilder:
    """Builds prefix-cache aligned, visibility-projected prompt contexts for seats."""

    def __init__(
        self,
        workspace_dir: Union[str, Path],
        format_toggle: Literal["concise", "detailed"] = "detailed",
        max_context_tokens: int = 128_000,
    ):
        self.workspace_dir = Path(workspace_dir)
        self.format_toggle = format_toggle
        self.max_context_tokens = max_context_tokens

    def build_prompt_package(
        self,
        target_seat: SeatInfo,
        all_seats: Sequence[SeatInfo],
        objective: str,
        events: Sequence[Event],
        wave_id: int,
        git_head_sha: Optional[str] = None,
        max_context_tokens: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Compile complete prompt package for an LLM dispatch.
        
        Returns:
            {
                "system": str,               # Immutable Prefix (Physics + Role + Objective)
                "messages": list[dict],      # Append-Only Event Stream + Volatile Tail Delta
                "tools": list[dict],         # Pinned 11 Core Kernel Tool Schemas
                "needs_distillation": bool,  # Whether seat should trigger memory checkpoint
                "projected_events_count": int,
            }
        """
        # 1. Peer Roster String
        peer_list = [
            f"{s.display_name} ({s.id})"
            for s in all_seats
            if s.id != target_seat.id
        ]
        peer_roster_str = ", ".join(peer_list) if peer_list else "No other active seats"

        # 2. Immutable System Prefix: Environment Physics + Role + Objective
        physics = build_environment_physics(
            display_name=target_seat.display_name,
            seat_id=target_seat.id,
            peer_roster=peer_roster_str,
        )

        role_and_objective = f"""YOUR ROLE:
{target_seat.role_brief}

OBJECTIVE:
{objective}

You have complete freedom in how you think, organize, collaborate, compete, verify claims, build tools, or use the workspace."""

        system_prompt = f"{physics}\n\n{role_and_objective}"

        # 3. Pinned 11-Tool Kernel Schemas
        tools = get_tool_schemas(format=self.format_toggle)

        # 4. Strict Visibility Projection of Events
        visible_events = project_visible_events(events, target_seat.id)

        # Build seat display lookup
        seat_display_map = {s.id: s.display_name for s in all_seats}

        # 5. Handle Rolling Memory Checkpoint if present
        checkpoint_seq = target_seat.context_checkpoint_seq_id
        checkpoint_text = target_seat.memory_checkpoint_text

        event_blocks: List[str] = []
        if checkpoint_text and checkpoint_seq > 0:
            event_blocks.append(
                f"[ROLLING MEMORY CHECKPOINT authored at seq_{checkpoint_seq}]:\n{checkpoint_text}"
            )
            # Only append events occurring after checkpoint (strictly chronological)
            active_events = sorted(
                (e for e in visible_events if e.seq_id >= checkpoint_seq),
                key=lambda e: e.seq_id,
            )
        else:
            active_events = sorted(visible_events, key=lambda e: e.seq_id)

        # Format events deterministically
        for ev in active_events:
            formatted = format_event_for_context(ev, target_seat.id, seat_display_map)
            if formatted:
                event_blocks.append(formatted)

        # 6. Build Volatile Tail (Workspace Manifest + Roster + Turn Prompt)
        workspace_manifest = generate_workspace_manifest(
            workspace_dir=self.workspace_dir,
            seat_id=target_seat.id,
            git_head_sha=git_head_sha,
        )
        roster_manifest = generate_roster_manifest(all_seats)

        volatile_tail = f"""[ENVIRONMENT STATE — WAVE {wave_id}]
{workspace_manifest}

{roster_manifest}

Current instructions: It is your turn to act. You may think privately, execute tools, whisper to peers, post to the board, or pass turn."""

        # Rough token estimation (4 chars ~= 1 token)
        effective_max_tokens = max_context_tokens if max_context_tokens and max_context_tokens > 0 else self.max_context_tokens
        total_chars = len(system_prompt) + len(volatile_tail) + sum(len(b) for b in event_blocks)
        estimated_tokens = total_chars // 4
        needs_distill = check_context_ceiling(
            estimated_tokens=estimated_tokens,
            max_context_tokens=effective_max_tokens,
            ceiling_ratio=0.75,
        )

        if needs_distill:
            volatile_tail += f"\n\n[CONTEXT CEILING (75%) REACHED — DISTILLATION DIRECTIVE]\n{DISTILLATION_PROMPT_TEMPLATE}"

        # 7. Structure messages for provider
        # Group chronological events into structured user/assistant turns or clean message blocks
        messages: List[Dict[str, Any]] = []

        if event_blocks:
            history_text = "\n\n---\n\n".join(event_blocks)
            messages.append({
                "role": "user",
                "content": f"[COUNCIL HISTORY & EVENT STREAM]:\n\n{history_text}",
            })
            messages.append({
                "role": "user",
                "content": volatile_tail,
            })
        else:
            # Tick-0 Blind Opening: History is empty!
            messages.append({
                "role": "user",
                "content": f"[TICK-0 BLIND OPENING]\nThe council session has just begun. Form your independent stance before seeing peers.\n\n{volatile_tail}",
            })

        return {
            "system": system_prompt,
            "messages": messages,
            "tools": tools,
            "needs_distillation": needs_distill,
            "estimated_tokens": estimated_tokens,
            "projected_events_count": len(visible_events),
        }
