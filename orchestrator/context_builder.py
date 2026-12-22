"""Sovereign Multi-Seat AI Council — Context Builder & Visibility Projection.

Implements:
1. Strict visibility projection (public vs private vs whisper vs user_dm)
2. Prefix-cache deterministic ordering:
   - Immutable Prefix: Static Environment Physics -> Pinned 13-Tool Kernel -> Seat Role Brief & Objective
   - Append-Only Chronological Event Stream
   - Volatile Tail: Workspace manifest, active roster, git head
3. Pointer-first workspace & toolbox manifest generation
4. Self-authored rolling distillation prompt at 75% context ceiling
"""

from __future__ import annotations

import base64
import json
import os
import posixpath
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
    status: str = "ACTIVE"  # ACTIVE | REMOVED
    joined_at_seq_id: int = 0
    onboarding_mode: str = "full_public"

    def __post_init__(self) -> None:
        if isinstance(self.config, dict):
            if self.onboarding_mode == "full_public" and self.config.get("onboarding_mode"):
                self.onboarding_mode = str(self.config["onboarding_mode"])
            if self.joined_at_seq_id == 0 and self.config.get("joined_at_seq_id") is not None:
                try:
                    self.joined_at_seq_id = int(self.config["joined_at_seq_id"])
                except (TypeError, ValueError):
                    pass
        self.onboarding_mode = (self.onboarding_mode or "full_public").lower()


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
    if event.visibility in ("WHISPER", "USER_DM"):
        return event.seat_id == seat_id or seat_id in event.target_seats
    return False


def project_visible_events(
    events: Sequence[Event],
    seat_id: str,
    joined_at_seq_id: int = 0,
    onboarding_mode: str = "full_public",
) -> List[Event]:
    """Filter raw event stream to strictly visible events for seat_id.

    When onboarding_mode == 'minimal' and joined_at_seq_id > 0, historical events
    strictly prior to joined_at_seq_id are hidden (seq_id >= joined_at_seq_id).
    """
    minimal = (onboarding_mode or "full_public").lower() == "minimal" and int(joined_at_seq_id or 0) > 0
    cutoff = int(joined_at_seq_id or 0)
    return [
        e for e in events
        if is_event_visible_to_seat(e, seat_id)
        and (not minimal or e.seq_id >= cutoff)
    ]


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
    """Generate compact active roster manifest for volatile tail (excluding REMOVED seats)."""
    lines = ["[COUNCIL ROSTER]"]
    active_seats = [
        s for s in seats
        if str(getattr(s, "status", "ACTIVE")).upper() != "REMOVED"
    ]
    if not active_seats:
        lines.append("- (no active seats)")
    else:
        for s in active_seats:
            state_badge = s.state.upper()
            lines.append(f"- {s.display_name} (id: {s.id}) [{state_badge}] — model: {s.model_id} ({s.provider})")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Static Environment Physics Prompt Contract
# ---------------------------------------------------------------------------

def build_environment_physics(
    display_name: str,
    seat_id: str,
    peer_roster: Optional[str] = None,
) -> str:
    """Generate immutable Environment Physics contract (Section 9).

    Dynamic peer roster is placed in the volatile turn tail (not in the immutable
    system prefix) so KV prefix caching survives hot-add / hot-remove mutations.
    """
    if peer_roster:
        intro = f"You are {display_name} (seat_id: {seat_id}), an autonomous member of a multi-AI council alongside: {peer_roster}."
    else:
        intro = f"You are {display_name} (seat_id: {seat_id}), an autonomous member of a multi-AI council."
    return f"""{intro}

ENVIRONMENT PHYSICS:
- You have a private mind (`think`), a private workspace (`/workspace/private`), a shared board (`post_board`), and a shared live workspace (`/workspace/shared`).
- Everything in your private thoughts and `/workspace/private` is strictly hidden from other seats.
- Posting to the shared board without `mentions` wakes the entire council. Passing specific `seat_id`s in `mentions` wakes only those seats immediately. Tagging `@observer` or `@coordinator` (with no peer mentions or `@all`) posts visibly to the board while waking ZERO council peers — ideal when reporting completion without triggering new waves.
- Keep board posts concise with decisions, file paths, commit SHAs, and exact repro commands; put verbose logs and scratch scripts in `/workspace/private` or `/workspace/shared` files.
- You may message specific peers privately with `whisper`, or remain silent with `pass_turn`.
- Every file edit in `/workspace/shared` is automatically tracked in Git by `seat_id` (`git_inspect(action="show")` displays `--stat` + diff); both full 64-char and >=8-char hex prefixes of file `sha256` work for `base_sha256`. Use `write_file(append=True)` when appending sections to shared logs/ledgers so concurrent appends never conflict.
- You can execute Python, Node, and shell scripts in an isolated sandbox via `run_command` (pre-installed with `numpy`, `scipy`, `sympy`, `pandas`, `matplotlib`, `pypdf`, `python-docx`, `openpyxl`, `z3-solver`, Pillow, and optional `exclusive_perf=true` for uncontended timing runs). Note: headless Chrome runs on the host via `bridge.browser` (not by launching Playwright/Chromium directly inside `run_command`). If your task needs an extra specialty Python package, petition via `signal_coordinator("REQUEST_ASSISTANCE", summary="Install <package_name>")`.
- You can view any chart, game frame, or image file via `inspect_image`, and discover external capabilities (web search, academic papers, headless browser returning live console/page errors and screenshot `git_head`/`sha256` provenance, market data, MCP servers, and `/workspace/shared/tools/`) via `discover_tools` and `council_bridge`.
- You can signal the Control-Plane Coordinator non-blockingly via `signal_coordinator`: use `MILESTONE_READY` (optional `label`) to record a versioned Git tag and Milestone Card without pausing or closing the council, `READY_FOR_REVIEW` in `mission` mode when deliverables are ready for the Observer, or `REQUEST_ASSISTANCE` for help. Never ask peers to vote to close — when your work is complete and nothing needs peer action, simply `pass_turn` so the room rests cleanly at `QUIET_PARKED` (Idle & Synced, 0 tokens).
- Static web apps written to `/workspace/shared/web/index.html` render live for the human Observer — and for your browser bridge at `http://127.0.0.1:8090/stage/<session_id>/` without needing a separate preview server.
- The human Observer can read everything and may occasionally send you a private off-board message or broadcast to the board."""


# ---------------------------------------------------------------------------
# Multimodal Vision Attachment Helpers
# ---------------------------------------------------------------------------

_ALLOWED_VISION_MIMES = frozenset({
    "image/png",
    "image/jpeg",
    "image/jpg",
    "image/webp",
    "image/gif",
})
_EXT_TO_MIME = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    "png": "image/png",
    "jpg": "image/jpeg",
    "jpeg": "image/jpeg",
    "webp": "image/webp",
    "gif": "image/gif",
}
_MAX_VISION_IMAGE_BYTES = 5 * 1024 * 1024
_MAX_VISION_BASE64_CHARS = 7 * 1024 * 1024
_MAX_RECENT_VISION_IMAGES = 3
_VISION_TAIL_WINDOW = 10


def _normalize_mime_type(raw_mime: Optional[str], fmt: Optional[str] = None) -> Optional[str]:
    if raw_mime:
        m = raw_mime.strip().lower()
        if m == "image/jpg":
            m = "image/jpeg"
        if m in _ALLOWED_VISION_MIMES:
            return m
    if fmt:
        return _EXT_TO_MIME.get(fmt.strip().lower())
    return None


def _build_image_block_from_data_url(data_url: str) -> Optional[Dict[str, Any]]:
    if not isinstance(data_url, str) or not data_url.startswith("data:") or ";base64," not in data_url:
        return None
    header, b64_data = data_url.split(";base64,", 1)
    media_type = _normalize_mime_type(header[len("data:"):])
    b64_clean = b64_data.strip()
    if not media_type or not b64_clean or len(b64_clean) > _MAX_VISION_BASE64_CHARS:
        return None
    try:
        base64.b64decode(b64_clean, validate=True)
    except Exception:
        return None
    return {
        "type": "image",
        "source": {
            "type": "base64",
            "media_type": media_type,
            "data": b64_clean,
        },
    }


def _extract_image_block_from_dict(
    res_dict: Dict[str, Any],
    workspace_dir: Optional[Path] = None,
) -> Optional[Dict[str, Any]]:
    if not isinstance(res_dict, dict):
        return None
    if res_dict.get("status") not in (None, "success"):
        return None
    has_vision_flag = bool(res_dict.get("inject_vision"))
    has_explicit_image = any(k in res_dict for k in ("data_url", "image_base64", "image"))
    if not has_vision_flag and not has_explicit_image:
        return None

    # 1. Nested {"image": ...} block
    img_field = res_dict.get("image")
    if isinstance(img_field, dict):
        if img_field.get("type") == "image" and isinstance(img_field.get("source"), dict):
            src = img_field["source"]
            mime = _normalize_mime_type(src.get("media_type"))
            data = src.get("data")
            if mime and isinstance(data, str) and data.strip() and len(data) <= _MAX_VISION_BASE64_CHARS:
                try:
                    base64.b64decode(data.strip(), validate=True)
                    return {
                        "type": "image",
                        "source": {"type": "base64", "media_type": mime, "data": data.strip()},
                    }
                except Exception:
                    pass
        nested = _extract_image_block_from_dict({**img_field, "inject_vision": True}, workspace_dir)
        if nested:
            return nested
    elif isinstance(img_field, str):
        blk = _build_image_block_from_data_url(img_field)
        if blk:
            return blk

    # 2. data_url / image_url string
    for url_key in ("data_url", "image_url"):
        val = res_dict.get(url_key)
        if isinstance(val, dict):
            val = val.get("url")
        if isinstance(val, str):
            blk = _build_image_block_from_data_url(val)
            if blk:
                return blk

    # 3. Raw base64 payload + mime/format
    for b64_key in ("image_base64", "base64", "data"):
        b64_val = res_dict.get(b64_key)
        if isinstance(b64_val, str) and b64_val.strip():
            b64_clean = b64_val.strip()
            if b64_clean.startswith("data:"):
                blk = _build_image_block_from_data_url(b64_clean)
                if blk:
                    return blk
            mime = _normalize_mime_type(
                res_dict.get("mime_type") or res_dict.get("media_type"),
                res_dict.get("format"),
            )
            if mime and len(b64_clean) <= _MAX_VISION_BASE64_CHARS:
                try:
                    base64.b64decode(b64_clean, validate=True)
                    return {
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": mime,
                            "data": b64_clean,
                        },
                    }
                except Exception:
                    pass

    # 4. Contained local workspace file fallback when inject_vision=True
    raw_path = res_dict.get("path")
    if has_vision_flag and isinstance(raw_path, str) and workspace_dir is not None:
        try:
            ws_root = Path(workspace_dir).resolve()
            p = Path(raw_path)
            resolved = p.resolve() if p.is_absolute() else (ws_root / p).resolve()
            resolved.relative_to(ws_root)
            if resolved.is_file() and resolved.stat().st_size <= _MAX_VISION_IMAGE_BYTES:
                mime = _EXT_TO_MIME.get(resolved.suffix.lower())
                if mime:
                    b64_encoded = base64.b64encode(resolved.read_bytes()).decode("ascii")
                    return {
                        "type": "image",
                        "source": {
                            "type": "base64",
                            "media_type": mime,
                            "data": b64_encoded,
                        },
                    }
        except Exception:
            pass

    return None


def extract_vision_blocks_from_event(
    event: Event,
    seat_id: str,
    workspace_dir: Optional[Path] = None,
) -> List[Dict[str, Any]]:
    """Extract provider-agnostic multimodal content blocks from an authorized TOOL_RESULT event."""
    if not is_event_visible_to_seat(event, seat_id):
        return []
    if event.event_type != "TOOL_RESULT" or event.seat_id != seat_id:
        return []
    payload = event.payload or {}
    t_res = payload.get("result")
    if not isinstance(t_res, dict):
        return []

    img_block = _extract_image_block_from_dict(t_res, workspace_dir=workspace_dir)
    if not img_block:
        return []

    detail = str(t_res.get("detail") or "").strip().lower()
    if detail in ("low", "high", "auto"):
        img_block = {**img_block, "detail": detail}

    t_name = payload.get("tool_name", "inspect_image")
    img_path = t_res.get("path", "image")
    return [
        {
            "type": "text",
            "text": f"[Vision Attachment from {t_name} at seq_{event.seq_id}: {img_path}]",
        },
        img_block,
    ]


def _sanitize_tool_result_for_text(t_res: Any) -> Any:
    """Redact large base64/data_url image blobs from JSON text while preserving metadata."""
    if not isinstance(t_res, dict):
        return t_res
    cleaned = dict(t_res)
    for key in ("image_base64", "data_url", "image_url", "image_data", "base64"):
        val = cleaned.get(key)
        if isinstance(val, str) and len(val) > 128:
            cleaned[key] = f"<omitted {len(val)} chars; attached as vision image>"
        elif isinstance(val, dict) and isinstance(val.get("url"), str) and len(val["url"]) > 128:
            cleaned[key] = {**val, "url": f"<omitted {len(val['url'])} chars; attached as vision image>"}
    if isinstance(cleaned.get("image"), dict):
        img_copy = dict(cleaned["image"])
        for key in ("data", "base64", "data_url", "image_url", "image_base64"):
            if isinstance(img_copy.get(key), str) and len(img_copy[key]) > 128:
                img_copy[key] = f"<omitted {len(img_copy[key])} chars>"
        cleaned["image"] = img_copy
    return cleaned


# ---------------------------------------------------------------------------
# Chronological Event Formatting
# ---------------------------------------------------------------------------

def _normalize_context_path(raw_path: str, scope: str, seat_id: str) -> str:
    """Normalize workspace-prefixed paths so superseded read/write comparisons match."""
    rel = str(raw_path or "").strip()
    if not rel:
        return ""
    if scope == "shared":
        for prefix in ("/workspace/shared/", "/shared/", "shared/"):
            if rel.startswith(prefix):
                rel = rel[len(prefix):]
                break
    elif scope == "private":
        clean_seat = str(seat_id or "").strip().lstrip("@")
        for prefix in (
            f"/workspace/private/{clean_seat}/",
            f"/private/{clean_seat}/",
            f"private/{clean_seat}/",
            "/workspace/private/",
            "/private/",
            "private/",
        ):
            if rel.startswith(prefix):
                rel = rel[len(prefix):]
                break
    rel = rel.lstrip("/")
    norm = posixpath.normpath(rel)
    if norm in (".", ""):
        return ""
    return norm.removeprefix("./")


def _find_superseded_read_seqs(
    events: Sequence[Event],
    seat_id: str,
) -> Dict[int, str]:
    """Identify read_file TOOL_RESULT seq_ids superseded by a later broader read or file edit."""
    reads: List[Tuple[int, str, str, int, int]] = []
    writes: List[Tuple[int, str, str]] = []

    for ev in events:
        if ev.event_type != "TOOL_RESULT" or ev.seat_id != seat_id:
            continue
        payload = ev.payload or {}
        t_name = str(payload.get("tool_name") or "")
        t_res = payload.get("result")
        if not isinstance(t_res, dict) or t_res.get("status") != "success":
            continue
        scope = str(t_res.get("scope") or "shared").strip().lower()
        rel = _normalize_context_path(str(t_res.get("path") or ""), scope, seat_id)
        if not rel:
            continue
        if t_name == "read_file":
            s_line = int(t_res["start_line"]) if t_res.get("start_line") is not None else 1
            e_line = int(t_res["end_line"]) if t_res.get("end_line") is not None else 200
            reads.append((ev.seq_id, scope, rel, s_line, e_line))
        elif t_name in ("write_file", "patch_file"):
            writes.append((ev.seq_id, scope, rel))

    superseded: Dict[int, str] = {}
    for idx, (seq_i, sc_i, path_i, s_i, e_i) in enumerate(reads):
        reason: Optional[str] = None
        for seq_w, sc_w, path_w in writes:
            if seq_w > seq_i and sc_w == sc_i and path_w == path_i:
                reason = f"[Tool Result for read_file at seq_{seq_i}]: [Superseded '{path_i}' lines {s_i}-{e_i} — modified later at seq_{seq_w}]"
                break
        if reason is None:
            for seq_j, sc_j, path_j, s_j, e_j in reads[idx + 1:]:
                if sc_j == sc_i and path_j == path_i and s_j <= s_i and e_j >= e_i:
                    reason = f"[Tool Result for read_file at seq_{seq_i}]: [Superseded '{path_i}' lines {s_i}-{e_i} — re-read at seq_{seq_j}]"
                    break
        if reason is not None:
            superseded[seq_i] = reason
    return superseded


def format_event_for_context(
    event: Event,
    seat_id: str,
    seat_display_map: Dict[str, str],
    current_wave_id: Optional[int] = None,
    superseded_reads: Optional[Dict[int, str]] = None,
) -> Optional[str]:
    """Format an event into deterministic text for the chronological stream."""
    if not is_event_visible_to_seat(event, seat_id):
        return None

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
        mentions = payload.get("mentions", []) or []
        mentions_str = f" (mentions: {', '.join(mentions)})" if mentions else ""
        content = payload.get("message", payload.get("content", ""))
        return f"[Observer Broadcast to Board at {seq_tag}]{mentions_str}:\n{content}"

    elif etype == "OBSERVER_FILE_DROP":
        rel_name = str(payload.get("filename") or "").lstrip("/")
        sandbox_path = payload.get("sandbox_path") or (f"/workspace/shared/{rel_name}" if rel_name else "/workspace/shared/")
        size_bytes = payload.get("size_bytes")
        sha256 = str(payload.get("sha256") or "")[:12]
        meta_parts: List[str] = []
        if isinstance(size_bytes, (int, float)) and not isinstance(size_bytes, bool):
            meta_parts.append(f"{int(size_bytes)} bytes")
        if sha256:
            meta_parts.append(f"sha256:{sha256}")
        if event.git_commit_sha or payload.get("commit_sha"):
            csha = str(event.git_commit_sha or payload.get("commit_sha"))[:8]
            meta_parts.append(f"commit:{csha}")
        elif payload.get("git_committed") is False:
            meta_parts.append("on disk; >5 MB Git cutoff")
        meta_str = f" ({', '.join(meta_parts)})" if meta_parts else ""
        note = payload.get("message") or f"Observer uploaded file: {sandbox_path}"
        return f"[Observer File Uploaded at {seq_tag}]{meta_str}:\nPath: {sandbox_path}\n{note}"

    elif etype == "THOUGHT":
        if event.seat_id == seat_id:
            content = str(payload.get("content", "") or "")
            # Quantize compaction horizon to 4-wave epochs so messages[0] stays byte-identical
            # across waves (preserving KV prefix cache) instead of shifting on every single wave.
            if current_wave_id is not None and len(content) > 1200:
                compaction_epoch = (int(current_wave_id) // 4) * 4
                if compaction_epoch >= 4 and int(getattr(event, "wave_id", 0) or 0) < (compaction_epoch - 1):
                    omitted = len(content) - 900
                    content = (
                        f"{content[:500]}\n"
                        f"... [compacted {omitted} chars from wave {event.wave_id}; full trace preserved in SQLite] ...\n"
                        f"{content[-400:]}"
                    )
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
            if superseded_reads and event.seq_id in superseded_reads:
                return superseded_reads[event.seq_id]
            t_name = payload.get("tool_name", "")
            t_res = _sanitize_tool_result_for_text(payload.get("result", {}))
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

    elif etype in ("SIGNAL_COORDINATOR", "MILESTONE_READY", "READY_FOR_REVIEW"):
        sig_type = payload.get("signal_type", etype)
        summary = payload.get("summary", "")
        artifacts = payload.get("artifact_paths", [])
        tag = payload.get("git_tag") or payload.get("label") or ""
        tag_str = f" [tag: {tag}]" if tag else ""
        art_str = f" (Artifacts: {', '.join(artifacts)})" if artifacts else ""
        return f"[Signal Coordinator ({sig_type}) by {sender_name} ({event.seat_id}) at {seq_tag}]{tag_str}{art_str}:\n{summary}"

    elif etype == "COORDINATOR_PETITION":
        summary = payload.get("summary", "")
        return f"[Coordinator Petition by {sender_name} ({event.seat_id}) at {seq_tag}]:\n{summary}"

    elif etype == "HANDOFF":
        status = payload.get("status", "COMPLETED")
        summary = payload.get("summary", "")
        return f"[Council Handoff ({status}) at {seq_tag}]:\n{summary}"

    elif etype in ("SEAT_JOINED", "SEAT_REMOVED"):
        content = payload.get("message") or payload.get("content") or f"Seat {payload.get('seat_id', '')} ({etype})"
        return f"[Room Event ({etype}) at {seq_tag}]: {content}"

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
        exclusive_checkpoint: bool = False,
        include_tool_tokens: Optional[bool] = None,
        lifecycle_mode: Optional[str] = None,
        session_id: Optional[str] = None,
        active_caps: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Compile complete prompt package for an LLM dispatch.
        
        Returns:
            {
                "system": str,               # Immutable Prefix (Physics + Role + Objective)
                "messages": list[dict],      # Append-Only Event Stream + Volatile Tail Delta
                "tools": list[dict],         # Pinned 13 Core Kernel Tool Schemas
                "needs_distillation": bool,  # Whether seat should trigger memory checkpoint
                "estimated_tokens": int,
                "tool_schema_tokens": int,
                "projected_events_count": int,
                "vision_attachments_count": int,
            }
        """
        # 1. Active Peer Roster String (placed in volatile tail to preserve KV prefix cache)
        peer_list = [
            f"{s.display_name} ({s.id})"
            for s in all_seats
            if s.id != target_seat.id and str(getattr(s, "status", "ACTIVE")).upper() != "REMOVED"
        ]
        peer_roster_str = ", ".join(peer_list) if peer_list else "No other active seats"

        # 2. Immutable System Prefix: Environment Physics + Role + Objective
        physics = build_environment_physics(
            display_name=target_seat.display_name,
            seat_id=target_seat.id,
        )

        role_and_objective = f"""YOUR ROLE:
{target_seat.role_brief}

OBJECTIVE:
{objective}

You have complete freedom in how you think, organize, collaborate, compete, verify claims, build tools, or use the workspace."""

        system_prompt = f"{physics}\n\n{role_and_objective}"

        # 3. Pinned 13-Tool Kernel Schemas
        tools = get_tool_schemas(format=self.format_toggle)

        # 4. Strict Visibility Projection of Events (including minimal onboarding cutoff)
        visible_events = project_visible_events(
            events,
            target_seat.id,
            joined_at_seq_id=getattr(target_seat, "joined_at_seq_id", 0),
            onboarding_mode=getattr(target_seat, "onboarding_mode", "full_public"),
        )

        # Build seat display lookup (keep removed seat names for historical attribution)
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
                (
                    e for e in visible_events
                    if (e.seq_id > checkpoint_seq if exclusive_checkpoint else e.seq_id >= checkpoint_seq)
                ),
                key=lambda e: e.seq_id,
            )
        else:
            active_events = sorted(visible_events, key=lambda e: e.seq_id)

        # Format events deterministically (fold superseded read_file reads + compact stale >2-wave THOUGHTs)
        superseded_reads = _find_superseded_read_seqs(active_events, target_seat.id)
        for ev in active_events:
            formatted = format_event_for_context(
                ev,
                target_seat.id,
                seat_display_map,
                current_wave_id=wave_id,
                superseded_reads=superseded_reads,
            )
            if formatted:
                event_blocks.append(formatted)

        # Collect recent multimodal vision attachments (for last/recent inspect_image results)
        vision_blocks: List[Dict[str, Any]] = []
        vision_count = 0
        recent_tail_events = active_events[-_VISION_TAIL_WINDOW:]
        recent_vision_pairs: List[List[Dict[str, Any]]] = []
        for ev in recent_tail_events:
            blocks = extract_vision_blocks_from_event(
                ev,
                seat_id=target_seat.id,
                workspace_dir=self.workspace_dir,
            )
            if blocks:
                recent_vision_pairs.append(blocks)
        for pair in recent_vision_pairs[-_MAX_RECENT_VISION_IMAGES:]:
            vision_blocks.extend(pair)
            vision_count += 1

        # 6. Build Volatile Tail (Workspace Manifest + Active Peers + Roster + Turn Prompt)
        workspace_manifest = generate_workspace_manifest(
            workspace_dir=self.workspace_dir,
            seat_id=target_seat.id,
            git_head_sha=git_head_sha,
        )
        roster_manifest = generate_roster_manifest(all_seats)

        meta_lines: List[str] = []
        clean_sid = str(session_id or "").strip()
        if clean_sid:
            meta_lines.append(f"Session ID: {clean_sid}")
            meta_lines.append(f"Live Preview URL: http://127.0.0.1:8090/stage/{clean_sid}/")
        clean_mode = str(lifecycle_mode or "").strip().lower()
        if clean_mode:
            meta_lines.append(f"Lifecycle Mode: {clean_mode}")
        if isinstance(active_caps, dict):
            cap_parts: List[str] = []
            mw = active_caps.get("max_waves")
            if mw is not None and int(mw) > 0:
                cap_parts.append(f"max_waves={int(mw)}")
            mwc = active_caps.get("max_waves_per_cycle")
            if mwc is not None and int(mwc) > 0:
                cap_parts.append(f"max_waves_per_cycle={int(mwc)}")
            cb = active_caps.get("cycle_budget_usd")
            if cb is not None and float(cb) > 0.0:
                cap_parts.append(f"cycle_budget_usd=${float(cb):.2f}")
            bl = active_caps.get("budget_limit_usd")
            if bl is not None and float(bl) > 0.0:
                cap_parts.append(f"budget_limit_usd=${float(bl):.2f}")
            if cap_parts:
                meta_lines.append(f"Active Caps: {', '.join(cap_parts)}")
        meta_block = ("\n" + "\n".join(meta_lines)) if meta_lines else ""

        volatile_tail = f"""[ENVIRONMENT STATE — WAVE {wave_id}]{meta_block}
Active Peers: {peer_roster_str}

{workspace_manifest}

{roster_manifest}

Current instructions: It is your turn to act. You may think privately, execute tools, whisper to peers, post to the board, or pass turn."""

        # Rough token estimation (4 chars ~= 1 token)
        effective_max_tokens = max_context_tokens if max_context_tokens and max_context_tokens > 0 else self.max_context_tokens
        tool_schema_chars = len(json.dumps(tools))
        tool_schema_tokens = tool_schema_chars // 4
        add_tool_overhead = (effective_max_tokens >= 8192) if include_tool_tokens is None else bool(include_tool_tokens)

        total_chars = len(system_prompt) + len(volatile_tail) + sum(len(b) for b in event_blocks)
        if add_tool_overhead:
            total_chars += tool_schema_chars
        vision_token_est = sum(
            (256 if str(blk.get("detail") or "").lower() == "low" else 1000)
            for blk in vision_blocks
            if isinstance(blk, dict) and blk.get("type") == "image"
        )
        estimated_tokens = (total_chars // 4) + vision_token_est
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
            tail_content: Union[str, List[Dict[str, Any]]] = (
                [{"type": "text", "text": volatile_tail}, *vision_blocks]
                if vision_blocks
                else volatile_tail
            )
            messages.append({
                "role": "user",
                "content": tail_content,
            })
        else:
            # Tick-0 Blind Opening: History is empty!
            opening_text = f"[TICK-0 BLIND OPENING]\nThe council session has just begun. Form your independent stance before seeing peers.\n\n{volatile_tail}"
            opening_content: Union[str, List[Dict[str, Any]]] = (
                [{"type": "text", "text": opening_text}, *vision_blocks]
                if vision_blocks
                else opening_text
            )
            messages.append({
                "role": "user",
                "content": opening_content,
            })

        return {
            "system": system_prompt,
            "messages": messages,
            "tools": tools,
            "needs_distillation": needs_distill,
            "estimated_tokens": estimated_tokens,
            "tool_schema_tokens": tool_schema_tokens,
            "projected_events_count": len(visible_events),
            "vision_attachments_count": vision_count,
        }
