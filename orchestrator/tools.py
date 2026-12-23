"""Sovereign Multi-Seat AI Council — Tier 1 Core Kernel Tools.

Provides the 13 Tier 1 Core Kernel primitives:
1. think
2. post_board
3. whisper
4. pass_turn
5. list_files
6. read_file
7. write_file
8. patch_file
9. git_inspect
10. run_command
11. inspect_image
12. discover_tools
13. signal_coordinator

Includes full JSON schemas, concise/detailed format toggles, actionable error payloads,
2-3 realistic usage examples per tool, and robust sync/async execution dispatchers.
"""

from __future__ import annotations

import asyncio
import base64
import difflib
import fnmatch
import hashlib
import inspect
import json
import logging
import os
import posixpath
import re
import shlex
import signal
import subprocess
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Path, Lock & Security Resolvers
# ---------------------------------------------------------------------------

_FILE_LOCKS: Dict[str, threading.Lock] = {}
_FILE_LOCKS_GUARD = threading.Lock()
_LOG_ALLOC_LOCK = threading.Lock()

MAX_VISION_IMAGE_BYTES = 5 * 1024 * 1024  # 5 MB


def _get_path_lock(path: Path) -> threading.Lock:
    """Return a per-path threading.Lock to serialize read-check-write-commit."""
    key = str(path.resolve())
    with _FILE_LOCKS_GUARD:
        lock = _FILE_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _FILE_LOCKS[key] = lock
        return lock


def _allocate_log_file(logs_dir: Path, seq_id: int) -> Path:
    """Allocate a non-overwriting command log file path under logs_dir."""
    logs_dir.mkdir(parents=True, exist_ok=True)
    with _LOG_ALLOC_LOCK:
        candidate = logs_dir / f"cmd_{seq_id}.log"
        suffix = 2
        while candidate.exists():
            candidate = logs_dir / f"cmd_{seq_id}_{suffix}.log"
            suffix += 1
        fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.close(fd)
        return candidate


def _sha256_matches(expected: str, actual: str) -> bool:
    """Compare SHA-256 digests with safe >=8-char lowercase hex prefix matching."""
    exp = (expected or "").strip().lower()
    act = (actual or "").strip().lower()
    if not exp or not act:
        return exp == act
    if exp == act:
        return True
    if len(exp) >= 8 and all(c in "0123456789abcdef" for c in exp):
        return act.startswith(exp)
    return False


class SecurityError(Exception):
    """Raised when an operation attempts to breach filesystem boundaries."""
    pass


def resolve_scope_path(
    workspace_dir: Union[str, Path],
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str = ".",
) -> Path:
    """Resolve a relative path within shared or per-seat private workspace.
    
    Strictly prevents path traversal attacks outside of the assigned scope
    and blocks access to protected `.git` internals.
    """
    clean_seat = (seat_id or "").strip().lstrip("@")
    if not clean_seat or not re.fullmatch(r"[A-Za-z0-9_.-]+", clean_seat) or clean_seat in (".", ".."):
        raise SecurityError(f"Invalid seat_id '{seat_id}'.")

    workspace_dir = Path(workspace_dir).resolve()
    if scope == "shared":
        base_dir = (workspace_dir / "shared").resolve()
    elif scope == "private":
        base_dir = (workspace_dir / "private" / clean_seat).resolve()
    else:
        raise SecurityError(f"Invalid scope '{scope}'. Must be 'shared' or 'private'.")

    # Ensure base directory exists
    base_dir.mkdir(parents=True, exist_ok=True)

    # Normalize virtual container prefixes emitted by LLMs (e.g. /workspace/shared/..., shared/...)
    clean_rel = (rel_path or ".").strip() or "."
    if clean_rel.startswith("./"):
        clean_rel = clean_rel[2:] or "."
    if scope == "shared":
        for prefix in ("/workspace/shared/", "/shared/", "shared/"):
            if clean_rel.startswith(prefix):
                clean_rel = clean_rel[len(prefix):] or "."
                break
        if clean_rel in ("/workspace/shared", "/shared", "shared"):
            clean_rel = "."
    elif scope == "private":
        for prefix in (
            f"/workspace/private/{clean_seat}/",
            f"/private/{clean_seat}/",
            f"private/{clean_seat}/",
        ):
            if clean_rel.startswith(prefix):
                clean_rel = clean_rel[len(prefix):] or "."
                break
        else:
            for generic_prefix in ("/workspace/private/", "/private/", "private/"):
                if clean_rel.startswith(generic_prefix):
                    remainder = clean_rel[len(generic_prefix):]
                    first_seg = remainder.split("/", 1)[0]
                    other_seat_dir = workspace_dir / "private" / first_seg
                    looks_like_seat_ns = (
                        "/" in remainder
                        and not (base_dir / first_seg).exists()
                        and bool(re.match(r"^(?:seat[_-]|other[_-]|agent[_-]|ghost[_-])|(?:[_-]seat)$", first_seg, re.I))
                    )
                    if first_seg and first_seg != clean_seat and (other_seat_dir.exists() or looks_like_seat_ns):
                        raise SecurityError(
                            f"Access denied: path '{rel_path}' escapes {scope} boundary for seat '{clean_seat}'."
                        )
                    clean_rel = remainder or "."
                    break
        if clean_rel in (
            f"/workspace/private/{clean_seat}",
            f"/private/{clean_seat}",
            f"private/{clean_seat}",
            "/workspace/private",
            "/private",
            "private",
        ):
            clean_rel = "."

    # Clean and resolve target path
    target = (base_dir / clean_rel).resolve()
    try:
        target.relative_to(base_dir)
    except ValueError:
        raise SecurityError(
            f"Access denied: path '{rel_path}' escapes {scope} boundary for seat '{clean_seat}'."
        )

    if ".git" in target.parts:
        raise SecurityError(
            f"Access denied: path '{rel_path}' targets protected .git internals."
        )

    return target


def compute_file_sha256(path: Path) -> str:
    """Compute sha256 hex digest of a file. Returns empty string if file does not exist."""
    if not path.is_file():
        return ""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def compute_text_sha256(text: str) -> str:
    """Compute sha256 hex digest of a string."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Tool Definitions & Schemas (Concise vs Detailed + Examples)
# ---------------------------------------------------------------------------

TOOL_EXAMPLES: Dict[str, List[Dict[str, Any]]] = {
    "think": [
        {
            "description": "Internal hypothesis & strategy analysis",
            "arguments": {
                "content": "Seat 2's proposed algorithm has an O(n^2) bottleneck. I will test a vectorized NumPy solution in /workspace/private before answering."
            },
        },
        {
            "description": "Formulating z3 verification query",
            "arguments": {
                "content": "Checking condition 3 of the lemma. If I find a counterexample in my private scratchpad, I will share the diff on the board."
            },
        },
    ],
    "post_board": [
        {
            "description": "Broadcast public proposal to whole council",
            "arguments": {
                "message": "I have drafted the game loop in /shared/game_engine.py. Please review the collision logic.",
                "mentions": [],
            },
        },
        {
            "description": "Directed public question waking only seat_2 immediately",
            "arguments": {
                "message": "@seat_2 Can you execute the benchmark suite against the revised commit?",
                "mentions": ["seat_2"],
            },
        },
        {
            "description": "Explicit call to the entire council",
            "arguments": {
                "message": "@all Critical edge case identified in test #4; please verify line 88 of parser.py.",
                "mentions": ["@all"],
            },
        },
    ],
    "whisper": [
        {
            "description": "Private tactical message to one peer",
            "arguments": {
                "to_seats": ["seat_2"],
                "message": "I suspect seat_3 is attempting a bluff in round 2. Want to coordinate our next bid?",
            },
        },
        {
            "description": "Private sharing of confidential test results to two peers",
            "arguments": {
                "to_seats": ["seat_1", "seat_4"],
                "message": "Private simulation completed. Results saved to /private/seat_3/sim_res.csv. Let's align before posting publicly.",
            },
        },
    ],
    "pass_turn": [
        {
            "description": "Voluntary silence awaiting peer action",
            "arguments": {
                "reason": "Awaiting test suite execution results from seat_2."
            },
        },
        {
            "description": "Concurrence with existing board consensus",
            "arguments": {
                "reason": "Agreed with current state; no counter-arguments or new tools needed this turn."
            },
        },
    ],
    "list_files": [
        {
            "description": "Inspect root of shared workspace",
            "arguments": {
                "scope": "shared",
                "path": ".",
            },
        },
        {
            "description": "Inspect private scratchpad directory",
            "arguments": {
                "scope": "private",
                "path": "scripts",
            },
        },
    ],
    "read_file": [
        {
            "description": "Read first 50 lines of shared HTML entrypoint",
            "arguments": {
                "scope": "shared",
                "path": "web/index.html",
                "start_line": 1,
                "end_line": 50,
            },
        },
        {
            "description": "Inspect private notes slice",
            "arguments": {
                "scope": "private",
                "path": "notes.md",
                "start_line": 10,
                "end_line": 30,
            },
        },
    ],
    "write_file": [
        {
            "description": "Create or replace shared file with conflict protection",
            "arguments": {
                "scope": "shared",
                "path": "README.md",
                "content": "# Council Workspace\nCo-created game and research repository.",
                "base_sha256": "",
            },
        },
        {
            "description": "Write private solver script",
            "arguments": {
                "scope": "private",
                "path": "solver.py",
                "content": "import numpy as np\ndef solve(): return np.eye(3)",
                "base_sha256": "",
            },
        },
    ],
    "patch_file": [
        {
            "description": "Safely update a configuration constant",
            "arguments": {
                "scope": "shared",
                "path": "config.py",
                "search": "DEBUG = True",
                "replace": "DEBUG = False",
                "base_sha256": "4a8f9b2c...",
            },
        },
        {
            "description": "Fix bug in shared script",
            "arguments": {
                "scope": "shared",
                "path": "main.py",
                "search": "port = 8000",
                "replace": "port = 8080",
                "base_sha256": "",
            },
        },
    ],
    "git_inspect": [
        {
            "description": "Inspect recent 5 commits with file change stats",
            "arguments": {
                "action": "log",
                "target": "-n 5 --stat",
            },
        },
        {
            "description": "Inspect diff of last commit",
            "arguments": {
                "action": "diff",
                "target": "HEAD~1",
            },
        },
        {
            "description": "Check who edited specific lines in shared script",
            "arguments": {
                "action": "blame",
                "target": "game_engine.py",
            },
        },
    ],
    "run_command": [
        {
            "description": "Run analytical Python computation in isolated sandbox",
            "arguments": {
                "cmd": "python3 -c 'import sympy; print(sympy.prime(100))'",
                "cwd_scope": "shared",
                "timeout_sec": 15,
            },
        },
        {
            "description": "Run test suite inside shared workspace",
            "arguments": {
                "cmd": "pytest tests/ -v",
                "cwd_scope": "shared",
                "timeout_sec": 30,
            },
        },
        {
            "description": "Run private script with bridge SDK",
            "arguments": {
                "cmd": "python3 /workspace/private/fetch_data.py",
                "cwd_scope": "private",
                "timeout_sec": 20,
            },
        },
    ],
    "inspect_image": [
        {
            "description": "Inspect generated candlestick or performance chart",
            "arguments": {
                "path": "/workspace/shared/chart.png",
                "detail": "high",
            },
        },
        {
            "description": "Inspect snapshot of HTML5 game canvas",
            "arguments": {
                "path": "/workspace/private/game_frame_12.png",
                "detail": "auto",
            },
        },
    ],
    "discover_tools": [
        {
            "description": "Search available external bridge modules and tools",
            "arguments": {
                "query": "search",
            },
        },
        {
            "description": "Discover council-authored tools in /shared/tools/",
            "arguments": {
                "query": "calculator",
            },
        },
        {
            "description": "List all registered MCP stubs and bridge tools",
            "arguments": {
                "query": "",
            },
        },
    ],
    "signal_coordinator": [
        {
            "description": "Publish a non-blocking milestone checkpoint (Git tag + Milestone Card) without pausing or closing the council",
            "arguments": {
                "signal_type": "MILESTONE_READY",
                "label": "v0.4-playable",
                "summary": "Core multiplayer game loop and unit test suite completed. All invariants verified.",
                "artifact_paths": ["/workspace/shared/game.py", "/workspace/shared/test_suite.py"],
            },
        },
        {
            "description": "Flag deliverables as ready for Observer review in mission mode (non-blocking; no closing vote)",
            "arguments": {
                "signal_type": "READY_FOR_REVIEW",
                "label": "final-rc1",
                "summary": "All acceptance checks verified in headless + live browser passes. Ready whenever Observer wants to review.",
                "artifact_paths": ["/workspace/shared/web/index.html"],
            },
        },
        {
            "description": "Petition the Coordinator for human intervention or external access without blocking the council",
            "arguments": {
                "signal_type": "REQUEST_ASSISTANCE",
                "summary": "Need specialty Python package installed or additional background context on user preferences.",
                "artifact_paths": [],
            },
        },
    ],
}


def _raw_tool_definitions() -> List[Dict[str, Any]]:
    """Return the raw definitions of the Tier 1 Core Kernel primitives."""
    return [
        {
            "name": "think",
            "concise_description": "Record internal private thought visible strictly to yourself and the Observer.",
            "detailed_description": "Appends an internal monologue (visibility='PRIVATE'). Visible strictly to this seat and the human Observer. Native model reasoning traces and private strategic deductions belong here.",
            "parameters": {
                "type": "object",
                "properties": {
                    "content": {
                        "type": "string",
                        "description": "Internal reasoning, hypothesis, or deduction string.",
                    }
                },
                "required": ["content"],
            },
        },
        {
            "name": "post_board",
            "concise_description": "Post public message to the council board. Tag @observer/@coordinator for 0-peer-wake upward reports.",
            "detailed_description": "Broadcasts a public message to the shared council board. Empty mentions or '@all' wakes the entire council. Populated mentions (e.g. ['seat_2']) wakes only the targeted seats. Tag '@observer' or '@coordinator' (without peer seats or '@all') to address the human/coordinator cleanly without waking any council members.",
            "parameters": {
                "type": "object",
                "properties": {
                    "message": {
                        "type": "string",
                        "description": "Public markdown message to post. Keep posts concise with decisions, SHAs, and repro commands; put verbose logs in files.",
                    },
                    "mentions": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of seat IDs (e.g. ['seat_2']), '@observer'/'@coordinator' (wakes 0 peers), or '@all'. Empty untargeted posts wake all peers.",
                        "default": [],
                    },
                },
                "required": ["message"],
            },
        },
        {
            "name": "whisper",
            "concise_description": "Send private message visible strictly to sender, specified recipients, and Observer.",
            "detailed_description": "Sends a private DM visible strictly to you, the listed recipient seats, and the human Observer. Wakes only the recipient seats. All other council members are completely blind to this communication.",
            "parameters": {
                "type": "object",
                "properties": {
                    "to_seats": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "List of recipient seat IDs (e.g. ['seat_2', 'seat_3']).",
                    },
                    "message": {
                        "type": "string",
                        "description": "Private markdown message content.",
                    },
                },
                "required": ["to_seats", "message"],
            },
        },
        {
            "name": "pass_turn",
            "concise_description": "Conclude turn voluntarily and enter Zero-Token Parked state.",
            "detailed_description": "Ends the seat's turn silently and transitions it to Zero-Token Parked status. Consumes zero tokens and zero compute until a relevant board post, whisper, or user DM wakes it.",
            "parameters": {
                "type": "object",
                "properties": {
                    "reason": {
                        "type": "string",
                        "description": "Optional concise rationale for passing the turn.",
                        "default": "",
                    }
                },
                "required": [],
            },
        },
        {
            "name": "list_files",
            "concise_description": "List files, sizes, line counts, and hashes in shared or private workspace.",
            "detailed_description": "Lists directory trees in either 'shared' (/workspace/shared) or 'private' (/workspace/private) workspace. Returns file sizes, line counts, and sha256 checksums without dumping full contents.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "description": "Workspace scope: 'shared' for co-created files, 'private' for your private scratchpad.",
                    },
                    "path": {
                        "type": "string",
                        "description": "Relative directory path (defaults to '.').",
                        "default": ".",
                    },
                },
                "required": ["scope"],
            },
        },
        {
            "name": "read_file",
            "concise_description": "Read line slice and sha256 hash of a file in shared or private workspace.",
            "detailed_description": "Reads targeted line slices (start_line to end_line) of a file in 'shared' or 'private' workspace. Returns line-numbered content, total line count, and the exact sha256 checksum.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "description": "Workspace scope ('shared' or 'private').",
                    },
                    "path": {
                        "type": "string",
                        "description": "Relative path to the file.",
                    },
                    "start_line": {
                        "type": "integer",
                        "description": "1-based starting line number (default: 1).",
                        "default": 1,
                    },
                    "end_line": {
                        "type": "integer",
                        "description": "1-based ending line number (default: 200).",
                        "default": 200,
                    },
                },
                "required": ["scope", "path"],
            },
        },
        {
            "name": "write_file",
            "concise_description": "Write or overwrite file with optimistic base_sha256 conflict detection.",
            "detailed_description": "Writes full content to a file in 'shared' or 'private' workspace. In 'shared', every write automatically creates a Git commit tagged with your seat_id. If base_sha256 is supplied and does not match the on-disk hash, write fails with a CONFLICT diff payload.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "description": "Workspace scope ('shared' or 'private').",
                    },
                    "path": {
                        "type": "string",
                        "description": "Relative path to the file to create or overwrite.",
                    },
                    "content": {
                        "type": "string",
                        "description": "Full file content string.",
                    },
                    "base_sha256": {
                        "type": "string",
                        "description": "Expected sha256 of existing file for optimistic concurrency control. Required when overwriting an existing file unless force=true; pass empty string for new files.",
                        "default": "",
                    },
                    "force": {
                        "type": "boolean",
                        "description": "Set true to overwrite an existing file without matching base_sha256.",
                        "default": False,
                    },
                    "append": {
                        "type": "boolean",
                        "description": "Set true to safely lock and append content to the end of an existing (or new) shared/private ledger without conflicting against concurrent appends.",
                        "default": False,
                    },
                },
                "required": ["scope", "path", "content"],
            },
        },
        {
            "name": "patch_file",
            "concise_description": "Apply search-and-replace patch with optimistic base_sha256 conflict protection.",
            "detailed_description": "Applies an exact search-and-replace patch to an existing file in 'shared' or 'private' workspace. Auto-commits to Git in shared space. Returns live diff on base_sha256 conflict.",
            "parameters": {
                "type": "object",
                "properties": {
                    "scope": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "description": "Workspace scope ('shared' or 'private').",
                    },
                    "path": {
                        "type": "string",
                        "description": "Relative path to the file to patch.",
                    },
                    "search": {
                        "type": "string",
                        "description": "Exact text block to find and replace.",
                    },
                    "replace": {
                        "type": "string",
                        "description": "Replacement text block.",
                    },
                    "base_sha256": {
                        "type": "string",
                        "description": "Expected sha256 before patching.",
                        "default": "",
                    },
                },
                "required": ["scope", "path", "search", "replace"],
            },
        },
        {
            "name": "git_inspect",
            "concise_description": "Inspect Git history, diffs, blame, status, or worktrees on /shared/.",
            "detailed_description": "Runs Git inspections on the shared repository: 'log', 'diff', 'blame', 'show', 'status', 'head', or 'worktree' ('create'/'list'/'diff'/'merge'/'remove'). Enables seats to audit changes, verify authorship, and detect tampering.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["log", "diff", "blame", "show", "status", "head", "worktree"],
                        "description": "Git operation to perform.",
                    },
                    "target": {
                        "type": "string",
                        "description": "Arguments for the git action (e.g. file path for blame, commit SHA or range for diff, flags for log, or 'create <branch>' for worktree).",
                        "default": "",
                    },
                    "max_count": {
                        "type": "integer",
                        "description": "Maximum commit entries for 'log' (default: 20).",
                    },
                    "file_path": {
                        "type": "string",
                        "description": "Optional file path filter for log/diff/show.",
                    },
                    "commit_b": {
                        "type": "string",
                        "description": "Optional second commit SHA for 'diff'.",
                    },
                    "start_line": {
                        "type": "integer",
                        "description": "Optional 1-based start line for 'blame'.",
                    },
                    "end_line": {
                        "type": "integer",
                        "description": "Optional 1-based end line for 'blame'.",
                    },
                    "subaction": {
                        "type": "string",
                        "description": "Optional worktree subaction ('create', 'list', 'diff', 'merge', 'remove').",
                    },
                    "branch": {
                        "type": "string",
                        "description": "Optional branch name for 'worktree'.",
                    },
                },
                "required": ["action"],
            },
        },
        {
            "name": "run_command",
            "concise_description": "Execute command in ephemeral sandbox with pre-baked libraries and bridge SDK.",
            "detailed_description": "Executes shell, Python, or Node scripts inside this seat's ephemeral Linux sandbox (bwrap + systemd-run or fallback runner). Has pre-installed math, science, finance, vision, and document libraries, plus council_bridge SDK. Large output (>140 lines) automatically spills to /private/<seat_id>/.logs/cmd_<seq_id>.log with head/tail summary.",
            "parameters": {
                "type": "object",
                "properties": {
                    "cmd": {
                        "type": "string",
                        "description": "Shell command line to execute.",
                    },
                    "cwd_scope": {
                        "type": "string",
                        "enum": ["shared", "private"],
                        "description": "Working directory scope ('shared' or 'private'). Defaults to 'shared'.",
                        "default": "shared",
                    },
                    "timeout_sec": {
                        "type": "integer",
                        "description": "Maximum execution duration in seconds (default: 15, max: 60).",
                        "default": 15,
                    },
                    "exclusive_perf": {
                        "type": "boolean",
                        "description": "Acquire an exclusive host barrier pausing concurrent sandboxes during timing/perf benchmarks (default: false).",
                        "default": False,
                    },
                },
                "required": ["cmd"],
            },
        },
        {
            "name": "inspect_image",
            "concise_description": "Inspect local image file (chart, game frame, diagram) in vision context.",
            "detailed_description": "Loads a local PNG, JPEG, WebP, or GIF image from the workspace and injects it directly into this seat's multimodal vision context. Essential for game state verification, chart inspection, and Agentic Vision workflows.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Relative or workspace-scoped path to the image file.",
                    },
                    "detail": {
                        "type": "string",
                        "enum": ["auto", "low", "high"],
                        "description": "Vision detail resolution level.",
                        "default": "auto",
                    },
                },
                "required": ["path"],
            },
        },
        {
            "name": "discover_tools",
            "concise_description": "Search available bridge capabilities, MCP stubs, and council-authored tools.",
            "detailed_description": "Discovers active capabilities across the 3 tiers: Host Bridge modules (search, fetch, papers, browser, market, preview), dynamic MCP servers compiled in .bridge_stubs/, and emergent council tools registered in /shared/tools/index.json.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Keyword search filter (leave empty to list all).",
                        "default": "",
                    }
                },
                "required": [],
            },
        },
        {
            "name": "signal_coordinator",
            "concise_description": "Signal the Control-Plane Coordinator (non-blocking): MILESTONE_READY, READY_FOR_REVIEW, or REQUEST_ASSISTANCE.",
            "detailed_description": "Non-blocking checkpoint and assistance primitive (no closing votes). Calling signal_type='MILESTONE_READY' creates a Git milestone tag and Milestone Card without pausing or closing the council (works in all modes). Calling signal_type='READY_FOR_REVIEW' signals the Observer in mission mode that deliverables are ready for review (still non-blocking; peers simply park naturally when done). Calling signal_type='REQUEST_ASSISTANCE' logs a non-blocking petition for Coordinator help.",
            "parameters": {
                "type": "object",
                "properties": {
                    "signal_type": {
                        "type": "string",
                        "enum": ["MILESTONE_READY", "READY_FOR_REVIEW", "REQUEST_ASSISTANCE"],
                        "description": "Signal type: MILESTONE_READY (Git tag + Milestone Card, keeps room open), READY_FOR_REVIEW (non-blocking review request in mission mode), or REQUEST_ASSISTANCE (petition Coordinator).",
                    },
                    "label": {
                        "type": "string",
                        "description": "Optional short milestone label (e.g. 'v0.4-playable', 'daily-memo-2026-12-21') used for Git tagging.",
                    },
                    "summary": {
                        "type": "string",
                        "description": "Concise summary of the milestone, review readiness, or assistance request.",
                    },
                    "artifact_paths": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of deliverable or relevant file paths in /workspace/shared/.",
                        "default": [],
                    },
                },
                "required": ["signal_type", "summary"],
            },
        },
    ]


def get_tool_schemas(
    format: Literal["concise", "detailed"] = "detailed",
    include_examples: bool = True,
) -> List[Dict[str, Any]]:
    """Return tool schemas in standard OpenAI/Anthropic function calling format.
    
    Supports concise vs detailed format toggle to optimize prompt caching.
    """
    raw_defs = _raw_tool_definitions()
    schemas = []

    for d in raw_defs:
        name = d["name"]
        description = d["detailed_description"] if format == "detailed" else d["concise_description"]

        if format == "detailed" and include_examples and name in TOOL_EXAMPLES:
            examples_text = "\n\nExamples:\n" + "\n".join(
                f"- {ex['description']}: {name}({', '.join(f'{k}={json.dumps(v)}' for k, v in ex['arguments'].items())})"
                for ex in TOOL_EXAMPLES[name]
            )
            description = f"{description}{examples_text}"

        schema = {
            "type": "function",
            "function": {
                "name": name,
                "description": description,
                "parameters": d["parameters"],
            },
        }
        schemas.append(schema)

    return schemas


# ---------------------------------------------------------------------------
# Actionable Error Payloads
# ---------------------------------------------------------------------------

def make_error_payload(
    code: str,
    message: str,
    hint: Optional[str] = None,
    **extra: Any,
) -> Dict[str, Any]:
    """Construct a clean, actionable error payload."""
    payload: Dict[str, Any] = {
        "status": "error",
        "code": code,
        "message": message,
    }
    if hint:
        payload["hint"] = hint
    payload.update(extra)
    return payload


# ---------------------------------------------------------------------------
# Tool Execution Logic & Primitives
# ---------------------------------------------------------------------------

def execute_list_files(
    workspace_dir: Path,
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str = ".",
) -> Dict[str, Any]:
    """Execute list_files: computes sizes, line counts, and sha256 hashes."""
    try:
        target_dir = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    if not target_dir.exists():
        return make_error_payload("NOT_FOUND", f"Directory '{rel_path}' does not exist in {scope}.", scope=scope, path=rel_path)
    if not target_dir.is_dir():
        return make_error_payload("NOT_A_DIRECTORY", f"Path '{rel_path}' is a file, not a directory.", scope=scope, path=rel_path)

    entries = []
    skip_dirs = {".git", "__pycache__", "node_modules", ".venv", "venv", ".pytest_cache", ".mypy_cache", "dist", "build"}
    walk_items: List[Tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(target_dir):
        dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
        for fname in sorted(filenames):
            fpath = Path(dirpath) / fname
            walk_items.append((fpath.relative_to(target_dir).as_posix(), fpath))

    walk_items.sort(key=lambda pair: pair[0])
    for rel_to_target, item in walk_items:
        try:
            size_bytes = item.stat().st_size
        except OSError:
            continue
        line_count = 0
        is_text = False
        if size_bytes <= 2_000_000:
            try:
                with open(item, "r", encoding="utf-8", errors="ignore") as f:
                    for _ in f:
                        line_count += 1
                is_text = True
            except Exception:
                pass

        sha = compute_file_sha256(item)
        entry = {
            "path": rel_to_target,
            "size_bytes": size_bytes,
            "sha256": sha[:12] + "..." if sha else "",
            "full_sha256": sha,
        }
        if is_text:
            entry["lines"] = line_count
        entries.append(entry)

    return {
        "status": "success",
        "scope": scope,
        "base_path": rel_path,
        "file_count": len(entries),
        "files": entries,
    }


def execute_read_file(
    workspace_dir: Path,
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str,
    start_line: int = 1,
    end_line: int = 200,
) -> Dict[str, Any]:
    """Execute read_file: targeted line slice + sha256 checksum."""
    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    if not target_file.exists():
        return make_error_payload(
            "NOT_FOUND",
            f"File '{rel_path}' does not exist in {scope} workspace.",
            hint=f"Call list_files(scope='{scope}') to check directory contents.",
            scope=scope,
            path=rel_path,
        )
    if target_file.is_dir():
        return make_error_payload(
            "IS_A_DIRECTORY",
            f"Path '{rel_path}' is a directory. Use list_files to inspect directory contents.",
            scope=scope,
            path=rel_path,
        )

    file_sha256 = compute_file_sha256(target_file)

    try:
        with open(target_file, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()
    except Exception as e:
        return make_error_payload("READ_ERROR", f"Failed to read file: {e}", scope=scope, path=rel_path)

    try:
        s_line = int(start_line) if start_line is not None else 1
    except (TypeError, ValueError):
        s_line = 1
    try:
        e_line = int(end_line) if end_line is not None else 200
    except (TypeError, ValueError):
        e_line = 200

    total_lines = len(all_lines)
    start_idx = max(0, s_line - 1)
    end_idx = min(total_lines, max(start_idx, e_line))
    slice_lines = all_lines[start_idx:end_idx]

    formatted_lines = [
        f"{start_idx + idx + 1:4d} | {line.rstrip()}"
        for idx, line in enumerate(slice_lines)
    ]

    return {
        "status": "success",
        "scope": scope,
        "path": rel_path,
        "sha256": file_sha256,
        "start_line": start_idx + 1 if total_lines > 0 else 1,
        "end_line": end_idx,
        "total_lines": total_lines,
        "content": "\n".join(formatted_lines),
    }


def _auto_commit_shared_with_error(
    git_ledger: Optional[Any],
    workspace_dir: Path,
    target_file: Path,
    seat_id: str,
    op_name: str,
    rel_path: str,
    seq_id: int = 0,
) -> Tuple[Optional[str], Optional[str]]:
    """Perform silent Git auto-commit on /shared/ edits, returning (commit_sha, error_str)."""
    if git_ledger is None:
        return None, None
    shared_dir = (workspace_dir / "shared").resolve()
    try:
        git_rel = target_file.resolve().relative_to(shared_dir).as_posix()
    except ValueError:
        git_rel = rel_path

    try:
        if hasattr(git_ledger, "auto_commit"):
            sha = git_ledger.auto_commit(
                seat_id=seat_id,
                message=f"{op_name}({git_rel}) by {seat_id}",
                files=[git_rel],
            )
            return sha, None
        if hasattr(git_ledger, "commit_shared_edit"):
            sha = git_ledger.commit_shared_edit(
                seat_id=seat_id,
                file_path=git_rel,
                commit_msg=f"{op_name}({git_rel}) by {seat_id}",
                seq_id=seq_id,
            )
            return sha, None
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"
        logger.warning("Git auto-commit failed for %s (%s): %s", git_rel, op_name, err_msg)
        return None, err_msg
    return None, None


def _auto_commit_shared(
    git_ledger: Optional[Any],
    workspace_dir: Path,
    target_file: Path,
    seat_id: str,
    op_name: str,
    rel_path: str,
    seq_id: int = 0,
) -> Optional[str]:
    """Perform silent Git auto-commit on /shared/ edits when git_ledger is configured."""
    sha, _err = _auto_commit_shared_with_error(
        git_ledger, workspace_dir, target_file, seat_id, op_name, rel_path, seq_id
    )
    return sha


def _check_verification_freeze(
    workspace_dir: Path,
    seat_id: str,
    scope: str,
    rel_path: str,
) -> Optional[Dict[str, Any]]:
    """Return a FROZEN error payload if /shared/ writes are frozen for this seat/path."""
    if scope != "shared":
        return None
    freeze_file = Path(workspace_dir) / ".verification_freeze.json"
    if not freeze_file.is_file():
        return None
    try:
        data = json.loads(freeze_file.read_text(encoding="utf-8"))
    except OSError:
        return None
    except json.JSONDecodeError as exc:
        logger.warning("Corrupt .verification_freeze.json at %s; failing closed: %s", freeze_file, exc)
        return make_error_payload(
            "FROZEN",
            "Write blocked because .verification_freeze.json is unreadable/corrupt; ask Observer to reset verification_freeze.",
            scope=scope,
            path=rel_path,
        )
    if not isinstance(data, dict) or not data.get("enabled"):
        return None

    clean_seat = str(seat_id or "").strip().lstrip("@")
    allowed_seats = {str(s).strip().lstrip("@") for s in (data.get("allowed_seats") or []) if str(s).strip()}
    if clean_seat in allowed_seats:
        return None

    norm_rel = posixpath.normpath(str(rel_path or "").strip().lstrip("/")).removeprefix("./")
    if norm_rel.startswith("shared/"):
        norm_rel = norm_rel[len("shared/"):]
    allowed_paths = [str(p).strip().lstrip("/") for p in (data.get("allowed_paths") or []) if str(p).strip()]
    for pattern in allowed_paths:
        pat = pattern[len("shared/"):] if pattern.startswith("shared/") else pattern
        pat = posixpath.normpath(pat).removeprefix("./")
        if (
            norm_rel == pat
            or norm_rel.startswith(pat.rstrip("/") + "/")
            or (pat.endswith("*") and norm_rel.startswith(pat[:-1]))
            or fnmatch.fnmatch(norm_rel, pat)
        ):
            return None

    reason = str(data.get("reason") or "Verification freeze is active on /shared/.").strip()
    return make_error_payload(
        "FROZEN",
        f"Write blocked by active verification freeze on '/shared/{norm_rel}': {reason}",
        hint="Wait until verification_freeze is lifted, write to allowed verification logs/private workspace, or petition via signal_coordinator('REQUEST_ASSISTANCE').",
        scope=scope,
        path=rel_path,
    )


def execute_write_file(
    workspace_dir: Path,
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str,
    content: str,
    base_sha256: str = "",
    git_ledger: Optional[Any] = None,
    seq_id: int = 0,
    force: bool = False,
    append: bool = False,
) -> Dict[str, Any]:
    """Execute write_file with per-path lock, optional append mode, and optimistic base_sha256 OCC."""
    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    freeze_err = _check_verification_freeze(workspace_dir, seat_id, scope, rel_path)
    if freeze_err is not None:
        return freeze_err

    expected_sha = (base_sha256 or "").strip()

    with _get_path_lock(target_file):
        if target_file.is_dir():
            return make_error_payload(
                "IS_A_DIRECTORY",
                f"Path '{rel_path}' is a directory, not a file.",
                scope=scope,
                path=rel_path,
            )

        file_exists = target_file.exists()
        existing_sha = compute_file_sha256(target_file) if file_exists else ""

        if append:
            target_file.parent.mkdir(parents=True, exist_ok=True)
            prefix_nl = ""
            if file_exists and not content.startswith("\n"):
                try:
                    if target_file.stat().st_size > 0:
                        with open(target_file, "rb") as rf:
                            rf.seek(-1, os.SEEK_END)
                            if rf.read(1) != b"\n":
                                prefix_nl = "\n"
                except OSError:
                    pass
            to_append = f"{prefix_nl}{content}"
            with open(target_file, "a", encoding="utf-8") as f:
                f.write(to_append)

            new_sha256 = compute_file_sha256(target_file)
            git_commit_sha, git_commit_err = (
                _auto_commit_shared_with_error(git_ledger, workspace_dir, target_file, seat_id, "write_file(append)", rel_path, seq_id)
                if scope == "shared"
                else (None, None)
            )
            res_payload: Dict[str, Any] = {
                "status": "success",
                "scope": scope,
                "path": rel_path,
                "sha256": new_sha256,
                "appended": True,
                "bytes_written": len(to_append.encode("utf-8")),
                "git_commit_sha": git_commit_sha,
            }
            if git_commit_err:
                res_payload["git_commit_error"] = git_commit_err
            return res_payload

        # Optimistic concurrency control:
        # - If file exists and not forced, base_sha256 MUST match existing_sha (even if omitted/"")
        # - If file does not exist and non-empty base_sha256 was provided, conflict!
        conflict = False
        if file_exists and not force:
            conflict = not _sha256_matches(expected_sha, existing_sha)
        elif expected_sha and not _sha256_matches(expected_sha, existing_sha):
            conflict = True

        if conflict:
            current_content = target_file.read_text(encoding="utf-8", errors="replace") if target_file.is_file() else ""
            diff = "\n".join(difflib.unified_diff(
                current_content.splitlines(),
                content.splitlines(),
                fromfile=f"current_{rel_path}",
                tofile=f"attempted_{rel_path}",
                lineterm="",
            ))
            hint = (
                "File already exists on disk. Inspect it via read_file and pass its sha256 as base_sha256 (or pass force=true to overwrite)."
                if file_exists and not expected_sha
                else "Inspect current file contents via read_file before retrying."
            )
            return make_error_payload(
                "CONFLICT",
                f"File '{rel_path}' was modified or already exists since base_sha256 was observed.",
                hint=hint,
                expected_sha256=expected_sha,
                actual_sha256=existing_sha,
                diff=diff,
                path=rel_path,
                scope=scope,
            )

        target_file.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(target_file.parent), prefix=f".{target_file.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(content)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, target_file)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

        new_sha256 = compute_file_sha256(target_file)
        git_commit_sha, git_commit_err = (
            _auto_commit_shared_with_error(git_ledger, workspace_dir, target_file, seat_id, "write_file", rel_path, seq_id)
            if scope == "shared"
            else (None, None)
        )

    res_payload = {
        "status": "success",
        "scope": scope,
        "path": rel_path,
        "sha256": new_sha256,
        "bytes_written": len(content.encode("utf-8")),
        "git_commit_sha": git_commit_sha,
    }
    if git_commit_err:
        res_payload["git_commit_error"] = git_commit_err
    return res_payload


def execute_patch_file(
    workspace_dir: Path,
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str,
    search: str,
    replace: str,
    base_sha256: str = "",
    git_ledger: Optional[Any] = None,
    seq_id: int = 0,
) -> Dict[str, Any]:
    """Execute patch_file with per-path lock, search-and-replace, and conflict detection."""
    if not search:
        return make_error_payload(
            "INVALID_ARGUMENT",
            "Parameter 'search' must be a non-empty string.",
            scope=scope,
            path=rel_path,
        )

    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    freeze_err = _check_verification_freeze(workspace_dir, seat_id, scope, rel_path)
    if freeze_err is not None:
        return freeze_err

    expected_sha = (base_sha256 or "").strip()
    occ_warning: Optional[str] = None
    if not expected_sha:
        occ_warning = (
            "base_sha256 was omitted; pass the file's sha256 from read_file for optimistic concurrency protection."
        )

    with _get_path_lock(target_file):
        if not target_file.exists():
            return make_error_payload("NOT_FOUND", f"File '{rel_path}' does not exist in {scope}.", scope=scope, path=rel_path)
        if target_file.is_dir():
            return make_error_payload("IS_A_DIRECTORY", f"Path '{rel_path}' is a directory, not a file.", scope=scope, path=rel_path)

        current_sha256 = compute_file_sha256(target_file)
        with open(target_file, "r", encoding="utf-8", errors="replace", newline="") as f:
            current_content = f.read()

        # Conflict check
        if expected_sha and not _sha256_matches(expected_sha, current_sha256):
            preview_diff = "\n".join(difflib.unified_diff(
                current_content.splitlines(),
                (current_content.replace(search, replace, 1) if search in current_content else current_content).splitlines(),
                fromfile=f"current_{rel_path}",
                tofile=f"attempted_patch_{rel_path}",
                lineterm="",
            ))
            return make_error_payload(
                "CONFLICT",
                f"File '{rel_path}' hash mismatch. Expected {expected_sha}, found {current_sha256}.",
                hint="Read the file to observe latest modifications before reapplying patch.",
                expected_sha256=expected_sha,
                actual_sha256=current_sha256,
                diff=preview_diff,
                path=rel_path,
                scope=scope,
            )

        if search not in current_content:
            first_line_hint = ""
            first_nonempty = next((ln.strip() for ln in search.splitlines() if ln.strip()), "")
            if first_nonempty:
                for idx, cur_ln in enumerate(current_content.splitlines(), start=1):
                    if first_nonempty in cur_ln:
                        first_line_hint = f" Closest match for first line found at line {idx}."
                        break
            return make_error_payload(
                "SEARCH_NOT_FOUND",
                f"Target search block was not found in '{rel_path}'.",
                hint=f"Ensure whitespace, indentation, and line breaks match the file content exactly.{first_line_hint}",
                actual_sha256=current_sha256,
                path=rel_path,
                scope=scope,
            )

        # Count occurrences
        occurrences = current_content.count(search)
        new_content = current_content.replace(search, replace, 1)

        diff = "\n".join(difflib.unified_diff(
            current_content.splitlines(),
            new_content.splitlines(),
            fromfile=f"before_{rel_path}",
            tofile=f"after_{rel_path}",
            lineterm="",
        ))

        with open(target_file, "w", encoding="utf-8", newline="") as f:
            f.write(new_content)

        new_sha256 = compute_file_sha256(target_file)
        git_commit_sha, git_commit_err = (
            _auto_commit_shared_with_error(git_ledger, workspace_dir, target_file, seat_id, "patch_file", rel_path, seq_id)
            if scope == "shared"
            else (None, None)
        )

    res_payload: Dict[str, Any] = {
        "status": "success",
        "scope": scope,
        "path": rel_path,
        "sha256": new_sha256,
        "occurrences_matched": occurrences,
        "diff": diff,
        "git_commit_sha": git_commit_sha,
    }
    if occurrences > 1:
        res_payload["ambiguous_match"] = True
        res_payload["warning"] = f"Search block matched {occurrences} locations; only the first occurrence was replaced."
    if occ_warning:
        if "warning" in res_payload:
            res_payload["warning"] = f"{res_payload['warning']} {occ_warning}"
        else:
            res_payload["warning"] = occ_warning
    if git_commit_err:
        res_payload["git_commit_error"] = git_commit_err
    return res_payload


def _parse_git_inspect_args(
    action: str,
    target: str,
    kwargs: Dict[str, Any],
) -> Tuple[Optional[str], Dict[str, Any]]:
    """Normalize string `target` and structured kwargs for GitLedger.git_inspect."""
    ledger_kwargs: Dict[str, Any] = {}
    for key in ("max_count", "file_path", "commit_b", "start_line", "end_line", "subaction", "branch", "seat_id", "path", "force"):
        if key in kwargs and kwargs[key] is not None:
            ledger_kwargs[key] = kwargs[key]

    raw_target = (target or "").strip()
    tokens: List[str] = []
    if raw_target:
        try:
            tokens = shlex.split(raw_target)
        except ValueError:
            tokens = raw_target.split()

    act = (action or "").lower().strip()
    parsed_target: Optional[str] = raw_target or None

    if act == "log":
        positional: List[str] = []
        i = 0
        while i < len(tokens):
            tok = tokens[i]
            if tok in ("-n", "--max-count") and i + 1 < len(tokens):
                try:
                    ledger_kwargs.setdefault("max_count", int(tokens[i + 1]))
                except ValueError:
                    pass
                i += 2
                continue
            if tok.startswith("-n") and tok[2:].isdigit():
                ledger_kwargs.setdefault("max_count", int(tok[2:]))
                i += 1
                continue
            if tok.startswith("--max-count="):
                try:
                    ledger_kwargs.setdefault("max_count", int(tok.split("=", 1)[1]))
                except ValueError:
                    pass
                i += 1
                continue
            if tok.startswith("-"):
                i += 1
                continue
            positional.append(tok)
            i += 1
        parsed_target = ledger_kwargs.pop("file_path", None) or (positional[0] if positional else None)

    elif act == "diff":
        if "commit_b" not in ledger_kwargs and len(tokens) >= 2:
            parsed_target = tokens[0]
            ledger_kwargs["commit_b"] = tokens[1]
            if len(tokens) >= 3 and "file_path" not in ledger_kwargs:
                ledger_kwargs["file_path"] = tokens[2]

    elif act == "worktree":
        if "subaction" not in ledger_kwargs and tokens:
            ledger_kwargs["subaction"] = tokens[0].lower()
            if len(tokens) >= 2 and "branch" not in ledger_kwargs:
                ledger_kwargs["branch"] = tokens[1]
            parsed_target = ledger_kwargs.get("branch") or ledger_kwargs["subaction"]

    return parsed_target, ledger_kwargs


def execute_git_inspect(
    workspace_dir: Path,
    action: Literal["log", "diff", "blame", "show", "status", "head", "worktree"],
    target: str = "",
    git_ledger: Optional[Any] = None,
    **kwargs: Any,
) -> Dict[str, Any]:
    """Execute git_inspect on /shared/ repository."""
    shared_dir = (workspace_dir / "shared").resolve()
    if not (shared_dir / ".git").exists() and not (workspace_dir / ".git").exists():
        return make_error_payload("GIT_NOT_INITIALIZED", "Shared Git repository is not yet initialized.")

    if git_ledger is not None:
        try:
            if hasattr(git_ledger, "git_inspect"):
                parsed_target, ledger_kwargs = _parse_git_inspect_args(action, target, kwargs)
                res = git_ledger.git_inspect(action=action, target=parsed_target, **ledger_kwargs)
                if isinstance(res, dict):
                    if "status" not in res:
                        return {"status": "success", "action": action, "target": target, **res}
                    return res
                if isinstance(res, list):
                    return {
                        "status": "success",
                        "action": action,
                        "target": target,
                        "count": len(res),
                        "results": res,
                    }
                return {"status": "success", "action": action, "target": target, "result": res}
            elif hasattr(git_ledger, "inspect"):
                return git_ledger.inspect(action=action, target=target)
        except Exception as e:
            return make_error_payload("GIT_ERROR", f"Git inspection failed: {e}", action=action, target=target)

    # Direct fallback via subprocess
    git_cwd = shared_dir if (shared_dir / ".git").exists() else workspace_dir
    try:
        target_args = shlex.split(target) if target else []
    except ValueError:
        target_args = target.split() if target else []

    cmd = ["git"]
    if action == "log":
        cmd.extend(["log"])
        if target_args:
            cmd.extend(target_args)
        else:
            cmd.extend(["-n", str(int(kwargs.get("max_count", 10))), "--oneline", "--stat"])
    elif action == "diff":
        cmd.extend(["diff"])
        if target_args:
            cmd.extend(target_args)
    elif action == "blame":
        cmd.extend(["blame"])
        if target_args:
            cmd.extend(target_args)
        else:
            return make_error_payload("INVALID_ARGUMENT", "git blame requires a target file.")
    elif action == "show":
        cmd.extend(["show", "--stat", "--patch"])
        if target_args:
            cmd.extend(target_args)
    elif action == "status":
        cmd.extend(["status", "--short"])
    elif action == "head":
        cmd.extend(["rev-parse", "HEAD"])
    elif action == "worktree":
        cmd.extend(["worktree"])
        if target_args:
            cmd.extend(target_args)
        else:
            cmd.append("list")
    else:
        return make_error_payload("INVALID_ACTION", f"Unsupported git action '{action}'.")

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(git_cwd),
            capture_output=True,
            text=True,
            timeout=10,
        )
        return {
            "status": "success" if proc.returncode == 0 else "error",
            "action": action,
            "target": target,
            "stdout": proc.stdout,
            "stderr": proc.stderr,
            "exit_code": proc.returncode,
        }
    except subprocess.TimeoutExpired:
        return make_error_payload("TIMEOUT", "Git command timed out after 10 seconds.", action=action, target=target)
    except Exception as e:
        return make_error_payload("GIT_EXEC_ERROR", str(e))


def _build_fallback_env(
    workspace_dir: Path,
    seat_id: str,
    session_id: Optional[str] = None,
) -> Dict[str, str]:
    """Build clean environment for fallback command execution without sandbox_runner."""
    clean_seat = (seat_id or "").strip().lstrip("@")
    python_path = os.environ.get("PYTHONPATH", "")
    bridge_sdk_path = (Path(__file__).parent.parent / "bridge_sdk").resolve()
    bridge_sdk_parent = bridge_sdk_path.parent
    extra_paths = [
        str(bridge_sdk_parent),
        str(bridge_sdk_path),
        str(Path(workspace_dir) / "bridge_stubs"),
        str(Path(workspace_dir) / "shared" / "tools"),
        str(workspace_dir),
    ]
    combined_python_path = ":".join([p for p in extra_paths if p] + ([python_path] if python_path else []))

    sock_candidate = (Path(workspace_dir) / "run" / f"seat_{clean_seat}.sock").resolve()
    resolved_sock = (
        str(sock_candidate)
        if sock_candidate.exists()
        else os.environ.get("COUNCIL_SOCK", os.environ.get("COUNCIL_IPC_SOCK", ""))
    )

    return {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(resolve_scope_path(workspace_dir, seat_id, "private", ".")),
        "SEAT_ID": clean_seat,
        "SESSION_ID": session_id or Path(workspace_dir).name,
        "TERM": "dumb",
        "PYTHONPATH": combined_python_path,
        "COUNCIL_SOCK": resolved_sock,
        "COUNCIL_IPC_SOCK": resolved_sock,
        "PYTHONUNBUFFERED": "1",
    }


def _format_fallback_output(
    workspace_dir: Path,
    seat_id: str,
    return_code: int,
    full_stdout: str,
    full_stderr: str,
    seq_id: int,
) -> Dict[str, Any]:
    """Format fallback command output and handle 140-line spillover without overwriting logs."""
    combined_output = full_stdout + (("\nSTDERR:\n" + full_stderr) if full_stderr else "")
    output_lines = combined_output.splitlines()

    spill_file = None
    if len(output_lines) > 140:
        private_logs = resolve_scope_path(workspace_dir, seat_id, "private", ".logs")
        log_path = _allocate_log_file(private_logs, seq_id)
        log_path.write_text(combined_output, encoding="utf-8")
        rel_spill = f".logs/{log_path.name}"
        spill_file = rel_spill

        truncated_lines = (
            output_lines[:60]
            + [f"\n... [Truncated {len(output_lines) - 140} lines. Full output saved to {rel_spill} (read via read_file(scope='private', path='{rel_spill}'))] ...\n"]
            + output_lines[-80:]
        )
        displayed_output = "\n".join(truncated_lines)
    else:
        displayed_output = combined_output

    return {
        "status": "success" if return_code == 0 else "error",
        "exit_code": return_code,
        "output": displayed_output,
        "spill_file": spill_file,
        "line_count": len(output_lines),
        "timed_out": False,
    }


def _normalize_runner_result(res: Any) -> Dict[str, Any]:
    if hasattr(res, "to_dict"):
        return res.to_dict()
    if isinstance(res, dict):
        return res
    return {
        "status": getattr(res, "status", "success"),
        "exit_code": getattr(res, "exit_code", 0),
        "output": str(res),
        "spill_file": getattr(res, "spill_file", getattr(res, "spillover_path", None)),
        "line_count": getattr(res, "line_count", getattr(res, "total_lines", 0)),
        "timed_out": getattr(res, "timed_out", False),
    }


def _build_runner_kwargs(
    fn: Any,
    workspace_dir: Path,
    seat_id: str,
    cmd: str,
    cwd_scope: str,
    timeout_sec: int,
    seq_id: int,
    session_id: Optional[str],
    exclusive_perf: bool = False,
) -> Dict[str, Any]:
    run_kwargs: Dict[str, Any] = {
        "seat_id": seat_id,
        "cmd": cmd,
        "cwd_scope": cwd_scope,
        "timeout_sec": timeout_sec,
        "seq_id": seq_id,
    }
    try:
        sig = inspect.signature(fn)
        accepts_kwargs = any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
        if accepts_kwargs or "workspace_dir" in sig.parameters:
            run_kwargs["workspace_dir"] = workspace_dir
        if session_id is not None and (accepts_kwargs or "session_id" in sig.parameters):
            run_kwargs["session_id"] = session_id
        if exclusive_perf and (accepts_kwargs or "exclusive_perf" in sig.parameters):
            run_kwargs["exclusive_perf"] = True
    except (TypeError, ValueError):
        pass
    return run_kwargs


def execute_run_command(
    workspace_dir: Path,
    seat_id: str,
    cmd: str,
    cwd_scope: Literal["shared", "private"] = "shared",
    timeout_sec: int = 15,
    sandbox_runner: Optional[Any] = None,
    seq_id: int = 0,
    session_id: Optional[str] = None,
    exclusive_perf: bool = False,
) -> Dict[str, Any]:
    """Execute command inside ephemeral sandbox runner with 140-line spillover."""
    if not cmd or not str(cmd).strip():
        return make_error_payload("INVALID_ARGUMENT", "Command 'cmd' must be a non-empty string.")

    cwd_scope = cwd_scope or "shared"
    try:
        timeout_sec = min(60, max(1, int(timeout_sec)))
    except (TypeError, ValueError):
        timeout_sec = 15

    if sandbox_runner is not None and hasattr(sandbox_runner, "run"):
        try:
            run_kwargs = _build_runner_kwargs(
                sandbox_runner.run,
                workspace_dir,
                seat_id,
                cmd,
                cwd_scope,
                timeout_sec,
                seq_id,
                session_id,
                exclusive_perf=exclusive_perf,
            )
            res = sandbox_runner.run(**run_kwargs)
            return _normalize_runner_result(res)
        except Exception as e:
            return make_error_payload("SANDBOX_ERROR", f"Sandbox execution failed: {e}")

    # Fallback runner: clean environment execution
    try:
        cwd = resolve_scope_path(workspace_dir, seat_id, cwd_scope, ".")
        clean_env = _build_fallback_env(workspace_dir, seat_id, session_id=session_id)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e))

    proc: Optional[subprocess.Popen[str]] = None
    try:
        proc = subprocess.Popen(
            cmd,
            shell=True,
            cwd=str(cwd),
            env=clean_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        full_stdout, full_stderr = proc.communicate(timeout=timeout_sec)
        return _format_fallback_output(
            workspace_dir, seat_id, proc.returncode, full_stdout, full_stderr, seq_id
        )
    except subprocess.TimeoutExpired:
        if proc is not None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                proc.communicate(timeout=2)
            except Exception:
                pass
        return make_error_payload(
            "TIMEOUT",
            f"Command timed out after {timeout_sec} seconds.",
            cmd=cmd,
            timeout_sec=timeout_sec,
            exit_code=124,
            timed_out=True,
        )
    except Exception as e:
        return make_error_payload("EXECUTION_ERROR", str(e), cmd=cmd)


async def execute_run_command_async(
    workspace_dir: Path,
    seat_id: str,
    cmd: str,
    cwd_scope: Literal["shared", "private"] = "shared",
    timeout_sec: int = 15,
    sandbox_runner: Optional[Any] = None,
    seq_id: int = 0,
    session_id: Optional[str] = None,
    exclusive_perf: bool = False,
) -> Dict[str, Any]:
    """Native async command execution propagating asyncio.CancelledError immediately."""
    if not cmd or not str(cmd).strip():
        return make_error_payload("INVALID_ARGUMENT", "Command 'cmd' must be a non-empty string.")

    cwd_scope = cwd_scope or "shared"
    try:
        timeout_sec = min(60, max(1, int(timeout_sec)))
    except (TypeError, ValueError):
        timeout_sec = 15

    if sandbox_runner is not None and hasattr(sandbox_runner, "execute") and inspect.iscoroutinefunction(sandbox_runner.execute):
        try:
            exec_kwargs = _build_runner_kwargs(
                sandbox_runner.execute,
                workspace_dir,
                seat_id,
                cmd,
                cwd_scope,
                timeout_sec,
                seq_id,
                session_id,
                exclusive_perf=exclusive_perf,
            )
            res = await sandbox_runner.execute(**exec_kwargs)
            return _normalize_runner_result(res)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return make_error_payload("SANDBOX_ERROR", f"Sandbox execution failed: {e}")

    if sandbox_runner is not None and hasattr(sandbox_runner, "run"):
        return await asyncio.to_thread(
            execute_run_command,
            workspace_dir,
            seat_id,
            cmd,
            cwd_scope,
            timeout_sec,
            sandbox_runner,
            seq_id,
            session_id,
            exclusive_perf,
        )

    # Native async fallback runner with process-group kill on timeout or cancellation
    try:
        cwd = resolve_scope_path(workspace_dir, seat_id, cwd_scope, ".")
        clean_env = _build_fallback_env(workspace_dir, seat_id, session_id=session_id)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e))

    proc: Optional[asyncio.subprocess.Process] = None
    try:
        proc = await asyncio.create_subprocess_shell(
            cmd,
            cwd=str(cwd),
            env=clean_env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        stdout_b, stderr_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_sec)
        return _format_fallback_output(
            workspace_dir,
            seat_id,
            proc.returncode if proc.returncode is not None else 0,
            stdout_b.decode("utf-8", errors="replace"),
            stderr_b.decode("utf-8", errors="replace"),
            seq_id,
        )
    except asyncio.TimeoutError:
        if proc is not None and proc.returncode is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except Exception:
                pass
        return make_error_payload(
            "TIMEOUT",
            f"Command timed out after {timeout_sec} seconds.",
            cmd=cmd,
            timeout_sec=timeout_sec,
            exit_code=124,
            timed_out=True,
        )
    except BaseException:
        if proc is not None and proc.returncode is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except Exception:
                pass
        raise


def execute_inspect_image(
    workspace_dir: Path,
    seat_id: str,
    path: str,
    detail: str = "auto",
) -> Dict[str, Any]:
    """Inspect local image file and encode base64/data_url for vision model injection."""
    clean_path = (path or "").strip()
    if not clean_path:
        return make_error_payload("INVALID_ARGUMENT", "Image path must be a non-empty string.")

    if clean_path.startswith(("/workspace/private/", "/private/")) or clean_path in ("/workspace/private", "/private"):
        scope: Literal["shared", "private"] = "private"
        rel_for_resolve = clean_path
    elif clean_path.startswith("private/"):
        scope = "private"
        rel_for_resolve = "/" + clean_path
    elif clean_path.startswith(("/workspace/shared/", "/shared/")) or clean_path in ("/workspace/shared", "/shared"):
        scope = "shared"
        rel_for_resolve = clean_path
    elif clean_path.startswith("shared/"):
        scope = "shared"
        rel_for_resolve = "/" + clean_path
    else:
        scope = "shared"
        rel_for_resolve = clean_path

    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_for_resolve)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e))

    if not target_file.exists():
        return make_error_payload("NOT_FOUND", f"Image file '{path}' not found.", path=path)
    if target_file.is_dir():
        return make_error_payload("IS_A_DIRECTORY", f"Path '{path}' is a directory, not an image file.", path=path)

    ext = target_file.suffix.lower()
    mime_map = {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
        ".gif": "image/gif",
    }
    if ext not in mime_map:
        return make_error_payload(
            "INVALID_IMAGE_FORMAT",
            f"File format '{ext}' is not a supported image. Expected one of: {', '.join(mime_map.keys())}",
            path=path,
        )

    file_size = target_file.stat().st_size
    if file_size <= 0:
        return make_error_payload("EMPTY_IMAGE", f"Image file '{path}' is empty (0 bytes).", path=path)
    if file_size > MAX_VISION_IMAGE_BYTES:
        return make_error_payload(
            "IMAGE_TOO_LARGE",
            f"Image file '{path}' ({file_size} bytes) exceeds {MAX_VISION_IMAGE_BYTES} byte vision limit.",
            path=path,
            size_bytes=file_size,
        )

    raw_bytes = target_file.read_bytes()
    b64_data = base64.b64encode(raw_bytes).decode("ascii")
    mime_type = mime_map[ext]
    data_url = f"data:{mime_type};base64,{b64_data}"

    try:
        ws_root = Path(workspace_dir).resolve()
        rel_display = target_file.resolve().relative_to(ws_root).as_posix()
    except ValueError:
        rel_display = path

    return {
        "status": "success",
        "path": rel_display,
        "scope": scope,
        "format": ext.lstrip("."),
        "mime_type": mime_type,
        "size_bytes": file_size,
        "detail": detail,
        "inject_vision": True,
        "data_url": data_url,
    }


def execute_discover_tools(
    workspace_dir: Path,
    query: str = "",
) -> Dict[str, Any]:
    """Discover available bridge modules, compiled MCP stubs, and council-authored tools."""
    query = query.strip().lower()

    # 1. Tier 1 Core Primitives
    tier1 = [
        {"name": d["name"], "tier": 1, "description": d["concise_description"]}
        for d in _raw_tool_definitions()
    ]

    # 2. Tier 3 Host Bridge capabilities
    bridge_capabilities = [
        {"name": "bridge.search", "tier": 3, "description": "Zero-key live multi-source search (Google News, Wikipedia, DuckDuckGo IA, Hacker News, GitHub, StackOverflow, OpenAlex) plus optional Brave/Tavily/Exa/SearXNG. Usage: `bridge.search.query(q, max_results=5, source='all')`."},
        {"name": "bridge.fetch", "tier": 3, "description": "Firewall-gated HTTP client with host-side Secrets Vault injection (secret_ref): fetch/request(url, method='GET'|'POST'|'PUT'|'PATCH'|'DELETE', headers, params, json, body, secret_ref, render_js, allow_local_preview) and list_secrets() (metadata only; tokens are never exposed to seats)."},
        {"name": "bridge.papers", "tier": 3, "description": "Query arXiv, OpenAlex, Crossref, PubMed, and Semantic Scholar; download verified PDFs directly to /shared/papers/. Usage: `bridge.papers.search(q, source='all')`, `bridge.papers.download(arxiv_id=..., doi=...)`, `bridge.papers.get_metadata(paper_id)`."},
        {"name": "bridge.browser", "tier": 3, "description": "Real Playwright Chromium with isolated per-seat contexts, persistent Observer auth profile, and multi-tab support: navigate, accessibility_tree, get_text, get_console, click, type, scroll, press_key, select_option, hover, wait_for, go_back, go_forward, reload, new_tab, list_tabs, switch_tab, close_tab, set_viewport, emulate_media, pdf, evaluate, screenshot, and request_human(reason, url) (asks the Observer to open a visible browser for manual login/2FA/CAPTCHA)."},
        {"name": "bridge.market", "tier": 3, "description": "Market data read plane + risk-gated order execution write plane (paper trading by default). Usage: `bridge.market.get_quote(symbol)`, `bridge.market.place_order(symbol, side, qty)`."},
        {"name": "bridge.preview", "tier": 3, "description": "Managed local preview server for HTML5 games and dynamic web applications. Usage: `bridge.preview.start(cmd, port=...)`, `bridge.preview.stop()`."},
        {"name": "bridge.mcp", "tier": 3, "description": "Lazy gateway to MCP ecosystem via compiled typed Python stubs. Usage: `bridge.mcp.list_servers()`, `bridge.mcp.call(server, tool, args)`."},
    ]

    # 3. Dynamic MCP stubs in bridge_stubs/
    mcp_stubs = []
    stubs_dir = workspace_dir / "bridge_stubs"
    if stubs_dir.is_dir():
        for f in sorted(stubs_dir.glob("*.py")):
            if f.name == "__init__.py" or f.stem.startswith("__"):
                continue
            mcp_stubs.append({
                "name": f"mcp.{f.stem}",
                "tier": 3,
                "file": str(f.name),
                "description": f"Compiled Python MCP stub for server '{f.stem}'. Importable inside sandbox via `import {f.stem}`.",
            })

    # 4. Emergent council-authored tools in /shared/tools/index.json
    council_tools = []
    index_file = workspace_dir / "shared" / "tools" / "index.json"
    if index_file.is_file():
        try:
            data = json.loads(index_file.read_text(encoding="utf-8"))
            if isinstance(data, list):
                for item in data:
                    item_name = item.get("name", "unnamed_tool")
                    item_desc = item.get("description", "")
                    council_tools.append({
                        "name": f"tools.{item_name}",
                        "tier": "emergent",
                        "description": item_desc,
                        "path": item.get("path", f"/shared/tools/{item_name}.py"),
                        "author": item.get("author", "council"),
                    })
            elif isinstance(data, dict):
                for tool_name, tool_info in data.items():
                    desc = tool_info.get("description", "") if isinstance(tool_info, dict) else str(tool_info)
                    council_tools.append({
                        "name": f"tools.{tool_name}",
                        "tier": "emergent",
                        "description": desc,
                    })
        except Exception as exc:
            logger.warning("Corrupt /shared/tools/index.json at %s: %s", index_file, exc)

    # Aggregate and filter
    all_tools = tier1 + bridge_capabilities + mcp_stubs + council_tools
    if query:
        filtered = [
            t for t in all_tools
            if query in t["name"].lower() or query in t.get("description", "").lower()
        ]
    else:
        filtered = all_tools

    return {
        "status": "success",
        "query": query,
        "count": len(filtered),
        "results": filtered,
    }


# ---------------------------------------------------------------------------
# Central Tool Dispatcher
# ---------------------------------------------------------------------------

def _parse_bool(val: Any, default: bool = False) -> bool:
    """Explicitly parse boolean tool arguments (treating 'false'/'0'/'no'/'off'/'' as False)."""
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        norm = val.strip().lower()
        if norm in ("true", "1", "yes", "on"):
            return True
        if norm in ("false", "0", "no", "off", ""):
            return False
        return default
    return bool(val)


def _normalize_tool_arguments(arguments: Optional[Any]) -> Dict[str, Any]:
    if arguments is None:
        return {}
    if isinstance(arguments, str):
        try:
            parsed = json.loads(arguments)
            return parsed if isinstance(parsed, dict) else {"raw": arguments}
        except Exception:
            return {"raw": arguments}
    if not isinstance(arguments, dict):
        return {"raw": arguments}
    return arguments


def dispatch_tool(
    workspace_dir: Union[str, Path],
    seat_id: str,
    tool_name: str,
    arguments: Optional[Dict[str, Any]],
    sandbox_runner: Optional[Any] = None,
    git_ledger: Optional[Any] = None,
    seq_id: int = 0,
    session_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Dispatch a tool call to its respective execution handler.
    
    Returns structured result payload or actionable error payload.
    """
    workspace = Path(workspace_dir)
    args = _normalize_tool_arguments(arguments)

    try:
        if tool_name == "think":
            return {
                "status": "success",
                "content": args.get("content", ""),
            }

        elif tool_name == "post_board":
            return {
                "status": "success",
                "message": args.get("message", ""),
                "mentions": args.get("mentions", []),
            }

        elif tool_name == "whisper":
            return {
                "status": "success",
                "to_seats": args.get("to_seats", []),
                "message": args.get("message", ""),
            }

        elif tool_name == "pass_turn":
            return {
                "status": "success",
                "reason": args.get("reason", ""),
            }

        elif tool_name == "list_files":
            return execute_list_files(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=args.get("scope") or "shared",
                rel_path=args.get("path") or ".",
            )

        elif tool_name == "read_file":
            return execute_read_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=args.get("scope") or "shared",
                rel_path=args.get("path") or args.get("rel_path", ""),
                start_line=args.get("start_line", 1),
                end_line=args.get("end_line", 200),
            )

        elif tool_name == "write_file":
            return execute_write_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=args.get("scope") or "shared",
                rel_path=args.get("path") or args.get("rel_path", ""),
                content=args.get("content", ""),
                base_sha256=args.get("base_sha256") or "",
                git_ledger=git_ledger,
                seq_id=seq_id,
                force=_parse_bool(args.get("force", False)),
                append=_parse_bool(args.get("append", False)),
            )

        elif tool_name == "patch_file":
            return execute_patch_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=args.get("scope") or "shared",
                rel_path=args.get("path") or args.get("rel_path", ""),
                search=args.get("search", ""),
                replace=args.get("replace", ""),
                base_sha256=args.get("base_sha256") or "",
                git_ledger=git_ledger,
                seq_id=seq_id,
            )

        elif tool_name == "git_inspect":
            git_kwargs = {
                k: args[k]
                for k in ("max_count", "file_path", "commit_b", "start_line", "end_line", "subaction", "branch", "path", "force")
                if k in args and args[k] is not None
            }
            git_kwargs["seat_id"] = seat_id
            return execute_git_inspect(
                workspace_dir=workspace,
                action=args.get("action") or "log",
                target=args.get("target") or "",
                git_ledger=git_ledger,
                **git_kwargs,
            )

        elif tool_name == "run_command":
            return execute_run_command(
                workspace_dir=workspace,
                seat_id=seat_id,
                cmd=args.get("cmd", ""),
                cwd_scope=args.get("cwd_scope") or "shared",
                timeout_sec=args.get("timeout_sec", 15),
                sandbox_runner=sandbox_runner,
                seq_id=seq_id,
                session_id=session_id,
                exclusive_perf=_parse_bool(args.get("exclusive_perf", False)),
            )

        elif tool_name == "inspect_image":
            return execute_inspect_image(
                workspace_dir=workspace,
                seat_id=seat_id,
                path=args.get("path", ""),
                detail=args.get("detail") or "auto",
            )

        elif tool_name == "discover_tools":
            return execute_discover_tools(
                workspace_dir=workspace,
                query=args.get("query") or "",
            )

        elif tool_name == "signal_coordinator":
            return {
                "status": "success",
                "signal_type": args.get("signal_type", "MILESTONE_READY"),
                "label": args.get("label", ""),
                "summary": args.get("summary", ""),
                "artifact_paths": args.get("artifact_paths", []),
            }

        else:
            valid_names = ", ".join(d["name"] for d in _raw_tool_definitions())
            return make_error_payload(
                "UNKNOWN_TOOL",
                f"Tool '{tool_name}' is not recognized.",
                hint=f"Valid Tier 1 tools: {valid_names}. Call discover_tools() for bridge/MCP/shared tools.",
            )

    except Exception as e:
        return make_error_payload("UNEXPECTED_ERROR", str(e), tool=tool_name)


async def dispatch_tool_async(
    workspace_dir: Union[str, Path],
    seat_id: str,
    tool_name: str,
    arguments: Optional[Dict[str, Any]],
    sandbox_runner: Optional[Any] = None,
    git_ledger: Optional[Any] = None,
    seq_id: int = 0,
    session_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Async tool dispatcher that natively awaits sandbox_runner.execute for run_command
    so asyncio.CancelledError propagates immediately and kills subprocess groups.
    """
    workspace = Path(workspace_dir)
    args = _normalize_tool_arguments(arguments)

    if tool_name == "run_command":
        try:
            return await execute_run_command_async(
                workspace_dir=workspace,
                seat_id=seat_id,
                cmd=args.get("cmd", ""),
                cwd_scope=args.get("cwd_scope") or "shared",
                timeout_sec=args.get("timeout_sec", 15),
                sandbox_runner=sandbox_runner,
                seq_id=seq_id,
                session_id=session_id,
                exclusive_perf=_parse_bool(args.get("exclusive_perf", False)),
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return make_error_payload("UNEXPECTED_ERROR", str(e), tool=tool_name)

    if tool_name in ("think", "post_board", "whisper", "pass_turn", "signal_coordinator"):
        return dispatch_tool(
            workspace_dir=workspace,
            seat_id=seat_id,
            tool_name=tool_name,
            arguments=args,
            sandbox_runner=sandbox_runner,
            git_ledger=git_ledger,
            seq_id=seq_id,
            session_id=session_id,
        )

    return await asyncio.to_thread(
        dispatch_tool,
        workspace,
        seat_id,
        tool_name,
        args,
        sandbox_runner,
        git_ledger,
        seq_id,
        session_id,
    )
