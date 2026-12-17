"""Sovereign Multi-Seat AI Council — Tier 1 Core Kernel Tools.

Provides the 12 Tier 1 Core Kernel primitives:
1. think
2. post_board
3. whisper
4. pass_turn
5. list_files
6. read_file
7. write_file / patch_file
8. git_inspect
9. run_command
10. inspect_image
11. discover_tools
12. signal_coordinator

Includes full JSON schemas, concise/detailed format toggles, actionable error payloads,
2-3 realistic usage examples per tool, and robust execution dispatchers.
"""

from __future__ import annotations

import difflib
import hashlib
import inspect
import json
import os
import shlex
import signal
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Optional, Tuple, Union


# ---------------------------------------------------------------------------
# Path & Security Resolvers
# ---------------------------------------------------------------------------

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
    
    Strictly prevents path traversal attacks outside of the assigned scope.
    """
    workspace_dir = Path(workspace_dir).resolve()
    if scope == "shared":
        base_dir = (workspace_dir / "shared").resolve()
    elif scope == "private":
        base_dir = (workspace_dir / "private" / seat_id).resolve()
    else:
        raise SecurityError(f"Invalid scope '{scope}'. Must be 'shared' or 'private'.")

    # Ensure base directory exists
    base_dir.mkdir(parents=True, exist_ok=True)

    # Normalize virtual container prefixes emitted by LLMs (e.g. /workspace/shared/...)
    clean_rel = (rel_path or ".").strip() or "."
    if scope == "shared":
        for prefix in ("/workspace/shared/", "/shared/"):
            if clean_rel.startswith(prefix):
                clean_rel = clean_rel[len(prefix):] or "."
                break
        if clean_rel in ("/workspace/shared", "/shared"):
            clean_rel = "."
    elif scope == "private":
        for prefix in (f"/workspace/private/{seat_id}/", f"/private/{seat_id}/"):
            if clean_rel.startswith(prefix):
                clean_rel = clean_rel[len(prefix):] or "."
                break
        else:
            for generic_prefix in ("/workspace/private/", "/private/"):
                if clean_rel.startswith(generic_prefix):
                    remainder = clean_rel[len(generic_prefix):]
                    first_seg = remainder.split("/", 1)[0]
                    other_seat_dir = workspace_dir / "private" / first_seg
                    if first_seg and first_seg != seat_id and other_seat_dir.exists():
                        raise SecurityError(
                            f"Access denied: path '{rel_path}' escapes {scope} boundary for seat '{seat_id}'."
                        )
                    clean_rel = remainder or "."
                    break
        if clean_rel in (f"/workspace/private/{seat_id}", f"/private/{seat_id}", "/workspace/private", "/private"):
            clean_rel = "."

    # Clean and resolve target path
    target = (base_dir / clean_rel).resolve()
    try:
        target.relative_to(base_dir)
    except ValueError:
        raise SecurityError(
            f"Access denied: path '{rel_path}' escapes {scope} boundary for seat '{seat_id}'."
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
            "description": "Issue or vote for a closing ticket when the council objective is fully achieved",
            "arguments": {
                "signal_type": "OBJECTIVE_COMPLETE",
                "summary": "Core multiplayer game loop and unit test suite completed. All invariants verified.",
                "artifact_paths": ["/workspace/shared/game.py", "/workspace/shared/test_suite.py"],
            },
        },
        {
            "description": "Explicitly agree to a proposed closing ticket (all members must agree before handoff)",
            "arguments": {
                "signal_type": "AGREE_TO_CLOSE",
                "summary": "Reviewed shared deliverables and test evidence. Concur with closing the council.",
                "artifact_paths": [],
            },
        },
        {
            "description": "Object to premature closing because a verification or edge case is still pending",
            "arguments": {
                "signal_type": "OBJECT_TO_CLOSE",
                "summary": "Stress tests on WebSocket disconnection are still failing. Do not close yet.",
                "artifact_paths": [],
            },
        },
        {
            "description": "Petition the Coordinator for human intervention or external access without blocking the council",
            "arguments": {
                "signal_type": "REQUEST_ASSISTANCE",
                "summary": "Need third-party API key provisioned or additional background context on user preferences.",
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
            "concise_description": "Post public message to the council board. Empty mentions wakes whole council; specific mentions wake only those seats.",
            "detailed_description": "Broadcasts a public message to the shared council board. Empty mentions or '@all' wakes the entire council. Populated mentions (e.g. ['seat_2']) wakes only the targeted seats immediately, though all seats still see the post in public history.",
            "parameters": {
                "type": "object",
                "properties": {
                    "message": {
                        "type": "string",
                        "description": "Public markdown message to post.",
                    },
                    "mentions": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of seat IDs (e.g. ['seat_2']) or '@all' to wake immediately. Empty wakes all seats.",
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
            "detailed_description": "Lists directory trees in either 'shared' (/workspace/shared) or 'private' (/workspace/private) workspace. Returns file sizes, line counts, sha256 checksums, and last-editor seat IDs without dumping full contents.",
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
                        "description": "Expected sha256 of existing file for optimistic concurrency control. Pass empty string for new files.",
                        "default": "",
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
            "concise_description": "Inspect Git history, diffs, blame, or worktrees on /shared/.",
            "detailed_description": "Runs Git inspections on the shared repository: 'log', 'diff', 'blame', 'show', or 'worktree' ('create'/'list'/'diff'/'merge'/'remove'). Enables seats to audit changes, verify authorship, and detect tampering.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["log", "diff", "blame", "show", "worktree"],
                        "description": "Git operation to perform.",
                    },
                    "target": {
                        "type": "string",
                        "description": "Arguments for the git action (e.g. file path for blame, commit SHA or range for diff, flags for log).",
                        "default": "",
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
            "concise_description": "Signal the Control-Plane Coordinator: OBJECTIVE_COMPLETE, AGREE_TO_CLOSE, OBJECT_TO_CLOSE, or REQUEST_ASSISTANCE.",
            "detailed_description": "Upward handoff protocol primitive. Calling signal_type='OBJECTIVE_COMPLETE' issues a closing ticket proposal and opens a CLOSING_WINDOW. For the council to close and hand off to the Coordinator, ALL members must agree. Calling signal_type='AGREE_TO_CLOSE' or 'OBJECTIVE_COMPLETE' records agreement. Calling signal_type='OBJECT_TO_CLOSE' aborts the closing ticket and returns the session to RUNNING. Calling signal_type='REQUEST_ASSISTANCE' logs a non-blocking petition for Coordinator assistance without pausing council execution.",
            "parameters": {
                "type": "object",
                "properties": {
                    "signal_type": {
                        "type": "string",
                        "enum": ["OBJECTIVE_COMPLETE", "AGREE_TO_CLOSE", "OBJECT_TO_CLOSE", "REQUEST_ASSISTANCE"],
                        "description": "Signal action type: OBJECTIVE_COMPLETE to issue/propose closing ticket, AGREE_TO_CLOSE to vote in agreement, OBJECT_TO_CLOSE to object/abort closing, REQUEST_ASSISTANCE to petition Coordinator. All members must agree before asking the Coordinator to handle from there.",
                    },
                    "summary": {
                        "type": "string",
                        "description": "Detailed explanation or summary of the signal, completion state, agreement reason, or assistance request.",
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
    skip_dirs = {".git", "__pycache__", "node_modules", ".venv", "venv", ".pytest_cache"}
    walk_items: List[Tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(target_dir):
        dirnames[:] = sorted(d for d in dirnames if d not in skip_dirs)
        for fname in sorted(filenames):
            fpath = Path(dirpath) / fname
            walk_items.append((fpath.relative_to(target_dir).as_posix(), fpath))

    walk_items.sort(key=lambda pair: pair[0])
    for rel_to_target, item in walk_items:
        size_bytes = item.stat().st_size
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
    if git_ledger is None:
        return None
    shared_dir = (workspace_dir / "shared").resolve()
    try:
        git_rel = target_file.resolve().relative_to(shared_dir).as_posix()
    except ValueError:
        git_rel = rel_path

    try:
        if hasattr(git_ledger, "auto_commit"):
            return git_ledger.auto_commit(
                seat_id=seat_id,
                message=f"{op_name}({git_rel}) by {seat_id}",
                files=[git_rel],
            )
        if hasattr(git_ledger, "commit_shared_edit"):
            return git_ledger.commit_shared_edit(
                seat_id=seat_id,
                file_path=git_rel,
                commit_msg=f"{op_name}({git_rel}) by {seat_id}",
                seq_id=seq_id,
            )
    except Exception:
        pass
    return None


def execute_write_file(
    workspace_dir: Path,
    seat_id: str,
    scope: Literal["shared", "private"],
    rel_path: str,
    content: str,
    base_sha256: str = "",
    git_ledger: Optional[Any] = None,
    seq_id: int = 0,
) -> Dict[str, Any]:
    """Execute write_file with optimistic base_sha256 conflict detection."""
    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    if target_file.is_dir():
        return make_error_payload(
            "IS_A_DIRECTORY",
            f"Path '{rel_path}' is a directory, not a file.",
            scope=scope,
            path=rel_path,
        )

    existing_sha = compute_file_sha256(target_file) if target_file.exists() else ""

    # Conflict check
    if base_sha256 and base_sha256 != existing_sha:
        # Generate diff between on-disk content and attempted content
        current_content = target_file.read_text(encoding="utf-8", errors="replace") if target_file.is_file() else ""
        diff = "\n".join(difflib.unified_diff(
            current_content.splitlines(),
            content.splitlines(),
            fromfile=f"current_{rel_path}",
            tofile=f"attempted_{rel_path}",
            lineterm="",
        ))
        return make_error_payload(
            "CONFLICT",
            f"File '{rel_path}' was modified since base_sha256 was observed.",
            hint="Inspect current file contents via read_file before retrying.",
            expected_sha256=base_sha256,
            actual_sha256=existing_sha,
            diff=diff,
            path=rel_path,
            scope=scope,
        )

    target_file.parent.mkdir(parents=True, exist_ok=True)
    with open(target_file, "w", encoding="utf-8") as f:
        f.write(content)

    new_sha256 = compute_file_sha256(target_file)
    git_commit_sha = (
        _auto_commit_shared(git_ledger, workspace_dir, target_file, seat_id, "write_file", rel_path, seq_id)
        if scope == "shared"
        else None
    )

    return {
        "status": "success",
        "scope": scope,
        "path": rel_path,
        "sha256": new_sha256,
        "bytes_written": len(content.encode("utf-8")),
        "git_commit_sha": git_commit_sha,
    }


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
    """Execute patch_file with search-and-replace and conflict detection."""
    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e), scope=scope, path=rel_path)

    if not target_file.exists():
        return make_error_payload("NOT_FOUND", f"File '{rel_path}' does not exist in {scope}.", scope=scope, path=rel_path)
    if target_file.is_dir():
        return make_error_payload("IS_A_DIRECTORY", f"Path '{rel_path}' is a directory, not a file.", scope=scope, path=rel_path)

    current_content = target_file.read_text(encoding="utf-8", errors="replace")
    current_sha256 = compute_text_sha256(current_content)

    # Conflict check
    if base_sha256 and base_sha256 != current_sha256:
        return make_error_payload(
            "CONFLICT",
            f"File '{rel_path}' hash mismatch. Expected {base_sha256}, found {current_sha256}.",
            hint="Read the file to observe latest modifications before reapplying patch.",
            expected_sha256=base_sha256,
            actual_sha256=current_sha256,
            path=rel_path,
            scope=scope,
        )

    if search not in current_content:
        return make_error_payload(
            "SEARCH_NOT_FOUND",
            f"Target search block was not found in '{rel_path}'.",
            hint="Ensure whitespace, indentation, and line breaks match the file content exactly.",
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

    with open(target_file, "w", encoding="utf-8") as f:
        f.write(new_content)

    new_sha256 = compute_file_sha256(target_file)
    git_commit_sha = (
        _auto_commit_shared(git_ledger, workspace_dir, target_file, seat_id, "patch_file", rel_path, seq_id)
        if scope == "shared"
        else None
    )

    return {
        "status": "success",
        "scope": scope,
        "path": rel_path,
        "sha256": new_sha256,
        "occurrences_matched": occurrences,
        "diff": diff,
        "git_commit_sha": git_commit_sha,
    }


def execute_git_inspect(
    workspace_dir: Path,
    action: Literal["log", "diff", "blame", "show", "worktree"],
    target: str = "",
    git_ledger: Optional[Any] = None,
) -> Dict[str, Any]:
    """Execute git_inspect on /shared/ repository."""
    shared_dir = (workspace_dir / "shared").resolve()
    if not (shared_dir / ".git").exists() and not (workspace_dir / ".git").exists():
        # Fallback or check if git repo initialized
        return make_error_payload("GIT_NOT_INITIALIZED", "Shared Git repository is not yet initialized.")

    if git_ledger is not None:
        try:
            if hasattr(git_ledger, "git_inspect"):
                res = git_ledger.git_inspect(action=action, target=target)
                if isinstance(res, dict):
                    return res
                return {"status": "success", "action": action, "target": target, "output": str(res)}
            elif hasattr(git_ledger, "inspect"):
                return git_ledger.inspect(action=action, target=target)
        except Exception as e:
            return make_error_payload("GIT_ERROR", f"Git inspection failed: {e}")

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
            cmd.extend(["-n", "10", "--oneline", "--stat"])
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
        cmd.extend(["show"])
        if target_args:
            cmd.extend(target_args)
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


def execute_run_command(
    workspace_dir: Path,
    seat_id: str,
    cmd: str,
    cwd_scope: Literal["shared", "private"] = "shared",
    timeout_sec: int = 15,
    sandbox_runner: Optional[Any] = None,
    seq_id: int = 0,
    session_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Execute command inside ephemeral sandbox runner with 140-line spillover."""
    if not cmd or not str(cmd).strip():
        return make_error_payload("INVALID_ARGUMENT", "Command 'cmd' must be a non-empty string.")

    try:
        timeout_sec = min(60, max(1, int(timeout_sec)))
    except (TypeError, ValueError):
        timeout_sec = 15

    if sandbox_runner is not None and hasattr(sandbox_runner, "run"):
        # Sandbox runner handles bwrap execution and output capture
        try:
            run_kwargs: Dict[str, Any] = {
                "seat_id": seat_id,
                "cmd": cmd,
                "cwd_scope": cwd_scope,
                "timeout_sec": timeout_sec,
                "seq_id": seq_id,
            }
            try:
                sig = inspect.signature(sandbox_runner.run)
                accepts_kwargs = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                )
                if accepts_kwargs or "workspace_dir" in sig.parameters:
                    run_kwargs["workspace_dir"] = workspace_dir
                if session_id is not None and (accepts_kwargs or "session_id" in sig.parameters):
                    run_kwargs["session_id"] = session_id
            except (TypeError, ValueError):
                pass

            res = sandbox_runner.run(**run_kwargs)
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
        except Exception as e:
            return make_error_payload("SANDBOX_ERROR", f"Sandbox execution failed: {e}")

    # Fallback runner: clean environment execution
    try:
        cwd = resolve_scope_path(workspace_dir, seat_id, cwd_scope, ".")
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e))

    python_path = os.environ.get("PYTHONPATH", "")
    bridge_sdk_path = str((Path(__file__).parent.parent / "bridge_sdk").resolve())
    extra_paths = [bridge_sdk_path, str(workspace_dir), str(Path(workspace_dir) / "shared" / "tools")]
    combined_python_path = ":".join([p for p in extra_paths if p] + ([python_path] if python_path else []))

    clean_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(resolve_scope_path(workspace_dir, seat_id, "private", ".")),
        "SEAT_ID": seat_id,
        "TERM": "dumb",
        "PYTHONPATH": combined_python_path,
        "COUNCIL_SOCK": os.environ.get("COUNCIL_SOCK", ""),
        "PYTHONUNBUFFERED": "1",
    }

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
        combined_output = full_stdout + (("\nSTDERR:\n" + full_stderr) if full_stderr else "")
        output_lines = combined_output.splitlines()

        # Check for 140-line spillover
        spill_file = None
        if len(output_lines) > 140:
            private_logs = resolve_scope_path(workspace_dir, seat_id, "private", ".logs")
            private_logs.mkdir(parents=True, exist_ok=True)
            log_path = private_logs / f"cmd_{seq_id}.log"
            log_path.write_text(combined_output, encoding="utf-8")
            spill_file = str(log_path)

            truncated_lines = (
                output_lines[:60]
                + [f"\n... [Truncated {len(output_lines) - 140} lines. Full output saved to {log_path}] ...\n"]
                + output_lines[-80:]
            )
            displayed_output = "\n".join(truncated_lines)
        else:
            displayed_output = combined_output

        return {
            "status": "success" if proc.returncode == 0 else "error",
            "exit_code": proc.returncode,
            "output": displayed_output,
            "spill_file": spill_file,
            "line_count": len(output_lines),
            "timed_out": False,
        }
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


def execute_inspect_image(
    workspace_dir: Path,
    seat_id: str,
    path: str,
    detail: str = "auto",
) -> Dict[str, Any]:
    """Inspect local image file and prepare metadata for vision model injection."""
    clean_path = path.strip()
    if clean_path.startswith("/workspace/shared/"):
        rel_path = clean_path[len("/workspace/shared/"):]
        scope: Literal["shared", "private"] = "shared"
    elif clean_path.startswith("/workspace/private/"):
        rel_path = clean_path[len("/workspace/private/"):]
        scope = "private"
    elif clean_path.startswith("shared/"):
        rel_path = clean_path[len("shared/"):]
        scope = "shared"
    elif clean_path.startswith("private/"):
        rel_path = clean_path[len("private/"):]
        scope = "private"
    else:
        # Default to shared unless path starts with private
        scope = "shared"
        rel_path = clean_path

    try:
        target_file = resolve_scope_path(workspace_dir, seat_id, scope, rel_path)
    except SecurityError as e:
        return make_error_payload("ACCESS_DENIED", str(e))

    if not target_file.exists():
        return make_error_payload("NOT_FOUND", f"Image file '{path}' not found.", path=path)

    ext = target_file.suffix.lower()
    valid_exts = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
    if ext not in valid_exts:
        return make_error_payload(
            "INVALID_IMAGE_FORMAT",
            f"File format '{ext}' is not a supported image. Expected one of: {', '.join(valid_exts)}",
            path=path,
        )

    file_size = target_file.stat().st_size
    return {
        "status": "success",
        "path": str(target_file),
        "scope": scope,
        "format": ext.lstrip("."),
        "size_bytes": file_size,
        "detail": detail,
        "inject_vision": True,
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
        {"name": "bridge.search", "tier": 3, "description": "Zero-key live multi-source search (Google News, Wikipedia, DuckDuckGo IA, Hacker News, GitHub, StackOverflow, OpenAlex) plus optional Brave/Tavily/Exa/SearXNG."},
        {"name": "bridge.fetch", "tier": 3, "description": "Markdown/JSON page extraction with boilerplate removal and optional render_js=True headless Chrome SPA rendering."},
        {"name": "bridge.papers", "tier": 3, "description": "Query arXiv, OpenAlex, Crossref, PubMed, and Semantic Scholar; download verified PDFs directly to /shared/papers/."},
        {"name": "bridge.browser", "tier": 3, "description": "Real headless Chrome via Playwright: navigate, ARIA snapshot + DOM interactive elements, get_text, click, type, evaluate JS, and full/viewport screenshots."},
        {"name": "bridge.market", "tier": 3, "description": "Market data read plane + risk-gated order execution write plane (paper trading by default)."},
        {"name": "bridge.preview", "tier": 3, "description": "Managed local preview server for HTML5 games and dynamic web applications."},
        {"name": "bridge.mcp", "tier": 3, "description": "Lazy gateway to MCP ecosystem via compiled typed Python stubs."},
    ]

    # 3. Dynamic MCP stubs in bridge_stubs/
    mcp_stubs = []
    stubs_dir = workspace_dir / "bridge_stubs"
    if stubs_dir.is_dir():
        for f in stubs_dir.glob("*.py"):
            mcp_stubs.append({
                "name": f"mcp.{f.stem}",
                "tier": 3,
                "file": str(f.name),
                "description": f"Compiled Python MCP stub for server '{f.stem}'. Importable via from bridge_stubs import {f.stem}.",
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
        except Exception:
            pass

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
    if arguments is None:
        arguments = {}
    elif isinstance(arguments, str):
        try:
            parsed = json.loads(arguments)
            arguments = parsed if isinstance(parsed, dict) else {"raw": arguments}
        except Exception:
            arguments = {"raw": arguments}
    elif not isinstance(arguments, dict):
        arguments = {"raw": arguments}

    try:
        if tool_name == "think":
            return {
                "status": "success",
                "content": arguments.get("content", ""),
            }

        elif tool_name == "post_board":
            return {
                "status": "success",
                "message": arguments.get("message", ""),
                "mentions": arguments.get("mentions", []),
            }

        elif tool_name == "whisper":
            return {
                "status": "success",
                "to_seats": arguments.get("to_seats", []),
                "message": arguments.get("message", ""),
            }

        elif tool_name == "pass_turn":
            return {
                "status": "success",
                "reason": arguments.get("reason", ""),
            }

        elif tool_name == "list_files":
            return execute_list_files(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=arguments.get("scope", "shared"),
                rel_path=arguments.get("path", "."),
            )

        elif tool_name == "read_file":
            return execute_read_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=arguments.get("scope", "shared"),
                rel_path=arguments.get("path") or arguments.get("rel_path", ""),
                start_line=arguments.get("start_line", 1),
                end_line=arguments.get("end_line", 200),
            )

        elif tool_name == "write_file":
            return execute_write_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=arguments.get("scope", "shared"),
                rel_path=arguments.get("path") or arguments.get("rel_path", ""),
                content=arguments.get("content", ""),
                base_sha256=arguments.get("base_sha256", ""),
                git_ledger=git_ledger,
                seq_id=seq_id,
            )

        elif tool_name == "patch_file":
            return execute_patch_file(
                workspace_dir=workspace,
                seat_id=seat_id,
                scope=arguments.get("scope", "shared"),
                rel_path=arguments.get("path") or arguments.get("rel_path", ""),
                search=arguments.get("search", ""),
                replace=arguments.get("replace", ""),
                base_sha256=arguments.get("base_sha256", ""),
                git_ledger=git_ledger,
                seq_id=seq_id,
            )

        elif tool_name == "git_inspect":
            return execute_git_inspect(
                workspace_dir=workspace,
                action=arguments.get("action", "log"),
                target=arguments.get("target", ""),
                git_ledger=git_ledger,
            )

        elif tool_name == "run_command":
            return execute_run_command(
                workspace_dir=workspace,
                seat_id=seat_id,
                cmd=arguments.get("cmd", ""),
                cwd_scope=arguments.get("cwd_scope", "shared"),
                timeout_sec=arguments.get("timeout_sec", 15),
                sandbox_runner=sandbox_runner,
                seq_id=seq_id,
                session_id=session_id,
            )

        elif tool_name == "inspect_image":
            return execute_inspect_image(
                workspace_dir=workspace,
                seat_id=seat_id,
                path=arguments.get("path", ""),
                detail=arguments.get("detail", "auto"),
            )

        elif tool_name == "discover_tools":
            return execute_discover_tools(
                workspace_dir=workspace,
                query=arguments.get("query", ""),
            )

        elif tool_name == "signal_coordinator":
            return {
                "status": "success",
                "signal_type": arguments.get("signal_type", "OBJECTIVE_COMPLETE"),
                "summary": arguments.get("summary", ""),
                "artifact_paths": arguments.get("artifact_paths", []),
            }

        else:
            return make_error_payload("UNKNOWN_TOOL", f"Tool '{tool_name}' is not recognized.")

    except Exception as e:
        return make_error_payload("UNEXPECTED_ERROR", str(e), tool=tool_name)
