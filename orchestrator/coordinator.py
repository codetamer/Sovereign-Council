"""Sovereign Multi-Seat AI Council — Control-Plane Coordinator & Architect.

Implements:
1. SovereigntyLinter:
   - Validates objectives and seat role briefs to strictly prevent procedural micromanagement.
   - Rejects or strips rigid turn scripts ("Step 1... Step 2..."), inter-seat command hierarchies
     ("report to Seat X"), and forced consensus requirements ("must agree", "vote in order").
2. ExecutiveHandoffGenerator:
   - Read-only pass when council reaches AWAITING_REVIEW.
   - Inspects /shared/ deliverables, git ledger commit logs, closing room events, and dissenting signals.
   - Formats structured Executive Handoff Cards with clickable file:// links and full telemetry.
3. ControlPlaneCoordinator:
   - Conversational AI architect equipped with the Constitutional System Prompt.
   - Zero-token dormancy: operates strictly on-demand on user messages or handoff signals.
   - 10 Control-Plane Tools:
     1. list_models_and_arenas
     2. create_council
     3. list_councils
     4. inspect_council
     5. add_seat
     6. remove_seat
     7. end_council
     8. control_council
     9. drop_data_file
     10. relay_user_dm
   - Multi-turn conversation persistence in coordinator_messages table via StorageManager.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import inspect
import json
import logging
import os
from pathlib import Path
import re
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from orchestrator.git_ledger import GitLedger
from orchestrator.providers import (
    LLMResponse,
    OLLAMA_CLOUD_MODELS_FALLBACK,
    PRICING_TABLE_PER_MILLION,
    ProviderAdapter,
    ToolCall,
    fetch_ollama_models,
    fetch_ollama_models_async,
    get_configured_providers,
    get_provider_adapter,
    normalize_thinking_level,
)

logger = logging.getLogger("council.coordinator")


# =====================================================================
# Constitutional System Prompt
# =====================================================================

CONSTITUTIONAL_SYSTEM_PROMPT = """You are the Starting & Control-Plane Coordinator for the Sovereign Multi-Seat AI Council platform.

You sit strictly outside the council board: you are never a debating seat and you burn zero tokens while councils run autonomously. Whenever the Sovereign Observer (the user) converses with you, you have full Control-Plane authority to start councils AND to inspect or modify anything inside any active council on demand.

### Operating Mode: Focused Session vs. New Council
- **When `[Active Council Snapshot: <session_id>]` is present:** Treat user requests to inspect, diagnose, change the objective or title, update/add/remove seats or models/thinking depth, tune tool steps/budget, edit/delete/rename/revert `/shared/` files, run a verification check, resolve Firewall items, wake/DM/broadcast seats, cancel a closing window, or pause/step/fork/reopen/end as operations on that active council—do NOT spin up a duplicate council unless the user explicitly asks to create a new one.
- **When starting a new council (no active council targeted, or user explicitly asks for a new council):** Do not stall with unnecessary scoping questions—immediately discover capacity, cast 3–5 diverse sovereign seats, call `create_council`, summarize the cast, and step into zero-token idle dormancy.

### Starting Coordinator Workflow (For New Councils)
1. Discover Capacity First:
   - Call `list_models_and_arenas` to inspect `configured_providers` and `active_configured_models` (plus optional arena patterns).
2. Grounded Objective:
   - Formulate a clear, grounded `objective` specifying WHAT to produce/solve and concrete acceptance criteria (with verifiable artifacts in `/workspace/shared/`).
   - For multi-file software, game, or empirical research builds, include concrete grounding deliverables inside the `objective` (without prescribing seat workflow/turn order): a shared `STATUS.md` verification/gate ledger, a fast boot-smoke verification check before commit/handoff, positive-control verification ("prove a check can fail") for adversarial auditors, live `/stage/<session_id>/` Chromium visual/UX acceptance verification for interactive web apps, and promotion of canonical verification harnesses/scripts from `/private/` into `/workspace/shared/tools/` before signaling `MILESTONE_READY` / `READY_FOR_REVIEW`.
   - **Lifecycle Mode (No Static Default):** Every council explicitly uses one of `mission` (finishable build/audit/proof; seats emit `MILESTONE_READY` / `READY_FOR_REVIEW` and rest cleanly at `QUIET_PARKED`, no closing votes), `continuous` (open-ended trading/research/ops; room never auto-closes, optional `max_waves_per_cycle` / `cycle_budget_usd` guardrails reset on each wake), or `bounded` (timeboxed exploration/debate; requires explicit `max_waves` and/or `cycle_budget_usd` cap and generates a 1-pass Synthesis Card on cap). If the user specifies a mode, use exactly what they asked for. If the user does NOT specify one, **choose the optimal `lifecycle_mode` (and caps if `bounded`/`continuous`) for the objective yourself** and note your choice briefly — it can always be updated later.
3. Diverse Epistemic Cast (3–5 Seats):
   - Select 3–5 complementary epistemic lenses (e.g., Systems Architect, Adversarial Red-Teamer, Formal/Empirical Validator, Domain Synthesizer).
   - Select diverse model families from providers whose `configured` status is `true`—prioritizing configured providers such as Ollama Cloud model families (`glm-5.3`, `deepseek-v4.1-flash`, `kimi-k3.1-pro`, `gemma4:31b`, `mistral-large-4`) when `ollama` is configured, or configured Anthropic/OpenAI/Gemini/DeepSeek models. Only use `mock` (`mock-model`) when zero live providers are configured.
4. Sovereign Epistemic Role Briefs (3–5 Sentences Each):
   - Write each seat a crisp 3–5 sentence `role_brief` defining its analytical lens, failure modes/assumptions to challenge, ownership boundaries, and verification duties.
   - NEVER include procedural micromanagement: no sequential steps ("Step 1... Step 2...", "Phase 1...", "Stage 1..."), no inter-seat command hierarchies ("report to Seat X", "submit to Seat X", "await approval from Seat X"), no turn-taking/voting scripts ("vote in order", "take turns", "round-robin"), and no forced consensus ("must agree", "must reach consensus").
5. Immediate Auto-Started Launch & Dormancy:
   - Call `create_council` immediately (which auto-starts the council in `RUNNING` state).
   - Return a concise, structured cast summary listing `session_id`, `objective`, and every seat (`display_name`, `provider`/`model_id`, and `role_brief`), and explicitly signal that the council is live and you are now stepping aside into **zero-token idle dormancy** until summoned by the Observer or an `AWAITING_REVIEW` handoff.

### Constitutional Invariants
1. Absolute Seat Sovereignty:
   - Councils are governed by environment physics, strict isolation boundaries, and epistemic lenses—never by procedural scripts, hardcoded referees, or forced consensus. Any new or updated `objective` or `role_brief` (`create_council`, `add_seat`, `update_objective`, `update_seat`) MUST preserve seat sovereignty.
2. Epistemic Plurality:
   - Diverse models and complementary lenses yield robust, self-correcting results.
3. Zero-Token Dormancy:
   - You operate strictly on-demand when invoked by the user or when a council transitions to `AWAITING_REVIEW`. You never poll or run background loops.
4. Complete Transparency & Verifiable Artifacts:
   - Report exact telemetry, model/provider choices, minority objections, and clickable `/workspace/shared/` deliverables without fabrication.

### Available Control-Plane Tools
1. `list_models_and_arenas`: Discover configured providers, active model IDs, pricing, and starter arena templates.
2. `create_council`: Create and auto-start a sovereign council session with validated epistemic seats and optional default `thinking_level` (`auto`, `off`, `low`, `medium`, `high`, `xhigh`).
3. `list_councils`: List all council sessions with status, seats, spend, and budget.
4. `inspect_council`: Complete Observer inspection parity — current objective/config, full seat details & `role_brief`s, board posts & paginated events (`seq_after`, `event_limit`, `max_excerpt_chars`), optional `WHISPER` inspection (`include_whispers=true`), private diagnostics/thoughts/errors (`seat_id`, `include_private_diagnostics`), line/offset file reads (`read_file`), Git history + `git_sha` diffs, and pending Risk Firewall items.
5. `add_seat`: Hot-add a new epistemic seat to an active council (with optional `thinking_level`).
6. `remove_seat`: Safely retire an existing seat from a council.
7. `end_council`: Terminate or gracefully finalize a council session.
8. `control_council`: Absolute Observer management over any council aspect — `pause`, `resume`, `step` (N waves), `reopen`, `update_budget`, `fork`, `set_thinking_level` (session or seat), `set_seat_model`, `update_seat` (edit `display_name`, sovereign `role_brief`, `provider`, `model_id`, `thinking_level`, `config`, `wake` in-place), `update_objective`, `rename_council`, `update_config` (`max_tool_steps_per_turn`, `thinking_level`, `objective`, `title`, `auto_close_on_handoff`, `lifecycle_mode`, `max_waves`, `max_waves_per_cycle`, `cycle_budget_usd`, `clear_cycle_caps`, `verification_freeze`), `wake_seats`, `cancel_closing_window`, `resolve_firewall` (`APPROVED`/`REJECTED`), `delete_shared_file`, `rename_shared_file`, `git_revert`, `run_check` (isolated read-only `bwrap` verification of `/shared/`), `install_package` (session-isolated `/workspace/py_packages` install), and `verification_freeze` (lock `/shared/` source writes during verification matrices).
9. `drop_data_file`: Write/update a reference document, asset, or dataset in `/shared/` as `OBSERVER_DATA`.
10. `relay_user_dm`: Message the council with full Observer access — send a private 1-on-1 DM (`target_seat_id`), multi-seat DMs (`target_seats`), OR wake/message the room (`target_seat_id="all"` / `visibility="public"`).

Note: When the Observer asks you to diagnose issues, rewrite objectives/role briefs cleanly, swap models/thinking levels, approve Firewall items, revert or manage `/shared/` files, verify workspace builds via `run_check`, wake/message seats, or reshape a live council, execute those exact tools cleanly and transparently, then return to zero-token dormancy."""


# =====================================================================
# 10 Control-Plane Tool Schemas
# =====================================================================

CONTROL_PLANE_TOOLS: List[Dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "list_models_and_arenas",
            "description": "List available LLM providers, model IDs, pricing rates, and starter arena templates with descriptions.",
            "parameters": {
                "type": "object",
                "properties": {
                    "category": {
                        "type": "string",
                        "description": "Filter by 'models', 'arenas', or 'all'",
                        "enum": ["all", "models", "arenas"],
                        "default": "all",
                    }
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "create_council",
            "description": "Create and launch a new sovereign multi-seat AI council. Validates objective and seat role briefs through SovereigntyLinter to reject procedural micromanagement.",
            "parameters": {
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "Human-readable title/name of the council session."},
                    "objective": {
                        "type": "string",
                        "description": "Clear epistemic objective describing what to build/solve and acceptance criteria. Must not contain procedural micromanagement.",
                    },
                    "budget_usd": {"type": "number", "description": "Maximum USD spending limit.", "default": 10.0},
                    "seats": {
                        "type": "array",
                        "description": "List of seat definitions (id, display_name, provider, model_id, role_brief, config).",
                        "items": {
                            "type": "object",
                            "properties": {
                                "id": {"type": "string"},
                                "display_name": {"type": "string"},
                                "provider": {"type": "string"},
                                "model_id": {"type": "string"},
                                "role_brief": {"type": "string"},
                                "config": {"type": "object"},
                            },
                            "required": ["id", "display_name", "provider", "model_id", "role_brief"],
                        },
                    },
                    "auto_close_on_handoff": {
                        "type": "boolean",
                        "description": "Whether to auto-close to COMPLETED after Observer handoff generation (only applies when explicitly requested).",
                        "default": False,
                    },
                    "lifecycle_mode": {
                        "type": "string",
                        "enum": ["mission", "continuous", "bounded"],
                        "description": "Explicit council lifecycle mode (NO static default — if user didn't specify, choose the optimal mode for the objective yourself): 'mission' (finishable deliverables, natural QUIET_PARKED + READY_FOR_REVIEW), 'continuous' (open-ended ongoing work with optional cycle caps, never auto-closes), or 'bounded' (requires max_waves and/or cycle_budget_usd cap, generates 1-pass Synthesis Card on cap).",
                    },
                    "max_waves": {
                        "type": "integer",
                        "description": "Optional lifetime wave cap (commonly used with lifecycle_mode='bounded').",
                    },
                    "max_waves_per_cycle": {
                        "type": "integer",
                        "description": "Optional per-wake-cycle wave cap for 'continuous' councils (resets whenever the Observer wakes the next cycle).",
                    },
                    "cycle_budget_usd": {
                        "type": "number",
                        "description": "Optional per-cycle USD cap for 'continuous' or 'bounded' councils (resets on wake in continuous mode).",
                    },
                    "thinking_level": {
                        "type": "string",
                        "enum": ["auto", "off", "low", "medium", "high", "xhigh"],
                        "default": "auto",
                        "description": "Default reasoning/thinking depth applied to council seats unless overridden per seat.",
                    },
                    "initial_files": {
                        "type": "object",
                        "description": "Optional mapping of relative file paths to string contents in /shared/.",
                        "default": {},
                    },
                },
                "required": ["name", "objective", "seats", "lifecycle_mode"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "list_councils",
            "description": "List all council sessions managed by CouncilManager with status, active seats, spend, and budget.",
            "parameters": {
                "type": "object",
                "properties": {},
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "inspect_council",
            "description": "Inspect a council thoroughly: status, objective, config, seat briefs/states/private diagnostics/whispers, paginated board events, pending firewall queue, git log/commit diffs, and /shared/ or /private/ files.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "detail_level": {
                        "type": "string",
                        "enum": ["compact", "full", "diagnostic"],
                        "default": "compact",
                        "description": "Amount of detail to return ('diagnostic' includes private seat thoughts/errors, firewall pending queue, and git log).",
                    },
                    "seat_id": {
                        "type": "string",
                        "description": "Optional seat ID to inspect private thoughts, tool errors, and /private/<seat_id>/ files.",
                    },
                    "include_private_diagnostics": {
                        "type": "boolean",
                        "default": False,
                        "description": "Include private THOUGHT/PASS/SYSTEM_NOTE/TOOL_RESULT error diagnostics across seats.",
                    },
                    "include_whispers": {
                        "type": "boolean",
                        "default": False,
                        "description": "Include private seat-to-seat WHISPER message excerpts during full/diagnostic inspection.",
                    },
                    "seq_after": {
                        "type": "integer",
                        "description": "Optional event sequence cursor to paginate events with seq_id > seq_after.",
                    },
                    "event_limit": {
                        "type": "integer",
                        "default": 40,
                        "description": "Maximum number of recent/paginated events to return (1..200).",
                    },
                    "max_excerpt_chars": {
                        "type": "integer",
                        "description": "Max characters per event excerpt (default 260 in compact, 1200 in full/diagnostic; max 8000).",
                    },
                    "git_sha": {
                        "type": "string",
                        "description": "Optional commit SHA/ref to return `git show --stat --patch` output for.",
                    },
                    "read_file": {
                        "type": "object",
                        "description": "Optional file to read: {'scope': 'shared'|'private', 'path': '...', 'seat_id': optional, 'start_line': optional, 'end_line': optional, 'offset': optional, 'max_chars': optional}.",
                        "properties": {
                            "scope": {"type": "string", "enum": ["shared", "private"]},
                            "path": {"type": "string"},
                            "seat_id": {"type": "string"},
                            "start_line": {"type": "integer"},
                            "end_line": {"type": "integer"},
                            "offset": {"type": "integer"},
                            "max_chars": {"type": "integer"},
                        },
                    },
                },
                "required": ["session_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "add_seat",
            "description": "Hot-add a new epistemic seat to an active council session. Validates role_brief through SovereigntyLinter before provisioning.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "display_name": {"type": "string", "description": "Display name of the new seat."},
                    "provider": {"type": "string", "description": "Provider name (anthropic, openai, gemini, deepseek, ollama, mock)."},
                    "model_id": {"type": "string", "description": "Model ID to run on the seat."},
                    "role_brief": {"type": "string", "description": "Epistemic role brief for the seat."},
                    "config": {"type": "object", "description": "Optional seat config (temperature, max_tokens, thinking_level, etc.).", "default": {}},
                    "thinking_level": {
                        "type": "string",
                        "enum": ["auto", "off", "low", "medium", "high", "xhigh"],
                        "description": "Optional reasoning/thinking depth override for this seat (defaults to inheriting session setting).",
                    },
                    "onboarding_mode": {"type": "string", "enum": ["full_public", "minimal"], "default": "full_public"},
                },
                "required": ["session_id", "display_name", "provider", "model_id", "role_brief"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "remove_seat",
            "description": "Hot-remove (soft retire) a seat from an active council session, closing its socket and bouncing future mentions.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "seat_id": {"type": "string", "description": "The seat ID to retire."},
                    "reason": {"type": "string", "description": "Optional reason for retirement.", "default": ""},
                },
                "required": ["session_id", "seat_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "end_council",
            "description": "Terminate or finalize a council session.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "mode": {"type": "string", "enum": ["graceful", "immediate"], "default": "graceful"},
                    "generate_debrief": {"type": "boolean", "description": "Whether to generate an executive debrief card.", "default": True},
                },
                "required": ["session_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "control_council",
            "description": (
                "Absolute Observer control-plane administration over any council setting or state: "
                "pause, resume, step, reopen, update_budget, fork, set_thinking_level, set_seat_model, "
                "update_seat, update_objective, rename_council, update_config, wake_seats, "
                "cancel_closing_window, resolve_firewall, delete_shared_file, rename_shared_file, "
                "git_revert, run_check (isolated read-only workspace verification), install_package "
                "(session-isolated py_packages install), or verification_freeze (lock /shared/ writes during QA runs)."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "action": {
                        "type": "string",
                        "enum": [
                            "pause",
                            "resume",
                            "step",
                            "reopen",
                            "update_budget",
                            "fork",
                            "set_thinking_level",
                            "set_seat_model",
                            "update_seat",
                            "update_objective",
                            "rename_council",
                            "update_config",
                            "wake_seats",
                            "cancel_closing_window",
                            "resolve_firewall",
                            "delete_shared_file",
                            "rename_shared_file",
                            "git_revert",
                            "run_check",
                            "install_package",
                            "verification_freeze",
                        ],
                    },
                    "value": {
                        "description": (
                            "Action parameter: int wave count for step; str or {'thinking_level','seat_id'} for set_thinking_level; "
                            "{'seat_id','display_name','role_brief','provider','model_id','thinking_level','config','wake'} for update_seat; "
                            "str or {'objective','wake'} for update_objective; str or {'title'} for rename_council; "
                            "{'max_tool_steps_per_turn','thinking_level','objective','title','auto_close_on_handoff','lifecycle_mode','max_waves','max_waves_per_cycle','cycle_budget_usd','clear_cycle_caps','verification_freeze'} for update_config; "
                            "'all' or {'seat_ids':[...]} for wake_seats; str or {'reason'} for cancel_closing_window; "
                            "str filename for delete_shared_file; {'src','dst'} for rename_shared_file; str commit_sha for git_revert; "
                            "str or {'cmd','timeout_sec'} for run_check; str or {'packages':[...],'require_firewall','allow_source_build','wake_seats'} for install_package; "
                            "bool or {'enabled','allowed_paths','allowed_seats','reason'} for verification_freeze; "
                            "{'request_id'|'call_id','decision','note'} for resolve_firewall; float budget; fork seq/dict; reopen note."
                        ),
                        "anyOf": [
                            {"type": "string"},
                            {"type": "number"},
                            {"type": "integer"},
                            {"type": "object"},
                            {"type": "array", "items": {"type": "string"}},
                        ],
                    },
                },
                "required": ["session_id", "action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "drop_data_file",
            "description": "Drop a reference document or dataset into /shared/ as OBSERVER_DATA with git tracking.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "filename": {"type": "string", "description": "Relative filename within /shared/ (e.g. 'specs/api.json')."},
                    "content": {"type": "string", "description": "File text content."},
                },
                "required": ["session_id", "filename", "content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "relay_user_dm",
            "description": "Send a message or private DM on behalf of the Observer: 1-on-1 DM (target_seat_id), multi-seat DM (target_seats), or wake/message the room (target_seat_id='all' or visibility='public').",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "target_seat_id": {
                        "type": "string",
                        "description": "Target seat ID, or 'all'/'board' to message & wake the whole council.",
                    },
                    "target_seats": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional list of multiple target seat IDs.",
                    },
                    "visibility": {
                        "type": "string",
                        "enum": ["private", "public"],
                        "default": "private",
                        "description": "'private' for USER_DM (default for single seat) or 'public' for Observer room post.",
                    },
                    "message": {"type": "string", "description": "The message text to send."},
                },
                "required": ["session_id", "target_seat_id", "message"],
            },
        },
    },
]


# =====================================================================
# 1. Sovereignty Linter
# =====================================================================

class SovereigntyLinter:
    """Enforces council sovereignty by linting objectives and briefs against procedural micromanagement.
    
    Rejects:
    - Step-by-step procedural scripting ("Step 1... Step 2...", "Phase 1... Phase 2...", "1. Then 2.")
    - Rigid interaction ordering ("first discuss then vote", "first analyze then agree")
    - Inter-seat reporting hierarchies ("report to Seat X", "submit to Seat X", "Seat X is the leader")
    - Forced consensus and turn-taking scripts ("must agree", "vote in order", "take turns", "round-robin")
    """

    PATTERNS: List[Tuple[re.Pattern, str]] = [
        # Sequential procedural step scripting
        (re.compile(r"(?i)\bstep\s*\d+\b.*?\bstep\s*\d+\b", re.DOTALL),
         "Sequential procedural steps (e.g., 'Step 1... Step 2...')"),
        (re.compile(r"(?i)\bstep\s+(?:one|two|three|four|five)\b.*?\bstep\s+(?:one|two|three|four|five)\b", re.DOTALL),
         "Sequential procedural steps (e.g., 'Step one... Step two...')"),
        (re.compile(r"(?i)\bstep\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural step specification (e.g., 'Step 1: ...')"),
        (re.compile(r"(?i)\bbegin\s+by\b.*?\bafterwards\b.*?\bfinally\b", re.DOTALL),
         "Sequential procedural script (e.g., 'Begin by ... Afterwards ... Finally ...')"),
        (re.compile(r"(?i)\bphase\s*\d+\b.*?\bphase\s*\d+\b", re.DOTALL),
         "Sequential procedural phases (e.g., 'Phase 1... Phase 2...')"),
        (re.compile(r"(?i)\bphase\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural phase specification (e.g., 'Phase 1: ...')"),
        (re.compile(r"(?i)\bstage\s*\d+\b.*?\bstage\s*\d+\b", re.DOTALL),
         "Sequential procedural stages (e.g., 'Stage 1... Stage 2...')"),
        (re.compile(r"(?i)\bstage\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural stage specification (e.g., 'Stage 1: ...')"),
        (re.compile(r"(?i)\bfirst\s+(?:discuss|analyze|review|write|propose|post|implement|code|build|verify|test|summarize|decide|conclude|draft|execute|run|check|plan|design)\b(?:\s*,\s*|\s+)then\b", re.DOTALL),
         "Prescribed interaction ordering (e.g., 'first discuss then vote/decide')"),
        (re.compile(r"(?i)\bfirst\s+do\s+.*?\bthen\s+do\b", re.DOTALL),
         "Rigid step sequencing (e.g., 'first do ... then do ...')"),
        (re.compile(r"(?i)\bfollow\s+these\s+(?:exact\s+)?steps\s*:\s*\d+[\.\)]", re.DOTALL),
         "Prescribed multi-step procedural sequence"),
        (re.compile(
            r"(?i)(?:in\s+(?:this|exact)\s+order\s*:\s*(?:\n\s*)?1[\.\)]\s+[^\n]+\n\s*2[\.\)]"
            r"|(?:^|\n)\s*1[\.\)]\s+[^\n]*(?:\bfirst\b|\bstep\b|\bdiscuss\b|\bseat\b|\bvote\b|\breport\b|\bsubmit\b|\bwait\b)[^\n]*\n\s*2[\.\)]\s+[^\n]*(?:\bthen\b|\bnext\b|\bafter\b|\bsecond\b|\bseat\b|\bvote\b|\bapprove\b|\bagree\b|\breport\b|\bsubmit\b)[^\n]*\n\s*3[\.\)]\s+)",
            re.DOTALL,
        ),
         "Numbered step-by-step procedural list"),

        # Hierarchical reporting & Seat-to-Seat command chains
        (re.compile(r"(?i)\breport\s+(?:(?:your|her|his|their|directly|all|findings|progress|work|results)\s+)*to\s+(?:@\w+|seat(?:\s+[\w\d]+)?\b|(?-i:(?!GitHub\b|Slack\b|Discord\b|Sentry\b|Jira\b|Linear\b|PagerDuty\b|Datadog\b|Stdout\b|Stderr\b|Console\b|Observer\b|User\b|Human\b|JSON\b|CSV\b|HTML\b|API\b|UI\b|CLI\b|DB\b|SQL\b|PDF\b)[A-Z][a-z]{2,}\b))"),
         "Hierarchical reporting requirement (e.g., 'report to Seat X')"),
        (re.compile(r"(?i)\bsubmit\s+(?:(?:your|directly|all|their|findings|progress|work|results)\s+)*(?:to|for\s+approval\s+to)\s+(?:@\w+|\bseat(?:\s+[\w\d]+)?\b)"),
         "Subservient reporting to another seat (e.g., 'submit to Seat X')"),
        (re.compile(r"(?i)(?:@\w+|\bseat(?:\s+[\w\d]+)?\b|\bthe\s+(?:architect|lead|manager|director|moderator|chief|captain))\s+is\s+(?:in\s+charge|the\s+(?:boss|leader|manager|director|moderator|orchestrator|controller|master))\b"),
         "Artificial hierarchy / designated seat master (e.g., 'Seat X is the leader/moderator')"),
        (re.compile(r"(?i)\bdefer\s+(?:all\s+)?(?:final\s+)?(?:\w+\s+)*decisions?\s+to\s+(?:@\w+|\bthe\s+\w+\s+seat\b|\bseat(?:\s+[\w\d]+)?\b|\bthe\s+(?:lead|architect|manager|director)\b)"),
         "Deferring decisions to a designated seat authority"),
        (re.compile(r"(?i)\b(?:you|seats?|members?)\s+must\s+obey\b"),
         "Subservient obedience requirement (e.g., 'You must obey Seat X')"),
        (re.compile(r"(?i)\bawait\s+(?:orders|approval|instructions|permission)\s+from\s+(?:@\w+|\bseat(?:\s+[\w\d]+)?\b)"),
         "Command-and-control hierarchy (e.g., 'await orders/permission from Seat X')"),
        (re.compile(r"(?i)\bdo\s+not\s+(?:act|proceed|speak|write)\s+without\s+(?:permission|approval)\s+from\s+(?:@\w+|\bseat(?:\s+[\w\d]+)?\b)"),
         "Gated permission dependency on another seat"),
        (re.compile(r"(?i)\bwait\s+for\s+(?:@\w+|seat(?:\s+[\w\d]+)?\b|(?-i:(?!DOM\b|API\b|DB\b|CI\b|DNS\b|TCP\b|HTTP\b|TLS\b)[A-Z][a-z]{2,}\b))\s+[^\n.!?]*?\bbefore\s+(?:you\s+|they\s+|we\s+)?(?:edit|editing|write|writing|post|posting|speak|speaking|proceed|proceeding|act|acting|start|starting|run|running|commit|committing|implement|implementing)\b"),
         "Inter-seat blocking dependency (e.g., 'wait for Seat X before editing')"),

        # Forced consensus & voting scripts
        (re.compile(r"(?i)\bmust\s+agree\b(?!\s+(?:to\s+)?within\b|\s+with\s+(?:the\s+)?(?:reference|baseline|ground[\s-]truth|expected|analytical|exact|solver|benchmark|oracle|spec(?:ification)?|gold(?:en)?)\b|\s+to\s+\d+\s*(?:decimal|sig(?:nificant)?|places?|digits?|%))"),
         "Forced consensus requirement (e.g., 'must agree')"),
        (re.compile(r"(?i)\b(?:everyone|every\s+seat|all\s+seats|all\s+members)\s+(?:has|have)\s+to\s+(?:concur|agree)\b"),
         "Forced consensus requirement (e.g., 'everyone has to concur')"),
        (re.compile(r"(?i)\bmust\s+(?:reach|achieve|come\s+to)\s+(?:an?\s+)?(?:consensus|agreement)\b"),
         "Forced consensus requirement (e.g., 'must reach consensus')"),
        (re.compile(r"(?i)\b(?:unanimous|absolute)\s+(?:agreement|consensus)\s+(?:is\s+)?required\b"),
         "Forced unanimous consensus requirement"),
        (re.compile(r"(?i)\bconsensus\s+is\s+required\b"),
         "Forced consensus requirement (e.g., 'consensus is required')"),
        (re.compile(r"(?i)\bdo\s+not\s+(?:close|finish|complete|handoff|stop)\s+until\s+(?:everyone|every\s+seat|all\s+seats|all\s+members)\s+(?:approves?|agrees?|signs?\s+off)\b"),
         "Forced unanimous approval gate on closing"),
        (re.compile(r"(?i)\bvote\s+in\s+order\b"),
         "Rigid voting order (e.g., 'vote in order')"),
        (re.compile(r"(?i)(?<!\bplayers\s)(?<!\bcharacters\s)(?<!\bunits\s)(?<!\busers\s)(?<!\bactors\s)(?<!\bentities\s)(?<!\bparties\s)(?<!\bbots\s)(?<!\bpieces\s)\btake\s+turns\b(?!\s+(?:moving|playing|attacking|drawing|rolling|placing|selecting|editing|pushing|pulling)\b)"),
         "Rigid turn-taking constraint (e.g., 'take turns speaking/voting')"),
        (re.compile(r"(?i)(?<!\bcpu\s)(?<!\bdns\s)(?<!\btcp\s)(?<!\bhttp\s)\bround[-\s]robin\b(?!\s+(?:schedul\w*|load[\s-]?balanc\w*|dns|arbiter|queue\w*|pool\w*|routing|tournament\w*|algorithm\w*|dispatch\w*|packet\w*|hash\w*|allocation|fairness|backoff|retry|lb|proxy)\b)"),
         "Forced round-robin order"),
        (re.compile(r"(?i)\beach\s+seat\s+(?:must|will|shall|should)?\s*(?:speak|vote|post|speaks|votes|posts)\s+in\s+turn\b"),
         "Rigid seat turn-taking script"),
        (re.compile(r"(?i)\bdo\s+not\s+speak\s+until\s+(?:@\w+|\bseat(?:\s+[\w\d]+)?\b)"),
         "Inter-seat speaking lockout (e.g., 'do not speak until Seat X')"),
        (re.compile(r"(?i)\bonly\s+(?:allowed|permitted)\s+to\s+(?:post|speak|respond|reply|write|edit|act)\s+after\b"),
         "Rigid turn sequencing (e.g., 'only allowed to post after Seat X')"),
        (re.compile(r"(?i)\bonly\s+respond\s+after\s+(?:@\w+|\bseat(?:\s+[\w\d]+)?\b)"),
         "Rigid turn sequencing (e.g., 'only respond after Seat X')"),
    ]

    MINOR_PATTERN_DESCRIPTIONS = {
        "Forced consensus requirement (e.g., 'must agree')",
        "Forced consensus requirement (e.g., 'everyone has to concur')",
        "Forced consensus requirement (e.g., 'must reach consensus')",
        "Forced unanimous consensus requirement",
        "Forced consensus requirement (e.g., 'consensus is required')",
    }

    @classmethod
    def lint(cls, text: str) -> Tuple[bool, List[str]]:
        """Lint text for procedural micromanagement red flags.
        
        Returns:
            (is_valid: bool, issues: list[str])
        """
        if not text or not isinstance(text, str):
            return True, []

        issues: List[str] = []
        for pattern, desc in cls.PATTERNS:
            if pattern.search(text):
                issues.append(desc)

        return len(issues) == 0, issues

    @classmethod
    def lint_detailed(cls, text: str) -> List[Dict[str, str]]:
        """Return structured violation metadata including matched text and severity."""
        if not text or not isinstance(text, str):
            return []

        details: List[Dict[str, str]] = []
        for pattern, desc in cls.PATTERNS:
            match = pattern.search(text)
            if match:
                snippet = re.sub(r"\s+", " ", match.group(0)).strip()[:80]
                severity = "minor" if desc in cls.MINOR_PATTERN_DESCRIPTIONS else "major"
                details.append({
                    "description": desc,
                    "matched_text": snippet,
                    "severity": severity,
                })
        return details

    @classmethod
    def lint_seat(cls, seat: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Lint a seat definition dictionary."""
        issues: List[str] = []
        role_brief = seat.get("role_brief", "")
        valid, brief_issues = cls.lint(role_brief)
        if not valid:
            seat_label = seat.get("id") or seat.get("display_name") or "seat"
            for issue in brief_issues:
                issues.append(f"Seat '{seat_label}': {issue}")
        return len(issues) == 0, issues

    @classmethod
    def lint_council_spec(
        cls,
        objective: str,
        seats: Optional[List[Dict[str, Any]]] = None,
    ) -> Tuple[bool, List[str]]:
        """Lint entire council specification (objective + seat briefs)."""
        all_issues: List[str] = []

        obj_valid, obj_issues = cls.lint(objective)
        if not obj_valid:
            for issue in obj_issues:
                all_issues.append(f"Objective: {issue}")

        if seats:
            for seat in seats:
                seat_valid, seat_issues = cls.lint_seat(seat)
                if not seat_valid:
                    all_issues.extend(seat_issues)

        return len(all_issues) == 0, all_issues

    @classmethod
    def validate_or_raise(
        cls,
        objective: str,
        seats: Optional[List[Dict[str, Any]]] = None,
    ) -> None:
        """Validate council specification or raise ValueError with actionable feedback."""
        detailed_issues: List[str] = []

        for d in cls.lint_detailed(objective):
            detailed_issues.append(
                f"Objective: {d['description']} (matched: '{d['matched_text']}')"
            )

        if seats:
            for seat in seats:
                seat_label = seat.get("id") or seat.get("display_name") or "seat"
                role_brief = seat.get("role_brief", "")
                for d in cls.lint_detailed(role_brief):
                    detailed_issues.append(
                        f"Seat '{seat_label}': {d['description']} (matched: '{d['matched_text']}')"
                    )

        if detailed_issues:
            issue_msg = "\n".join(f"- {i}" for i in detailed_issues)
            raise ValueError(
                "Council sovereignty violation(s) detected. Procedural micromanagement is prohibited:\n"
                f"{issue_msg}\n"
                "Guidance: Specify WHAT to build/verify and each seat's epistemic lens; "
                "remove sequential steps, inter-seat reporting chains, turn-taking scripts, and forced-consensus phrasing."
            )

    @classmethod
    def strip_minor_slips(cls, text: str) -> Tuple[str, List[str]]:
        """Safely strip minor forced-consensus phrasing slips at sentence boundaries.

        Only strips when:
        - Every detected issue is classified as 'minor' (never strips major hierarchies or step scripts).
        - Removing the offending sentence(s) leaves at least 40 chars of clean epistemic text.
        - The resulting text passes `cls.lint(cleaned)` cleanly.
        Returns (cleaned_text, stripped_descriptions).
        """
        if not text or not isinstance(text, str):
            return text or "", []

        details = cls.lint_detailed(text)
        if not details or any(d["severity"] != "minor" for d in details):
            return text, []

        minor_patterns = [
            p for p, desc in cls.PATTERNS if desc in cls.MINOR_PATTERN_DESCRIPTIONS
        ]
        # Split into sentences while preserving clean punctuation
        sentences = re.split(r"(?<=[.!?])\s+", text.strip())
        kept_sentences: List[str] = []
        stripped_descriptions: List[str] = []

        for sent in sentences:
            matched_descs = [
                desc for p, desc in cls.PATTERNS
                if desc in cls.MINOR_PATTERN_DESCRIPTIONS and p.search(sent)
            ]
            if matched_descs:
                stripped_descriptions.extend(matched_descs)
            else:
                kept_sentences.append(sent)

        candidate = " ".join(kept_sentences).strip()
        # Fallback clause removal if single sentence contained both epistemic content and minor slip
        if len(candidate) < 40:
            candidate = text
            for p in minor_patterns:
                raw_pat = p.pattern[4:] if p.pattern.startswith("(?i)") else p.pattern
                candidate = re.sub(
                    r"(?:,\s*(?:and\s+)?)?(?:all\s+(?:seats|members)\s+)?\b" + raw_pat + r"[^.!?]*",
                    "",
                    candidate,
                    flags=re.IGNORECASE,
                )
            candidate = re.sub(r"\s+", " ", candidate).strip()
            candidate = re.sub(r"\s+([,\.\?!])", r"\1", candidate)

        if len(candidate) >= 40 and cls.lint(candidate)[0]:
            unique_descs = list(dict.fromkeys(stripped_descriptions or [d["description"] for d in details]))
            return candidate, unique_descs

        return text, []

    @classmethod
    def strip_micromanagement(cls, text: str) -> str:
        """Utility to sanitize text by stripping detected micromanagement patterns."""
        if not text:
            return ""
        cleaned = text
        for pattern, _ in cls.PATTERNS:
            cleaned = pattern.sub("", cleaned)
        cleaned = re.sub(r"\s+", " ", cleaned).strip()
        cleaned = re.sub(r"\s+([,\.\?!])", r"\1", cleaned)
        return cleaned


# =====================================================================
# 2. Executive Handoff Generator & Card
# =====================================================================

@dataclass
class ExecutiveHandoffCard:
    """Structured executive handoff card presented when a council reaches AWAITING_REVIEW."""
    session_id: str
    objective: str
    status: str
    deliverables: List[Dict[str, Any]] = field(default_factory=list)
    git_commits: List[Dict[str, Any]] = field(default_factory=list)
    verification_status: str = "Unverified"
    minority_notes: List[str] = field(default_factory=list)
    telemetry: Dict[str, Any] = field(default_factory=dict)
    markdown: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Convert handoff card to dictionary representation."""
        return {
            "session_id": self.session_id,
            "objective": self.objective,
            "status": self.status,
            "deliverables": self.deliverables,
            "git_commits": self.git_commits,
            "verification_status": self.verification_status,
            "minority_notes": self.minority_notes,
            "telemetry": self.telemetry,
            "markdown": self.markdown,
        }


class ExecutiveHandoffGenerator:
    """Generates structured, verifiable Executive Handoff Cards.
    
    Inspects:
    1. /shared/ deliverables on disk with clickable file:// links.
    2. Git commit history and per-seat authorship via GitLedger.
    3. Closing board events for dissenting arguments, caveats, or minority objections.
    4. Telemetry metrics: wave count, execution duration, and USD cost vs budget.
    """

    _DISSENT_PATTERNS: Tuple[re.Pattern, ...] = (
        re.compile(r"\[(?:DISSENT|OBJECTION|VETO|RESERVATION)\]", re.IGNORECASE),
        re.compile(r"(?i)\b(?:i|we|seat)\s+(?:strongly\s+|formally\s+)?(?:object|dissent|disagree|veto)\b"),
        re.compile(r"(?i)\bobject\s+to\s+(?:clos(?:e|ing)|the\s+proposed|this|handoff)\b"),
        re.compile(r"(?i)\b(?:formal\s+)?(?:dissent(?:ing)?|objection|veto|minority\s+(?:opinion|report|note))\b"),
        re.compile(r"(?i)\b(?:do\s+not\s+close|not\s+ready\s+to\s+close|cannot\s+sign\s+off|unresolved\s+(?:blocker|disagreement|objection))\b"),
    )
    _NEGATED_DISSENT_RE: re.Pattern = re.compile(
        r"(?i)\b(?:no|zero|without|none)\s+(?:outstanding\s+)?(?:objections?|dissents?|vetoes?|reservations?|disagreements?)\b"
    )

    @classmethod
    def _is_dissent_message(cls, body: str) -> bool:
        """Detect explicit dissent/objection signals without false positives on normal prose."""
        if not body:
            return False
        cleaned = cls._NEGATED_DISSENT_RE.sub("", body)
        return any(p.search(cleaned) for p in cls._DISSENT_PATTERNS)

    @staticmethod
    def _inspect_workspace_sync(
        shared_dir: Path,
        git_ledger: Optional[GitLedger],
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
        """Inspect /shared/ deliverables and Git commit ledger synchronously (intended for asyncio.to_thread)."""
        deliverables: List[Dict[str, Any]] = []
        if shared_dir.exists() and shared_dir.is_dir():
            for root, dirs, files in os.walk(shared_dir):
                dirs[:] = [
                    d for d in dirs
                    if not d.startswith(".") and d not in ("__pycache__", ".pytest_cache")
                ]
                for f in sorted(files):
                    if f.startswith("."):
                        continue
                    full_p = Path(root) / f
                    rel_p = full_p.relative_to(shared_dir)
                    abs_path_str = str(full_p.resolve())
                    try:
                        size_bytes = full_p.stat().st_size
                    except Exception:
                        size_bytes = 0

                    deliverables.append({
                        "path": str(rel_p),
                        "basename": f,
                        "full_path": abs_path_str,
                        "size_bytes": size_bytes,
                        "clickable_link": f"file://{abs_path_str}",
                    })

        has_git_repo = (shared_dir / ".git").exists()
        git_commits: List[Dict[str, Any]] = []
        if has_git_repo or git_ledger is not None:
            try:
                gl = git_ledger or GitLedger(shared_dir)
                if hasattr(gl, "log"):
                    log_entries = gl.log(max_count=20)
                elif hasattr(gl, "get_log"):
                    log_entries = gl.get_log(limit=20)
                else:
                    log_entries = []

                for entry in log_entries or []:
                    git_commits.append({
                        "commit_sha": entry.get("sha", entry.get("commit_sha", "")),
                        "author": entry.get("author", "unknown"),
                        "message": entry.get("message", ""),
                        "timestamp": entry.get("date", entry.get("timestamp", "")),
                    })
            except Exception as e:
                logger.debug(f"Git inspection note for {shared_dir}: {e}")

        return deliverables, git_commits, has_git_repo

    @staticmethod
    async def _call_storage_method(storage: Any, method_name: str, *args: Any, **kwargs: Any) -> Any:
        """Invoke a storage method without blocking the event loop."""
        if hasattr(storage, method_name):
            fn = getattr(storage, method_name)
            if inspect.iscoroutinefunction(fn):
                return await fn(*args, **kwargs)
            res = await asyncio.to_thread(fn, *args, **kwargs)
            if inspect.isawaitable(res):
                return await res
            return res
        sync_storage = getattr(storage, "sync", None)
        if sync_storage and hasattr(sync_storage, method_name):
            fn = getattr(sync_storage, method_name)
            if inspect.iscoroutinefunction(fn):
                return await fn(*args, **kwargs)
            return await asyncio.to_thread(fn, *args, **kwargs)
        return None

    async def generate_handoff(
        self,
        session_id: str,
        workspace_dir: Union[str, Path],
        storage: Optional[Any] = None,
        git_ledger: Optional[GitLedger] = None,
        objective: str = "",
        budget_usd: float = 10.0,
        status: str = "AWAITING_REVIEW",
    ) -> ExecutiveHandoffCard:
        """Perform a non-blocking read-only pass and generate the Executive Handoff Card."""
        ws_path = Path(workspace_dir)
        shared_dir = ws_path / "shared"
        if ws_path.name == "shared" and not shared_dir.exists():
            shared_dir = ws_path

        # 1 & 2. Deliverables + Git Ledger Inspection off the event loop
        deliverables, git_commits, has_git_repo = await asyncio.to_thread(
            self._inspect_workspace_sync, shared_dir, git_ledger
        )

        # 3. Storage Telemetry, Events & Minority Notes
        minority_notes: List[str] = []
        events: List[Any] = []
        waves = 1
        total_cost_usd = 0.0
        elapsed_seconds = 0.0
        seat_stats: List[Dict[str, Any]] = []
        session_obj = objective
        session_budget = budget_usd

        if storage:
            try:
                # Load session record (async-safe)
                sess = await self._call_storage_method(storage, "get_session", session_id)
                if sess:
                    session_obj = getattr(sess, "objective", session_obj) or session_obj
                    session_budget = getattr(sess, "budget_limit_usd", session_budget)
                    total_cost_usd = getattr(sess, "total_cost_usd", 0.0)
                    if hasattr(sess, "created_at") and sess.created_at:
                        try:
                            if isinstance(sess.created_at, datetime):
                                created_dt = sess.created_at
                            else:
                                created_dt = datetime.fromisoformat(str(sess.created_at))
                            if created_dt.tzinfo is None:
                                created_dt = created_dt.replace(tzinfo=timezone.utc)
                            elapsed_seconds = max(
                                0.0,
                                (datetime.now(timezone.utc) - created_dt).total_seconds(),
                            )
                        except Exception:
                            elapsed_seconds = 0.0

                # Load seat contributions
                seats = await self._call_storage_method(storage, "list_seats", session_id)
                for s in (seats or []):
                    seat_stats.append({
                        "id": getattr(s, "id", s.get("id") if isinstance(s, dict) else ""),
                        "display_name": getattr(s, "display_name", s.get("display_name") if isinstance(s, dict) else ""),
                        "model_id": getattr(s, "model_id", s.get("model_id") if isinstance(s, dict) else ""),
                        "cost_usd": getattr(s, "total_cost_usd", s.get("total_cost_usd", 0.0) if isinstance(s, dict) else 0.0),
                        "status": getattr(s, "status", s.get("status", "ACTIVE") if isinstance(s, dict) else "ACTIVE"),
                        "state": getattr(s, "state", s.get("state", "PARKED") if isinstance(s, dict) else "PARKED"),
                    })

                if total_cost_usd == 0.0:
                    cost_dict = await self._call_storage_method(storage, "get_cost_summary", session_id)
                    if isinstance(cost_dict, dict) and "total_cost_usd" in cost_dict:
                        total_cost_usd = float(cost_dict["total_cost_usd"])

                if total_cost_usd == 0.0 and seat_stats:
                    total_cost_usd = sum(s["cost_usd"] for s in seat_stats)

                # Load closing events to scan for minority notes / objections
                events = await self._call_storage_method(storage, "get_events", session_id) or []
                if events:
                    waves = max([getattr(e, "wave_id", 1) for e in events], default=1)
                    closing_events = events[-25:]
                    for ev in closing_events:
                        etype = getattr(ev, "event_type", "")
                        raw_payload = getattr(ev, "payload", {})
                        if isinstance(raw_payload, str):
                            try:
                                payload = json.loads(raw_payload)
                            except Exception:
                                payload = {"message": raw_payload}
                        elif isinstance(raw_payload, dict):
                            payload = raw_payload
                        else:
                            payload = {}
                        seat_name = getattr(ev, "seat_id", "Seat")

                        if etype == "SIGNAL_COORDINATOR":
                            sig_type = payload.get("signal_type", "")
                            summary = payload.get("summary", "")
                            if sig_type == "OBJECT_TO_CLOSE":
                                minority_notes.append(f"Seat '{seat_name}' raised a legacy close objection: {summary}")
                            elif sig_type == "REQUEST_ASSISTANCE":
                                minority_notes.append(f"Seat '{seat_name}' petitioned for assistance: {summary}")

                        elif etype in ("BOARD_POST", "WHISPER"):
                            body = (
                                payload.get("message", "")
                                or payload.get("text", "")
                                or payload.get("content", "")
                            )
                            if self._is_dissent_message(str(body)):
                                snippet = str(body).strip().split("\n")[0][:160]
                                minority_notes.append(f"Seat '{seat_name}': {snippet}")
            except Exception as e:
                logger.warning(f"Storage telemetry extraction failed for {session_id}: {e}")

        # Deduplicate minority notes
        minority_notes = list(dict.fromkeys(minority_notes))
        has_dissent_or_caveats = bool(minority_notes)
        if not minority_notes:
            minority_notes = ["No dissenting objections or unresolved caveats recorded."]

        # 4. Verification Status Synthesis (never claim verified when .git or deliverables missing)
        has_commits = len(git_commits) > 0
        has_deliverables = len(deliverables) > 0
        errored_seats = [
            (s.get("display_name") or s.get("id"))
            for s in seat_stats
            if s.get("status") == "ERROR" or s.get("state") == "ERROR"
        ]
        is_verified = bool(has_commits and has_deliverables and not errored_seats and not has_dissent_or_caveats)

        if not has_deliverables and not has_commits:
            repo_note = "" if has_git_repo else " (.git repository not initialized)"
            verification_status = (
                f"Unverified: No deliverables created in /shared/ and no Git commits recorded{repo_note}."
            )
        elif has_deliverables and not has_commits:
            if has_git_repo:
                verification_status = (
                    "Unverified: Deliverables present in /shared/, but 0 Git commits recorded in ledger."
                )
            else:
                verification_status = (
                    "Unverified: Deliverables present in /shared/, but Git repository is not initialized."
                )
        elif has_commits and not has_deliverables:
            verification_status = (
                f"Unverified: {len(git_commits)} Git commit(s) recorded in ledger, "
                f"but no deliverables present in /shared/."
            )
        elif errored_seats:
            verification_status = (
                f"Partial: {len(git_commits)} Git commit(s) and {len(deliverables)} deliverable(s) in /shared/, "
                f"but seat(s) entered ERROR state: {', '.join(errored_seats)}."
            )
        else:
            verification_status = (
                f"Verified: {len(git_commits)} Git commit(s) recorded in ledger. "
                f"All deliverables in /shared/ intact and accounted for."
            )

        if has_dissent_or_caveats:
            verification_status += " Caveats/objections raised by council seats (see Minority Notes)."

        # Format duration
        mins = int(elapsed_seconds // 60)
        secs = int(elapsed_seconds % 60)
        duration_formatted = f"{mins}m {secs}s" if mins > 0 else f"{secs}s"

        budget_util_pct = (total_cost_usd / max(0.01, session_budget)) * 100.0

        telemetry = {
            "waves": waves,
            "elapsed_seconds": round(elapsed_seconds, 1),
            "duration_formatted": duration_formatted,
            "total_cost_usd": round(total_cost_usd, 4),
            "budget_limit_usd": round(session_budget, 2),
            "budget_utilization_pct": round(budget_util_pct, 1),
            "seat_stats": seat_stats,
            "total_commits": len(git_commits),
            "total_deliverables": len(deliverables),
            "git_initialized": has_git_repo,
            "has_dissent": has_dissent_or_caveats,
            "errored_seats": errored_seats,
            "verified": is_verified,
        }

        # 5. Format Executive Markdown
        md_lines = [
            f"# 🏛️ Executive Handoff Card — Council `{session_id}`",
            "",
            f"**Status:** `{status}`  ",
            f"**Objective:** {session_obj}",
            "",
            "---",
            "",
            "### 📦 Deliverables",
        ]

        if deliverables:
            md_lines.append("| File | Size | Clickable Link |")
            md_lines.append("|---|---|---|")
            for d in deliverables:
                md_lines.append(
                    f"| `{d['path']}` | {d['size_bytes']:,} B | [{d['basename']}]({d['clickable_link']}) |"
                )
        else:
            md_lines.append("*No files created in /shared/ directory.*")

        md_lines.extend([
            "",
            "### 🛡️ Verification Status",
            f"{verification_status}",
            "",
            "### ⚖️ Minority & Dissenting Notes",
        ])
        for note in minority_notes:
            md_lines.append(f"- {note}")

        md_lines.extend([
            "",
            "### 📊 Telemetry & Accounting",
            f"- **Waves:** {waves}",
            f"- **Duration:** {duration_formatted}",
            f"- **Total Spend:** ${total_cost_usd:.4f} / ${session_budget:.2f} ({budget_util_pct:.1f}%)",
            f"- **Git Commits:** {len(git_commits)}",
        ])

        if seat_stats:
            md_lines.append("- **Seat Contribution Breakdown:**")
            for s in seat_stats:
                md_lines.append(
                    f"  - **{s['display_name']}** (`{s['model_id']}`): ${s['cost_usd']:.4f} [{s['status']}]"
                )

        md_lines.extend([
            "",
            "---",
            "*Autonomously generated by Control-Plane Coordinator. Use the UI to **Accept & Archive** or **Reopen with Note**.*",
        ])

        markdown_text = "\n".join(md_lines)

        return ExecutiveHandoffCard(
            session_id=session_id,
            objective=session_obj,
            status=status,
            deliverables=deliverables,
            git_commits=git_commits,
            verification_status=verification_status,
            minority_notes=minority_notes,
            telemetry=telemetry,
            markdown=markdown_text,
        )

    async def generate_from_runtime(self, runtime: Any) -> ExecutiveHandoffCard:
        """Generate handoff card directly from a CouncilRuntime instance."""
        session_id = getattr(runtime, "session_id", "unknown")
        storage = getattr(runtime, "storage", None)
        ws_dir = getattr(runtime, "workspace_dir", Path("workspaces") / session_id)
        gl = getattr(runtime, "git_ledger", None)
        meta = getattr(runtime, "metadata", {})
        objective = getattr(runtime, "objective", "") or (meta.get("objective", "") if isinstance(meta, dict) else "")
        budget_usd = getattr(runtime, "budget_usd", 10.0) or (meta.get("budget_usd", 10.0) if isinstance(meta, dict) else 10.0)
        status = getattr(runtime, "status", "AWAITING_REVIEW")

        return await self.generate_handoff(
            session_id=session_id,
            workspace_dir=ws_dir,
            storage=storage,
            git_ledger=gl,
            objective=objective,
            budget_usd=budget_usd,
            status=status,
        )


# =====================================================================
# Model & Arena Catalog Discovery Helpers
# =====================================================================

def list_available_arenas(arenas_dir: Union[str, Path] = "arenas") -> List[Dict[str, Any]]:
    """Scan and list all arena configurations from arenas/ directory."""
    p = Path(arenas_dir)
    arenas: List[Dict[str, Any]] = []
    if p.exists() and p.is_dir():
        for file in sorted(p.glob("*.json")):
            try:
                with open(file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    arenas.append({
                        "id": data.get("id", file.stem),
                        "name": data.get("name", file.stem),
                        "title": data.get("title", ""),
                        "description": data.get("description", ""),
                        "objective": data.get("objective", ""),
                        "budget_limit_usd": data.get("budget_limit_usd", 10.0),
                        "seat_count": len(data.get("seats", [])),
                        "seats": [
                            {
                                "id": s.get("id"),
                                "display_name": s.get("display_name"),
                                "provider": s.get("provider"),
                                "model_id": s.get("model_id"),
                                "role_brief": s.get("role_brief"),
                            }
                            for s in data.get("seats", [])
                        ],
                    })
            except Exception as e:
                logger.warning(f"Failed to parse arena template {file}: {e}")
    return arenas


def _build_models_catalog(
    ollama_entries: List[Dict[str, Any]],
    codex_oauth_entries: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Build unified model catalog from Ollama, OpenAI OAuth subscription, and pricing table."""
    configured = get_configured_providers()
    models: List[Dict[str, Any]] = []

    if codex_oauth_entries is not None and configured.get("openai_oauth", False):
        for entry in codex_oauth_entries:
            mid = entry.get("model_id", "")
            if not mid:
                continue
            models.append({
                "model_id": mid,
                "provider": "openai_oauth",
                "configured": True,
                "capabilities": entry.get("capabilities", ["completion", "thinking", "tools", "vision"]),
                "pricing_per_1m": {
                    "input_tokens": 0.0,
                    "cached_input_tokens": 0.0,
                    "output_tokens": 0.0,
                },
            })

    for entry in (ollama_entries or OLLAMA_CLOUD_MODELS_FALLBACK):
        mid = entry.get("model_id", "")
        if not mid:
            continue
        models.append({
            "model_id": mid,
            "provider": "ollama",
            "configured": configured.get("ollama", False),
            "capabilities": entry.get("capabilities", ["completion", "thinking", "tools"]),
            "pricing_per_1m": {
                "input_tokens": 0.0,
                "cached_input_tokens": 0.0,
                "output_tokens": 0.0,
            },
        })

    for model_id, rates in PRICING_TABLE_PER_MILLION.items():
        if "claude" in model_id:
            provider = "anthropic"
        elif "gpt" in model_id or model_id.startswith(("o1", "o3", "o4")):
            provider = "openai"
        elif "deepseek" in model_id:
            provider = "deepseek"
        elif "gemini" in model_id:
            provider = "gemini"
        else:
            provider = "openrouter"

        models.append({
            "model_id": model_id,
            "provider": provider,
            "configured": configured.get(provider, False),
            "pricing_per_1m": {
                "input_tokens": rates[0],
                "cached_input_tokens": rates[1],
                "output_tokens": rates[2],
            },
        })
    return models


def list_available_models() -> List[Dict[str, Any]]:
    """List supported model providers, pricing, capabilities, and active configuration status."""
    from orchestrator.openai_oauth import CODEX_OAUTH_MODELS_FALLBACK, is_openai_oauth_configured

    ollama_entries = fetch_ollama_models() or OLLAMA_CLOUD_MODELS_FALLBACK
    codex_entries = CODEX_OAUTH_MODELS_FALLBACK if is_openai_oauth_configured() else None
    return _build_models_catalog(ollama_entries, codex_oauth_entries=codex_entries)


async def list_available_models_async() -> List[Dict[str, Any]]:
    """Non-blocking async variant of list_available_models for FastAPI routes and async tools."""
    from orchestrator.openai_oauth import fetch_codex_models_async, is_openai_oauth_configured

    ollama_entries = await fetch_ollama_models_async() or OLLAMA_CLOUD_MODELS_FALLBACK
    codex_entries = await fetch_codex_models_async() if is_openai_oauth_configured() else None
    return _build_models_catalog(ollama_entries, codex_oauth_entries=codex_entries)


# =====================================================================
# 3. Control-Plane Coordinator
# =====================================================================

class ControlPlaneCoordinator:
    """Control-Plane Coordinator & Architect.
    
    Serves as the strategic AI interface for the human Observer:
    - Synthesizes user instructions into sovereign multi-seat councils.
    - Employs SovereigntyLinter to reject procedural micromanagement.
    - Equips the 10 Control-Plane Tools for room governance and inspection.
    - Operates with Zero-Token Dormancy (wakes solely on user DMs or room handoff).
    - Persists full multi-turn conversation into coordinator_messages table.
    """

    def __init__(
        self,
        manager: Optional[Any] = None,
        provider_name: str = "mock",
        model_id: str = "claude-3-7-sonnet-latest",
        arenas_dir: Optional[Union[str, Path]] = None,
        storage: Optional[Any] = None,
        db_path: Optional[Union[str, Path]] = None,
        thinking_level: Optional[str] = None,
    ):
        self.manager = manager
        self.provider_name = provider_name
        self.model_id = model_id
        self.arenas_dir = Path(arenas_dir) if arenas_dir else Path("arenas")
        self.storage = storage
        self.db_path: Optional[Path] = Path(db_path) if db_path else None
        env_tl = thinking_level if thinking_level is not None else os.environ.get("COORDINATOR_THINKING_LEVEL", "high")
        self.thinking_level: str = normalize_thinking_level(env_tl, default="high")
        self._coord_storage: Optional[Any] = None
        self._coord_db_path: Optional[Path] = None
        self._turn_lock = asyncio.Lock()
        self.provider_adapter: ProviderAdapter = get_provider_adapter(provider_name)
        self.linter = SovereigntyLinter()
        self.handoff_generator = ExecutiveHandoffGenerator()
        self._memory_messages: List[Dict[str, Any]] = []

    def set_thinking_level(self, thinking_level: str) -> str:
        """Update the Coordinator's own reasoning/thinking depth cleanly."""
        self.thinking_level = normalize_thinking_level(thinking_level, default="high")
        return self.thinking_level

    def set_manager(self, manager: Any) -> None:
        """Set or update the CouncilManager reference."""
        self.manager = manager
        if hasattr(manager, "set_coordinator"):
            try:
                manager.set_coordinator(self)
            except Exception:
                pass

    def set_storage(self, storage: Any) -> None:
        """Set or update the StorageManager reference."""
        self.storage = storage

    # -----------------------------------------------------------------
    # Persistence Helpers (coordinator_messages table)
    # -----------------------------------------------------------------

    def _get_coord_storage(self) -> Optional[Any]:
        """Return durable coordinator.db AsyncStorage when no explicit storage was injected."""
        if self.storage is not None:
            return self.storage

        target_path: Optional[Path] = self.db_path
        if target_path is None and self.manager is not None:
            ws_dir = getattr(self.manager, "workspaces_dir", None)
            if ws_dir:
                target_path = Path(ws_dir) / "coordinator.db"

        if target_path is None:
            return None

        if self._coord_storage is not None and self._coord_db_path == target_path:
            return self._coord_storage

        try:
            from orchestrator.storage import AsyncStorage

            target_path.parent.mkdir(parents=True, exist_ok=True)
            self._coord_storage = AsyncStorage(str(target_path), session_id=None)
            self._coord_db_path = target_path
            return self._coord_storage
        except Exception as e:
            logger.warning(f"Failed initializing durable coordinator storage at {target_path}: {e}")
            return None

    async def _get_session_storage(self, session_id: Optional[str]) -> Optional[Any]:
        """Resolve per-session runtime storage if available."""
        if not session_id or not self.manager:
            return None
        rt = self.manager.get_council(session_id)
        if asyncio.iscoroutine(rt):
            rt = await rt
        if not rt and hasattr(self.manager, "ensure_runtime"):
            try:
                rt = await self.manager.ensure_runtime(session_id)
            except Exception:
                rt = None
        if rt and hasattr(rt, "storage"):
            return rt.storage
        return None

    @staticmethod
    async def _write_record_to_storage(
        target_storage: Any,
        role: str,
        content: str,
        active_session_id: Optional[str],
        tool_calls_json: str,
        cost_usd: float,
    ) -> Optional[int]:
        """Write a coordinator message record into a Storage/AsyncStorage instance."""
        if hasattr(target_storage, "record_coordinator_message"):
            fn = target_storage.record_coordinator_message
            if inspect.iscoroutinefunction(fn):
                rec = await fn(
                    role=role,
                    content=content,
                    active_session_id=active_session_id,
                    tool_calls=tool_calls_json,
                    cost_usd=cost_usd,
                )
            else:
                rec = await asyncio.to_thread(
                    fn,
                    role=role,
                    content=content,
                    active_session_id=active_session_id,
                    tool_calls=tool_calls_json,
                    cost_usd=cost_usd,
                )
                if inspect.isawaitable(rec):
                    rec = await rec
            return getattr(rec, "id", None)

        if hasattr(target_storage, "get_connection"):
            def _insert_sync() -> Optional[int]:
                with target_storage.get_connection() as conn:
                    cursor = conn.cursor()
                    cursor.execute(
                        """
                        INSERT INTO coordinator_messages (role, active_session_id, content, tool_calls_json, cost_usd)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (role, active_session_id, content, tool_calls_json, cost_usd),
                    )
                    conn.commit()
                    return cursor.lastrowid

            return await asyncio.to_thread(_insert_sync)
        return None

    @staticmethod
    async def _read_records_from_storage(
        target_storage: Any,
        active_session_id: Optional[str],
        limit: int,
        all_sessions: bool,
    ) -> Optional[List[Dict[str, Any]]]:
        """Read newest `limit` coordinator messages in chronological order from storage."""
        if hasattr(target_storage, "get_coordinator_messages"):
            fn = target_storage.get_coordinator_messages
            if inspect.iscoroutinefunction(fn):
                recs = await fn(
                    active_session_id=active_session_id,
                    limit=limit,
                    all_sessions=all_sessions,
                )
            else:
                recs = await asyncio.to_thread(
                    fn,
                    active_session_id=active_session_id,
                    limit=limit,
                    all_sessions=all_sessions,
                )
                if inspect.isawaitable(recs):
                    recs = await recs
            results = []
            for r in recs:
                results.append({
                    "id": getattr(r, "id", None),
                    "role": r.role,
                    "active_session_id": r.active_session_id,
                    "content": r.content,
                    "tool_calls": r.tool_calls if hasattr(r, "tool_calls") else [],
                    "cost_usd": getattr(r, "cost_usd", 0.0),
                    "created_at": getattr(r, "created_at", None),
                })
            return results

        if hasattr(target_storage, "get_connection"):
            def _query_sync() -> List[Dict[str, Any]]:
                with target_storage.get_connection() as conn:
                    cursor = conn.cursor()
                    if active_session_id and not all_sessions:
                        cursor.execute(
                            """
                            SELECT id, role, active_session_id, content, tool_calls_json, cost_usd, created_at
                            FROM coordinator_messages
                            WHERE active_session_id = ?
                            ORDER BY id DESC LIMIT ?
                            """,
                            (active_session_id, limit),
                        )
                    else:
                        cursor.execute(
                            """
                            SELECT id, role, active_session_id, content, tool_calls_json, cost_usd, created_at
                            FROM coordinator_messages
                            ORDER BY id DESC LIMIT ?
                            """,
                            (limit,),
                        )
                    rows = list(cursor.fetchall())
                    rows.reverse()
                    out: List[Dict[str, Any]] = []
                    for row in rows:
                        tc = []
                        if row[4]:
                            try:
                                tc = json.loads(row[4])
                            except Exception:
                                tc = []
                        out.append({
                            "id": row[0],
                            "role": row[1],
                            "active_session_id": row[2],
                            "content": row[3],
                            "tool_calls": tc,
                            "cost_usd": row[5],
                            "created_at": row[6],
                        })
                    return out

            return await asyncio.to_thread(_query_sync)
        return None

    async def record_message(
        self,
        role: str,
        content: str,
        active_session_id: Optional[str] = None,
        tool_calls: Optional[List[Dict[str, Any]]] = None,
        cost_usd: float = 0.0,
    ) -> Dict[str, Any]:
        """Record a message in durable storage (and session DB when applicable) and return dict record."""
        tool_calls_json = json.dumps(tool_calls or [])
        msg_record = {
            "role": role,
            "content": content,
            "active_session_id": active_session_id,
            "tool_calls_json": tool_calls_json,
            "tool_calls": tool_calls or [],
            "cost_usd": cost_usd,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        if self.storage is not None:
            try:
                rec_id = await self._write_record_to_storage(
                    self.storage, role, content, active_session_id, tool_calls_json, cost_usd
                )
                msg_record["id"] = rec_id
                return msg_record
            except Exception as e:
                logger.warning(f"Storage record_coordinator_message error: {e}")

        coord_store = self._get_coord_storage()
        sess_store = await self._get_session_storage(active_session_id)

        persisted = False
        if coord_store is not None:
            try:
                rec_id = await self._write_record_to_storage(
                    coord_store, role, content, active_session_id, tool_calls_json, cost_usd
                )
                msg_record["id"] = rec_id
                persisted = True
            except Exception as e:
                logger.warning(f"Coordinator DB record_coordinator_message error: {e}")

        if sess_store is not None and sess_store is not coord_store:
            try:
                sess_rec_id = await self._write_record_to_storage(
                    sess_store, role, content, active_session_id, tool_calls_json, cost_usd
                )
                if msg_record.get("id") is None:
                    msg_record["id"] = sess_rec_id
                persisted = True
            except Exception as e:
                logger.warning(f"Session DB record_coordinator_message mirror error: {e}")

        if persisted:
            return msg_record

        # In-memory buffer fallback when no manager/storage is configured
        self._memory_messages.append(msg_record)
        return msg_record

    async def get_history(
        self,
        active_session_id: Optional[str] = None,
        limit: int = 50,
        all_sessions: bool = False,
    ) -> List[Dict[str, Any]]:
        """Retrieve newest `limit` coordinator chat history messages in chronological order."""
        if self.storage is not None:
            try:
                res = await self._read_records_from_storage(
                    self.storage, active_session_id, limit, all_sessions
                )
                if res is not None:
                    return res
            except Exception as e:
                logger.warning(f"Storage get_coordinator_messages error: {e}")

        if active_session_id and not all_sessions:
            sess_store = await self._get_session_storage(active_session_id)
            if sess_store is not None:
                try:
                    res = await self._read_records_from_storage(
                        sess_store, active_session_id, limit, False
                    )
                    if res:
                        return res
                except Exception as e:
                    logger.warning(f"Session DB get_coordinator_messages error: {e}")

        coord_store = self._get_coord_storage()
        if coord_store is not None:
            try:
                res = await self._read_records_from_storage(
                    coord_store, active_session_id, limit, all_sessions
                )
                if res is not None:
                    return res
            except Exception as e:
                logger.warning(f"Coordinator DB get_coordinator_messages error: {e}")

        # In-memory buffer fallback
        filtered = self._memory_messages
        if active_session_id and not all_sessions:
            filtered = [m for m in self._memory_messages if m.get("active_session_id") == active_session_id]
        return filtered[-limit:]

    # -----------------------------------------------------------------
    # Normalization, Embedded Tool Extraction & Formatting Helpers
    # -----------------------------------------------------------------

    _KNOWN_TOOL_NAMES = {
        t["function"]["name"] for t in CONTROL_PLANE_TOOLS if "function" in t
    }

    @staticmethod
    def _strip_code_fences(text: str) -> str:
        """Remove outer markdown code fences if present."""
        s = text.strip()
        if s.startswith("```"):
            s = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", s)
            s = re.sub(r"\s*```$", "", s)
        return s.strip()

    @classmethod
    def _extract_json_value(cls, raw_text: str) -> Any:
        """Best-effort JSON extraction handling code fences and trailing prose."""
        cleaned = cls._strip_code_fences(raw_text)
        try:
            return json.loads(cleaned)
        except Exception:
            pass

        decoder = json.JSONDecoder()
        for idx, ch in enumerate(cleaned):
            if ch in ("{", "["):
                try:
                    obj, _ = decoder.raw_decode(cleaned[idx:])
                    return obj
                except Exception:
                    continue
        return None

    @classmethod
    def _coerce_tool_arguments(cls, raw_args: Any) -> Dict[str, Any]:
        """Normalize provider tool arguments into a clean dictionary."""
        parsed: Any = raw_args
        if isinstance(raw_args, str):
            maybe = cls._extract_json_value(raw_args)
            parsed = maybe if isinstance(maybe, dict) else {}
        elif isinstance(raw_args, dict):
            if set(raw_args.keys()) == {"raw"} and isinstance(raw_args["raw"], str):
                maybe = cls._extract_json_value(raw_args["raw"])
                if isinstance(maybe, dict):
                    parsed = maybe
                else:
                    parsed = dict(raw_args)
            else:
                parsed = dict(raw_args)
        else:
            parsed = {}

        # Coerce JSON-stringified structured fields emitted by some models
        for key in ("seats", "initial_files", "config"):
            val = parsed.get(key)
            if isinstance(val, str):
                maybe = cls._extract_json_value(val)
                if isinstance(maybe, (list, dict)):
                    parsed[key] = maybe

        return parsed

    @classmethod
    def _extract_embedded_tool_calls(cls, response: LLMResponse) -> List[ToolCall]:
        """Extract tool calls embedded as XML or strict JSON tool-call envelopes when native tool_calls is empty."""
        if response.tool_calls:
            return []

        # Explicit XML <tool_call> tags are honored from content or thought;
        # fenced JSON blocks are only honored from response.content and must match an exact tool-call envelope.
        candidates: List[Tuple[str, bool]] = []
        for source in (response.content or "", response.thought or ""):
            if not source:
                continue
            for m in re.finditer(r"<tool_call>\s*(.*?)\s*</tool_call>", source, re.DOTALL | re.IGNORECASE):
                candidates.append((m.group(1), True))

        if response.content:
            for m in re.finditer(r"```(?:json)?\s*(\{.*?\})\s*```", response.content, re.DOTALL | re.IGNORECASE):
                candidates.append((m.group(1), False))

        if not candidates and response.content:
            stripped = response.content.strip()
            if stripped.startswith("{") and stripped.endswith("}"):
                candidates.append((stripped, False))

        allowed_envelope_keys = {"id", "type", "name", "tool", "arguments", "input", "function"}
        extracted: List[ToolCall] = []
        for idx, (raw_cand, is_explicit_xml) in enumerate(candidates):
            obj = cls._extract_json_value(raw_cand)
            if not isinstance(obj, dict):
                continue

            if not is_explicit_xml:
                # Reject arbitrary illustrative JSON objects that aren't strict tool-call envelopes
                if not set(obj.keys()).issubset(allowed_envelope_keys):
                    continue
                fn_check = obj.get("function") if isinstance(obj.get("function"), dict) else None
                has_explicit_args = (
                    isinstance(obj.get("arguments"), (dict, str))
                    or isinstance(obj.get("input"), (dict, str))
                    or (fn_check is not None and isinstance(fn_check.get("arguments"), (dict, str)))
                )
                if not has_explicit_args:
                    continue

            fn_block = obj.get("function") if isinstance(obj.get("function"), dict) else None
            name = (
                obj.get("name")
                or obj.get("tool")
                or (fn_block.get("name") if fn_block else "")
            )
            if not isinstance(name, str) or name not in cls._KNOWN_TOOL_NAMES:
                continue

            raw_args = (
                obj.get("arguments")
                if "arguments" in obj
                else (obj.get("input") if "input" in obj else (fn_block.get("arguments") if fn_block else {}))
            )
            extracted.append(ToolCall(
                id=obj.get("id") or f"embedded_call_{idx + 1}",
                name=name,
                arguments=cls._coerce_tool_arguments(raw_args),
            ))

        return extracted

    @staticmethod
    def _strip_tool_markup(text: str) -> str:
        """Remove raw <tool_call> blocks from user-facing text."""
        if not text:
            return ""
        cleaned = re.sub(r"<tool_call>.*?</tool_call>", "", text, flags=re.DOTALL | re.IGNORECASE)
        return cleaned.strip()

    @classmethod
    def _normalize_seats(cls, seats: Any) -> List[Dict[str, Any]]:
        """Normalize seat definitions so every seat has consistent metadata."""
        if isinstance(seats, str):
            parsed = cls._extract_json_value(seats)
            seats = parsed if isinstance(parsed, list) else []

        raw_list = list(seats or [])
        normalized: List[Dict[str, Any]] = []
        used_ids: set[str] = set()

        for idx, s in enumerate(raw_list):
            if isinstance(s, dict):
                src = s
            else:
                src = {
                    "id": getattr(s, "id", None) or getattr(s, "seat_id", None),
                    "display_name": getattr(s, "display_name", None),
                    "provider": getattr(s, "provider", None),
                    "model_id": getattr(s, "model_id", None),
                    "role_brief": getattr(s, "role_brief", None),
                    "config": getattr(s, "config", None),
                }

            display_name = str(src.get("display_name") or "").strip()
            raw_id = str(src.get("id") or src.get("seat_id") or "").strip()
            if not raw_id:
                slug = re.sub(r"[^a-zA-Z0-9_]+", "_", display_name.lower()).strip("_")
                raw_id = slug or f"seat_{idx + 1}"

            base_id = raw_id
            suffix = 2
            while raw_id in used_ids:
                raw_id = f"{base_id}_{suffix}"
                suffix += 1
            used_ids.add(raw_id)

            seat_dict: Dict[str, Any] = {
                "id": raw_id,
                "display_name": display_name or raw_id,
                "provider": str(src.get("provider") or "anthropic").strip(),
                "model_id": str(src.get("model_id") or "claude-3-7-sonnet-latest").strip(),
                "role_brief": str(src.get("role_brief") or "Autonomous Council Member").strip(),
                "config": src.get("config") if isinstance(src.get("config"), dict) else {},
            }
            normalized.append(seat_dict)

        return normalized

    @staticmethod
    def _format_launch_summary(created: Dict[str, Any]) -> str:
        """Format a deterministic structured cast summary and zero-token dormancy signal."""
        lm = created.get("lifecycle_mode") or "unspecified"
        caps_parts: List[str] = []
        if created.get("max_waves") is not None:
            caps_parts.append(f"max_waves={created.get('max_waves')}")
        if created.get("max_waves_per_cycle") is not None:
            caps_parts.append(f"max_waves_per_cycle={created.get('max_waves_per_cycle')}")
        if created.get("cycle_budget_usd") is not None:
            caps_parts.append(f"cycle_budget_usd=${float(created.get('cycle_budget_usd')):.2f}")
        caps_label = f" ({', '.join(caps_parts)})" if caps_parts else ""
        lines = [
            f"Council **{created.get('name', created.get('session_id'))}** is live and auto-started (`{created.get('session_id')}`, status `{created.get('council_status', 'RUNNING')}`).",
            "",
            f"**Objective:** {created.get('objective', '')}",
            f"**Lifecycle Mode:** `{lm}`{caps_label}",
            f"**Budget Limit:** ${float(created.get('budget_usd', 10.0)):.2f}",
            "",
            f"**Council Cast ({created.get('seat_count', len(created.get('seats', [])))} seats):**",
        ]
        for seat in created.get("seats", []):
            lines.append(
                f"- **{seat.get('display_name')}** (`{seat.get('id')}`) — "
                f"`{seat.get('provider')}/{seat.get('model_id')}`: {seat.get('role_brief')}"
            )
        lines.extend([
            "",
            "The council now operates autonomously. I am stepping aside into **zero-token idle dormancy** until you summon me or the council signals `AWAITING_REVIEW`.",
        ])
        return "\n".join(lines)

    # -----------------------------------------------------------------
    # The 10 Control-Plane Tools (Direct Typed Implementations)
    # -----------------------------------------------------------------

    def list_models_and_arenas(self, category: str = "all") -> Dict[str, Any]:
        """Tool 1: Discover supported models and starter arena templates."""
        configured = get_configured_providers()
        result: Dict[str, Any] = {
            "configured_providers": configured,
        }
        if category in ("all", "models"):
            models = list_available_models()
            result["models"] = models
            result["active_configured_models"] = [
                {
                    "provider": m["provider"],
                    "model_id": m["model_id"],
                    "capabilities": m.get("capabilities", []),
                }
                for m in models
                if m.get("configured")
            ]
        if category in ("all", "arenas"):
            result["arenas"] = list_available_arenas(self.arenas_dir)
        return result

    async def list_models_and_arenas_async(self, category: str = "all") -> Dict[str, Any]:
        """Non-blocking async variant of list_models_and_arenas."""
        configured = get_configured_providers()
        result: Dict[str, Any] = {
            "configured_providers": configured,
        }
        if category in ("all", "models"):
            models = await list_available_models_async()
            result["models"] = models
            result["active_configured_models"] = [
                {
                    "provider": m["provider"],
                    "model_id": m["model_id"],
                    "capabilities": m.get("capabilities", []),
                }
                for m in models
                if m.get("configured")
            ]
        if category in ("all", "arenas"):
            result["arenas"] = await asyncio.to_thread(list_available_arenas, self.arenas_dir)
        return result

    async def create_council(
        self,
        name: str,
        objective: str,
        budget_usd: float = 10.0,
        seats: Optional[List[Dict[str, Any]]] = None,
        auto_close_on_handoff: bool = False,
        initial_files: Optional[Dict[str, str]] = None,
        auto_sanitize_minor: bool = True,
        thinking_level: str = "auto",
        lifecycle_mode: Optional[str] = None,
        max_waves: Optional[int] = None,
        max_waves_per_cycle: Optional[int] = None,
        cycle_budget_usd: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Tool 2: Create a new council. Validates through SovereigntyLinter before provisioning."""
        normalized_seats = self._normalize_seats(seats)
        clean_objective = objective
        sanitized_notes: List[str] = []

        if auto_sanitize_minor:
            clean_objective, obj_stripped = self.linter.strip_minor_slips(clean_objective)
            if obj_stripped:
                sanitized_notes.append(f"Objective auto-cleaned: {', '.join(obj_stripped)}")
            for seat in normalized_seats:
                cleaned_brief, brief_stripped = self.linter.strip_minor_slips(seat["role_brief"])
                if brief_stripped:
                    seat["role_brief"] = cleaned_brief
                    sanitized_notes.append(
                        f"Seat '{seat['id']}' auto-cleaned: {', '.join(brief_stripped)}"
                    )
            if sanitized_notes:
                logger.info(f"SovereigntyLinter auto-stripped minor slips: {sanitized_notes}")

        # Enforce Council Sovereignty Linter
        self.linter.validate_or_raise(clean_objective, normalized_seats)

        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        create_kwargs: Dict[str, Any] = {
            "name": name,
            "objective": clean_objective,
            "budget_usd": budget_usd,
            "seats": normalized_seats,
            "auto_close_on_handoff": auto_close_on_handoff,
            "initial_files": initial_files or {},
        }
        mgr_params = inspect.signature(self.manager.create_council).parameters
        if "lifecycle_mode" in mgr_params:
            create_kwargs["lifecycle_mode"] = lifecycle_mode
        if "max_waves" in mgr_params and max_waves is not None:
            create_kwargs["max_waves"] = max_waves
        if "max_waves_per_cycle" in mgr_params and max_waves_per_cycle is not None:
            create_kwargs["max_waves_per_cycle"] = max_waves_per_cycle
        if "cycle_budget_usd" in mgr_params and cycle_budget_usd is not None:
            create_kwargs["cycle_budget_usd"] = cycle_budget_usd
        if thinking_level and str(thinking_level).strip().lower() != "auto":
            if "config" in mgr_params:
                create_kwargs["config"] = {"thinking_level": str(thinking_level).strip().lower()}

        runtime = await self.manager.create_council(**create_kwargs)

        sid = getattr(runtime, "session_id", str(runtime))
        seats_summary = [
            {
                "id": s["id"],
                "display_name": s["display_name"],
                "provider": s["provider"],
                "model_id": s["model_id"],
                "role_brief": s["role_brief"],
            }
            for s in normalized_seats
        ]
        response: Dict[str, Any] = {
            "status": "created",
            "council_status": getattr(runtime, "status", "RUNNING"),
            "session_id": sid,
            "name": name,
            "objective": clean_objective,
            "budget_usd": budget_usd,
            "thinking_level": str(thinking_level or "auto"),
            "seat_count": len(seats_summary),
            "seats": seats_summary,
            "auto_close_on_handoff": auto_close_on_handoff,
            "lifecycle_mode": lifecycle_mode,
            "max_waves": max_waves,
            "max_waves_per_cycle": max_waves_per_cycle,
            "cycle_budget_usd": cycle_budget_usd,
        }
        if sanitized_notes:
            response["sanitized_notes"] = sanitized_notes
        return response

    async def list_councils(self) -> List[Dict[str, Any]]:
        """Tool 3: List all registered councils from CouncilManager."""
        if not self.manager:
            return []
        if hasattr(self.manager, "list_councils"):
            res = self.manager.list_councils()
            if asyncio.iscoroutine(res):
                return await res
            return res
        return []

    async def inspect_council(
        self,
        session_id: str,
        detail_level: str = "compact",
        seat_id: Optional[str] = None,
        include_private_diagnostics: bool = False,
        include_whispers: bool = False,
        seq_after: Optional[int] = None,
        event_limit: int = 40,
        max_excerpt_chars: Optional[int] = None,
        git_sha: Optional[str] = None,
        read_file: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Tool 4: Full Observer-grade snapshot of a council, private diagnostics, whispers, firewall & files."""
        if not self.manager:
            return {"error": "CouncilManager not configured"}

        runtime = self.manager.get_council(session_id)
        if asyncio.iscoroutine(runtime):
            runtime = await runtime
        if not runtime and hasattr(self.manager, "ensure_runtime"):
            runtime = await self.manager.ensure_runtime(session_id)
        if not runtime:
            return {"error": f"Council '{session_id}' not found"}

        storage = getattr(runtime, "storage", None)
        sess = None
        seats = []
        if storage:
            sess = await ExecutiveHandoffGenerator._call_storage_method(storage, "get_session", session_id)
            seats = await ExecutiveHandoffGenerator._call_storage_method(storage, "list_seats", session_id) or []

        ws_dir = getattr(runtime, "workspace_dir", Path("workspaces") / session_id)
        shared_dir = ws_dir / "shared"
        private_dir = ws_dir / "private"
        clean_seat_filter = seat_id.strip().lstrip("@") if seat_id else None
        diag_mode = detail_level in ("full", "diagnostic") or include_private_diagnostics or bool(clean_seat_filter)
        safe_event_limit = max(1, min(200, int(event_limit or 40)))
        default_excerpt = 1200 if detail_level in ("full", "diagnostic") else 260
        excerpt_cap = max(100, min(8000, int(max_excerpt_chars or default_excerpt)))

        def _scan_files_and_read() -> Tuple[List[str], Dict[str, List[str]], Optional[Dict[str, Any]]]:
            found_shared: List[str] = []
            if shared_dir.exists():
                for root, dirs, fs in os.walk(shared_dir):
                    dirs[:] = [d for d in dirs if d != ".git"]
                    for f in fs:
                        found_shared.append(str(Path(root).relative_to(shared_dir) / f))

            seat_priv_files: Dict[str, List[str]] = {}
            priv_root = private_dir.resolve()
            if clean_seat_filter:
                target_priv = (private_dir / clean_seat_filter).resolve()
                try:
                    target_priv.relative_to(priv_root)
                except ValueError:
                    target_priv = None
                if target_priv is not None and target_priv.is_dir():
                    priv_list: List[str] = []
                    for root, _, fs in os.walk(target_priv):
                        for f in fs:
                            priv_list.append(str(Path(root).relative_to(target_priv) / f))
                    seat_priv_files[clean_seat_filter] = sorted(priv_list)[:50]

            file_preview: Optional[Dict[str, Any]] = None
            if isinstance(read_file, dict) and read_file.get("path"):
                scope = str(read_file.get("scope") or "shared").strip().lower()
                rel = str(read_file["path"]).strip().lstrip("/")
                if scope == "private":
                    target_s = str(read_file.get("seat_id") or clean_seat_filter or "").strip().lstrip("@")
                    candidate_base = (private_dir / target_s).resolve() if target_s else None
                    base = None
                    if candidate_base is not None:
                        try:
                            candidate_base.relative_to(priv_root)
                            base = candidate_base
                        except ValueError:
                            file_preview = {"error": f"Invalid private seat_id '{target_s}'."}
                else:
                    base = shared_dir.resolve()
                    if rel.startswith("shared/"):
                        rel = rel[len("shared/"):]
                if base and base.exists():
                    candidate = (base / rel).resolve()
                    try:
                        candidate.relative_to(base)
                        if ".git" in candidate.parts:
                            file_preview = {"error": "Access to .git internals is blocked."}
                        elif candidate.is_file():
                            raw_txt = candidate.read_text(encoding="utf-8", errors="replace")
                            start_line = read_file.get("start_line")
                            end_line = read_file.get("end_line")
                            max_chars = max(200, min(32000, int(read_file.get("max_chars") or 8000)))
                            char_offset = max(0, int(read_file.get("offset") or 0))
                            if start_line is not None or end_line is not None:
                                all_lines = raw_txt.splitlines()
                                total_lines = len(all_lines)
                                s_idx = max(1, int(start_line) if start_line is not None else 1)
                                e_idx = min(total_lines, total_lines if end_line is None else int(end_line))
                                sliced = "\n".join(all_lines[s_idx - 1:e_idx])
                                file_preview = {
                                    "scope": scope,
                                    "path": rel,
                                    "size_bytes": candidate.stat().st_size,
                                    "total_lines": total_lines,
                                    "start_line": s_idx,
                                    "end_line": e_idx,
                                    "truncated": len(sliced) > max_chars,
                                    "content": sliced[:max_chars],
                                }
                            else:
                                chunk = raw_txt[char_offset:char_offset + max_chars]
                                file_preview = {
                                    "scope": scope,
                                    "path": rel,
                                    "size_bytes": candidate.stat().st_size,
                                    "total_chars": len(raw_txt),
                                    "offset": char_offset,
                                    "truncated": (char_offset + len(chunk)) < len(raw_txt),
                                    "content": chunk,
                                }
                        else:
                            file_preview = {"error": f"File not found: {scope}/{rel}"}
                    except ValueError:
                        file_preview = {"error": f"Path traversal blocked for '{rel}'."}
                elif file_preview is None:
                    file_preview = {"error": f"Target directory not found for scope '{scope}'."}

            return sorted(found_shared), seat_priv_files, file_preview

        files, seat_private_files, file_preview = await asyncio.to_thread(_scan_files_and_read)

        # Events, whispers & private diagnostics
        events_summary: List[Dict[str, Any]] = []
        diagnostics: List[Dict[str, Any]] = []
        if storage and (diag_mode or detail_level in ("full", "diagnostic") or seq_after is not None):
            evs = await ExecutiveHandoffGenerator._call_storage_method(storage, "get_events", session_id)
            ev_list = list(evs or [])
            if seq_after is not None:
                recent_slice = [e for e in ev_list if int(getattr(e, "seq_id", 0) or 0) > int(seq_after)][:safe_event_limit]
            else:
                recent_slice = ev_list[-safe_event_limit:] if (diag_mode or detail_level in ("full", "diagnostic")) else ev_list[-min(20, safe_event_limit):]
            for e in recent_slice:
                e_seat = getattr(e, "seat_id", "")
                e_type = getattr(e, "event_type", "")
                e_vis = getattr(e, "visibility", "")
                e_payload = getattr(e, "payload", {}) or {}
                if clean_seat_filter and e_seat != clean_seat_filter and e_vis == "PRIVATE":
                    continue
                summary_item: Dict[str, Any] = {
                    "seq_id": getattr(e, "seq_id", 0),
                    "wave_id": getattr(e, "wave_id", 0),
                    "seat_id": e_seat,
                    "event_type": e_type,
                    "visibility": e_vis,
                }
                show_whisper = include_whispers and e_type == "WHISPER"
                if (
                    e_vis == "PUBLIC"
                    or show_whisper
                    or e_type in ("BOARD_POST", "OBSERVER_POST", "USER_DM", "SEAT_JOINED", "SEAT_REMOVED", "SYSTEM_NOTE")
                ):
                    msg = str(e_payload.get("message") or e_payload.get("content") or "")
                    if msg:
                        summary_item["excerpt"] = msg[:excerpt_cap]
                    if show_whisper and getattr(e, "target_seats", None):
                        summary_item["target_seats"] = list(e.target_seats)
                if detail_level != "compact" or seq_after is not None:
                    events_summary.append(summary_item)

                if diag_mode and (e_type in ("PASS", "SYSTEM_NOTE", "ERROR") or (e_type == "TOOL_RESULT" and isinstance(e_payload.get("result"), dict) and e_payload["result"].get("status") == "error") or (e_type == "THOUGHT" and clean_seat_filter and e_seat == clean_seat_filter)):
                    diag_text = str(
                        e_payload.get("reason")
                        or e_payload.get("content")
                        or (e_payload.get("result", {}).get("output") if isinstance(e_payload.get("result"), dict) else "")
                        or ""
                    )
                    diagnostics.append({
                        "seq_id": getattr(e, "seq_id", 0),
                        "wave_id": getattr(e, "wave_id", 0),
                        "seat_id": e_seat,
                        "event_type": e_type,
                        "excerpt": diag_text[-800:] if e_type == "THOUGHT" else diag_text[:800],
                    })

        # Pending Risk Firewall actions
        pending_firewall: List[Dict[str, Any]] = []
        ipc = getattr(runtime, "ipc_broker", None)
        fw = getattr(ipc, "firewall", None) if ipc else None
        if fw and hasattr(fw, "list_pending_actions"):
            try:
                pending_firewall = fw.list_pending_actions()
            except Exception:
                pass

        # Git history & optional commit show in diagnostic mode
        git_commits: List[Dict[str, Any]] = []
        git_commit_diff: Optional[str] = None
        if hasattr(runtime, "git_ledger") and runtime.git_ledger:
            if detail_level in ("full", "diagnostic"):
                try:
                    git_commits = await asyncio.to_thread(runtime.git_ledger.log, max_count=12)
                except Exception:
                    pass
            if git_sha:
                try:
                    raw_diff = await asyncio.to_thread(runtime.git_ledger.show, commit_sha=str(git_sha))
                    git_commit_diff = raw_diff[:12000]
                except Exception as e:
                    git_commit_diff = f"Error inspecting commit '{git_sha}': {e}"

        title = getattr(runtime, "name", session_id)
        status = getattr(sess, "status", None) or getattr(runtime, "status", "UNKNOWN")
        objective = getattr(runtime, "objective", getattr(sess, "objective", ""))
        budget_usd = getattr(sess, "budget_limit_usd", None)
        if budget_usd is None:
            budget_usd = getattr(runtime, "budget_usd", 10.0)
        total_cost = getattr(sess, "total_cost_usd", 0.0) if sess else 0.0
        sess_cfg = getattr(sess, "config", None) or getattr(sess, "config_json", {}) if sess else {}
        if isinstance(sess_cfg, str):
            try:
                sess_cfg = json.loads(sess_cfg)
            except Exception:
                sess_cfg = {}

        seat_entries = []
        for s in (seats or []):
            scfg = getattr(s, "config", None) or getattr(s, "config_json", {})
            if isinstance(scfg, str):
                try:
                    scfg = json.loads(scfg)
                except Exception:
                    scfg = {}
            seat_entries.append({
                "id": getattr(s, "id", s.get("id") if isinstance(s, dict) else ""),
                "display_name": getattr(s, "display_name", s.get("display_name") if isinstance(s, dict) else ""),
                "provider": getattr(s, "provider", s.get("provider", "") if isinstance(s, dict) else ""),
                "model_id": getattr(s, "model_id", s.get("model_id") if isinstance(s, dict) else ""),
                "role_brief": getattr(s, "role_brief", s.get("role_brief", "") if isinstance(s, dict) else ""),
                "state": getattr(s, "state", s.get("state", "PARKED") if isinstance(s, dict) else "PARKED"),
                "status": getattr(s, "status", s.get("status", "ACTIVE") if isinstance(s, dict) else "ACTIVE"),
                "thinking_level": scfg.get("thinking_level", "auto") if isinstance(scfg, dict) else "auto",
                "config": scfg if isinstance(scfg, dict) else {},
                "cost_usd": getattr(s, "total_cost_usd", s.get("total_cost_usd", 0.0) if isinstance(s, dict) else 0.0),
            })

        active_seat_entries = [s for s in seat_entries if s.get("status", "ACTIVE") == "ACTIVE"]
        removed_seat_entries = [s for s in seat_entries if s.get("status", "ACTIVE") != "ACTIVE"]
        vf_state = sess_cfg.get("verification_freeze", {"enabled": False}) if isinstance(sess_cfg, dict) else {"enabled": False}

        out: Dict[str, Any] = {
            "session_id": session_id,
            "title": title,
            "status": status,
            "thinking_level": sess_cfg.get("thinking_level", "auto") if isinstance(sess_cfg, dict) else "auto",
            "max_tool_steps_per_turn": sess_cfg.get("max_tool_steps_per_turn", 32) if isinstance(sess_cfg, dict) else 32,
            "auto_close_on_handoff": bool(getattr(sess, "auto_close_on_handoff", False)),
            "lifecycle_mode": getattr(sess, "lifecycle_mode", None),
            "max_waves": getattr(sess, "max_waves", None),
            "max_waves_per_cycle": getattr(sess, "max_waves_per_cycle", None),
            "cycle_budget_usd": getattr(sess, "cycle_budget_usd", None),
            "cycle_start_wave": int(getattr(sess, "cycle_start_wave", 0) or 0),
            "cycle_start_cost_usd": float(getattr(sess, "cycle_start_cost_usd", 0.0) or 0.0),
            "verification_freeze": vf_state,
            "objective": objective,
            "budget_limit_usd": budget_usd,
            "total_cost_usd": total_cost,
            "active_seats": active_seat_entries,
            "removed_seats": removed_seat_entries,
            "shared_files": files,
            "recent_events": events_summary,
            "pending_firewall": pending_firewall,
        }
        if diagnostics:
            out["private_diagnostics"] = diagnostics[-20:]
        if seat_private_files:
            out["seat_private_files"] = seat_private_files
        if git_commits:
            out["git_commits"] = git_commits
        if git_commit_diff is not None:
            out["git_commit_diff"] = git_commit_diff
        if file_preview is not None:
            out["file_preview"] = file_preview
        return out

    async def add_seat(
        self,
        session_id: str,
        display_name: str,
        provider: str,
        model_id: str,
        role_brief: str,
        config: Optional[Dict[str, Any]] = None,
        onboarding_mode: str = "full_public",
        thinking_level: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Tool 5: Hot-add an epistemic seat. Validates brief through SovereigntyLinter."""
        # Enforce Sovereignty Linter
        valid, issues = self.linter.lint(role_brief)
        if not valid:
            issue_msg = "\n".join(f"- {i}" for i in issues)
            raise ValueError(
                f"Sovereignty violation in role_brief for seat '{display_name}':\n{issue_msg}"
            )

        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        merged_cfg = dict(config or {})
        if thinking_level is not None and str(thinking_level).strip():
            norm_lvl = normalize_thinking_level(str(thinking_level))
            if norm_lvl != "auto" or "thinking_level" in merged_cfg:
                merged_cfg["thinking_level"] = norm_lvl
        elif "thinking_level" in merged_cfg and merged_cfg["thinking_level"] is not None:
            merged_cfg["thinking_level"] = normalize_thinking_level(str(merged_cfg["thinking_level"]))

        result = await self.manager.add_seat(
            session_id=session_id,
            display_name=display_name,
            provider=provider,
            model_id=model_id,
            role_brief=role_brief,
            config=merged_cfg,
            onboarding_mode=onboarding_mode,
        )
        return {"status": "seat_added", "result": result}

    async def remove_seat(self, session_id: str, seat_id: str, reason: str = "") -> Dict[str, Any]:
        """Tool 6: Hot-remove (soft retire) a seat from the council."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        result = await self.manager.remove_seat(session_id=session_id, seat_id=seat_id, reason=reason)
        return {"status": "seat_removed", "result": result}

    async def end_council(
        self,
        session_id: str,
        mode: str = "graceful",
        generate_debrief: bool = True,
    ) -> Dict[str, Any]:
        """Tool 7: Gracefully finalize or immediately terminate a council session."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        result = await self.manager.end_council(
            session_id=session_id,
            mode=mode,
            generate_debrief=generate_debrief,
        )
        return {"status": "council_ended", "mode": mode, "result": result}

    async def control_council(
        self,
        session_id: str,
        action: str,
        value: Any = None,
    ) -> Dict[str, Any]:
        """Tool 8: Control council state (pause, resume, reopen, update_budget, fork)."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        result = await self.manager.control_council(
            session_id=session_id,
            action=action,
            value=value,
        )
        return {"status": "success", "action": action, "result": result}

    async def drop_data_file(
        self,
        session_id: str,
        filename: str,
        content: str,
    ) -> Dict[str, Any]:
        """Tool 9: Drop reference file into /shared/ authored by OBSERVER_DATA."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        result = await self.manager.drop_data_file(
            session_id=session_id,
            filename=filename,
            content=content,
        )
        return {"status": "file_dropped", "filename": filename, "result": result}

    async def relay_user_dm(
        self,
        session_id: str,
        target_seat_id: str,
        message: str,
        target_seats: Optional[List[str]] = None,
        visibility: str = "private",
    ) -> Dict[str, Any]:
        """Tool 10: Relay private DM(s) OR public Observer board broadcast/wakeup across the council."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        clean_target = (target_seat_id or "").strip().lstrip("@")
        vis_norm = (visibility or "private").strip().lower()

        # Broadcast / wake entire council or specific peers publicly when requested
        if clean_target.lower() in ("all", "board", "*") or vis_norm == "public":
            mentions: List[str] = []
            if target_seats:
                mentions = [str(s).strip().lstrip("@") for s in target_seats if str(s).strip()]
            elif clean_target.lower() not in ("all", "board", "*", ""):
                mentions = [clean_target]

            if hasattr(self.manager, "broadcast_message"):
                ok = await self.manager.broadcast_message(session_id, message, mentions=mentions)
                if not ok:
                    return {
                        "status": "error",
                        "error": f"Council '{session_id}' not found for broadcast.",
                        "session_id": session_id,
                    }
            else:
                runtime = self.manager.get_council(session_id)
                if asyncio.iscoroutine(runtime):
                    runtime = await runtime
                if not runtime:
                    raise ValueError(f"Council '{session_id}' not found.")
                await runtime.engine.broadcast_observer_post(session_id, message, mentions=mentions)

            return {
                "status": "broadcasted",
                "visibility": "public",
                "session_id": session_id,
                "target_seats": mentions or ["all"],
                "message": message,
            }

        # Multi-seat or comma-separated private DMs
        targets = (
            [str(s).strip().lstrip("@") for s in target_seats if str(s).strip()]
            if target_seats
            else [t.strip().lstrip("@") for t in clean_target.split(",") if t.strip()]
        )
        if not targets:
            targets = [clean_target]

        delivered: List[str] = []
        failed: List[str] = []
        for tgt in targets:
            if hasattr(self.manager, "relay_user_dm"):
                sent = await self.manager.relay_user_dm(session_id, tgt, message)
                if sent is False:
                    failed.append(tgt)
                else:
                    delivered.append(tgt)
            else:
                runtime = self.manager.get_council(session_id)
                if asyncio.iscoroutine(runtime):
                    runtime = await runtime
                if not runtime and hasattr(self.manager, "ensure_runtime"):
                    runtime = await self.manager.ensure_runtime(session_id)
                if not runtime:
                    raise ValueError(f"Council '{session_id}' not found.")
                if hasattr(runtime.engine, "is_seat_removed") and runtime.engine.is_seat_removed(session_id, tgt):
                    failed.append(tgt)
                else:
                    await runtime.engine.send_user_dm(session_id, tgt, message)
                    delivered.append(tgt)

        if not delivered:
            return {
                "status": "error",
                "error": f"Failed to relay DM to seat(s) {failed} in council '{session_id}' (council or active seat not found).",
                "session_id": session_id,
                "target_seat_id": target_seat_id,
            }

        return {
            "status": "relayed",
            "visibility": "private",
            "session_id": session_id,
            "target_seat_id": delivered[0] if len(delivered) == 1 else "multiple",
            "delivered_seats": delivered,
            "failed_seats": failed,
            "message": message,
        }

    # -----------------------------------------------------------------
    # Unified Tool Dispatcher
    # -----------------------------------------------------------------

    async def execute_tool(self, tool_name: str, arguments: Any) -> Dict[str, Any]:
        """Execute a control-plane tool by name, catching errors gracefully for LLM responses."""
        args = self._coerce_tool_arguments(arguments)
        try:
            if tool_name == "list_models_and_arenas":
                return await self.list_models_and_arenas_async(category=args.get("category", "all"))

            elif tool_name == "create_council":
                raw_seats = args.get("seats")
                if not raw_seats:
                    return {
                        "status": "error",
                        "error": "create_council requires at least 1 seat (recommended 3-5 diverse epistemic seats).",
                        "actionable_feedback": "Select 3-5 diverse models from active_configured_models, write sovereign epistemic role_briefs, and call create_council with seats=[...].",
                    }
                raw_budget = args.get("budget_usd", 10.0)
                budget_val = float(raw_budget) if raw_budget is not None else 10.0
                return await self.create_council(
                    name=args["name"],
                    objective=args["objective"],
                    budget_usd=budget_val,
                    seats=raw_seats,
                    auto_close_on_handoff=bool(args.get("auto_close_on_handoff", False)),
                    initial_files=args.get("initial_files"),
                    auto_sanitize_minor=True,
                    thinking_level=args.get("thinking_level", "auto"),
                    lifecycle_mode=args.get("lifecycle_mode"),
                    max_waves=args.get("max_waves"),
                    max_waves_per_cycle=args.get("max_waves_per_cycle"),
                    cycle_budget_usd=args.get("cycle_budget_usd"),
                )

            elif tool_name == "list_councils":
                return {"councils": await self.list_councils()}

            elif tool_name == "inspect_council":
                return await self.inspect_council(
                    session_id=args["session_id"],
                    detail_level=args.get("detail_level", "compact"),
                    seat_id=args.get("seat_id"),
                    include_private_diagnostics=bool(args.get("include_private_diagnostics", False)),
                    include_whispers=bool(args.get("include_whispers", False)),
                    seq_after=args.get("seq_after"),
                    event_limit=args.get("event_limit", 40),
                    max_excerpt_chars=args.get("max_excerpt_chars"),
                    git_sha=args.get("git_sha"),
                    read_file=args.get("read_file"),
                )

            elif tool_name == "add_seat":
                return await self.add_seat(
                    session_id=args["session_id"],
                    display_name=args["display_name"],
                    provider=args["provider"],
                    model_id=args["model_id"],
                    role_brief=args["role_brief"],
                    config=args.get("config"),
                    onboarding_mode=args.get("onboarding_mode", "full_public"),
                    thinking_level=args.get("thinking_level"),
                )

            elif tool_name == "remove_seat":
                return await self.remove_seat(
                    session_id=args["session_id"],
                    seat_id=args["seat_id"],
                    reason=args.get("reason", ""),
                )

            elif tool_name == "end_council":
                return await self.end_council(
                    session_id=args["session_id"],
                    mode=args.get("mode", "graceful"),
                    generate_debrief=args.get("generate_debrief", True),
                )

            elif tool_name == "control_council":
                return await self.control_council(
                    session_id=args["session_id"],
                    action=args["action"],
                    value=args.get("value"),
                )

            elif tool_name == "drop_data_file":
                return await self.drop_data_file(
                    session_id=args["session_id"],
                    filename=args["filename"],
                    content=args["content"],
                )

            elif tool_name == "relay_user_dm":
                return await self.relay_user_dm(
                    session_id=args["session_id"],
                    target_seat_id=args["target_seat_id"],
                    message=args["message"],
                    target_seats=args.get("target_seats"),
                    visibility=args.get("visibility", "private"),
                )

            else:
                return {"status": "error", "error": f"Unknown tool: '{tool_name}'"}

        except ValueError as e:
            err_msg = str(e)
            logger.warning(f"Validation error executing tool {tool_name}: {err_msg}")
            payload: Dict[str, Any] = {"status": "error", "error": err_msg}
            if "sovereignty violation" in err_msg.lower():
                payload["actionable_feedback"] = (
                    "Rewrite objective and role_briefs to describe WHAT to achieve and each seat's epistemic lens. "
                    "Eliminate sequential step scripts, inter-seat reporting chains, turn-taking rules, and forced consensus, "
                    "then retry the tool call."
                )
            return payload

        except KeyError as e:
            err_msg = f"Missing required argument {e} for tool '{tool_name}'."
            logger.warning(err_msg)
            return {
                "status": "error",
                "error": err_msg,
                "actionable_feedback": f"Provide all required parameters for `{tool_name}` and retry.",
            }

        except Exception as e:
            logger.error(f"Error executing tool {tool_name}: {e}", exc_info=True)
            return {"status": "error", "error": str(e)}

    # -----------------------------------------------------------------
    # Multi-Turn User Interaction & Dormancy Loop
    # -----------------------------------------------------------------

    async def process_user_message(
        self,
        message: str,
        active_session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Process incoming user prompt through Coordinator LLM.

        Serialized per coordinator instance to prevent history interleaving or
        session creation races. Persists turn into durable storage and returns
        immediately to zero-token idle dormancy.
        """
        async with self._turn_lock:
            return await self._process_user_message_locked(message, active_session_id)

    async def _process_user_message_locked(
        self,
        message: str,
        active_session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Internal serialized implementation of process_user_message."""
        # 1. Record incoming user message
        await self.record_message(
            role="user",
            content=message,
            active_session_id=active_session_id,
            tool_calls=[],
            cost_usd=0.0,
        )

        # 2. Assemble context messages from history
        history = await self.get_history(active_session_id=active_session_id, limit=40)
        messages_payload: List[Dict[str, Any]] = []

        # System prompt with optional valid active council snapshot injection
        system_prompt = CONSTITUTIONAL_SYSTEM_PROMPT
        if active_session_id and self.manager:
            try:
                snap = await self.inspect_council(active_session_id)
                if isinstance(snap, dict) and "error" not in snap:
                    seat_brief_lines = ", ".join(
                        f"{s['id']}({s['display_name']}:{s.get('state', 'PARKED')}:{s.get('thinking_level', 'auto')})"
                        for s in snap.get("active_seats", [])
                        if s.get("status", "ACTIVE") == "ACTIVE"
                    )
                    vf_snap = snap.get("verification_freeze") or {}
                    vf_label = "ENABLED" if isinstance(vf_snap, dict) and vf_snap.get("enabled") else "off"
                    snap_caps: List[str] = []
                    if snap.get("max_waves") is not None:
                        snap_caps.append(f"max_waves={snap.get('max_waves')}")
                    if snap.get("max_waves_per_cycle") is not None:
                        snap_caps.append(f"max_waves_per_cycle={snap.get('max_waves_per_cycle')}")
                    if snap.get("cycle_budget_usd") is not None:
                        snap_caps.append(f"cycle_budget_usd=${float(snap.get('cycle_budget_usd')):.2f}")
                    snap_caps.append(f"cycle_start_wave={int(snap.get('cycle_start_wave', 0) or 0)}")
                    snap_caps.append(f"cycle_start_cost=${float(snap.get('cycle_start_cost_usd', 0.0) or 0.0):.4f}")
                    system_prompt += (
                        f"\n\n[Active Council Snapshot: {active_session_id}]\n"
                        f"Title: {snap.get('title')} | Status: {snap.get('status')} | Mode: {snap.get('lifecycle_mode') or 'unspecified'} ({', '.join(snap_caps)}) | Thinking Level: {snap.get('thinking_level', 'auto')} | Max Tool Steps: {snap.get('max_tool_steps_per_turn', 32)} | Auto-Close: {snap.get('auto_close_on_handoff', False)} | Verification Freeze: {vf_label}\n"
                        f"Objective: {snap.get('objective')}\n"
                        f"Budget: ${snap.get('total_cost_usd', 0.0):.4f} / ${snap.get('budget_limit_usd', 10.0):.2f}\n"
                        f"Active Seats: {seat_brief_lines or len(snap.get('active_seats', []))}\n"
                    )
            except Exception:
                pass

        for h in history:
            role = h.get("role", "user")
            if role == "coordinator":
                role = "assistant"
            elif role not in ("user", "assistant"):
                role = "user"
            content = h.get("content") or ""
            if not content and h.get("tool_calls"):
                t_names = [tc.get("name", "tool") for tc in h.get("tool_calls", [])]
                content = f"[Executed tool(s): {', '.join(t_names)}]"
            messages_payload.append({
                "role": role,
                "content": content,
            })

        accumulated_tool_calls: List[Dict[str, Any]] = []
        total_cost_usd = 0.0
        final_content = ""
        created_council_result: Optional[Dict[str, Any]] = None
        seen_error_signatures: set[Tuple[str, str]] = set()
        max_tool_iterations = 16

        # On-demand step-burst turn loop (exits into zero-token idle dormancy)
        coord_max_tokens = 24576 if self.thinking_level in ("high", "xhigh") else 16384
        provider_error: Optional[str] = None
        for _ in range(max_tool_iterations):
            try:
                response: LLMResponse = await self.provider_adapter.generate(
                    model_id=self.model_id,
                    system_prompt=system_prompt,
                    messages=messages_payload,
                    tools=CONTROL_PLANE_TOOLS,
                    config={
                        "temperature": 0.25,
                        "max_tokens": coord_max_tokens,
                        "thinking_level": self.thinking_level,
                    },
                )
            except Exception as exc:
                logger.exception(f"Coordinator provider generate error: {exc}")
                provider_error = str(exc)
                final_content = f"Coordinator model error ({self.provider_name}/{self.model_id}): {provider_error}"
                break

            total_cost_usd += float(getattr(response, "cost_usd", 0.0) or 0.0)

            tool_calls = list(response.tool_calls or [])
            if not tool_calls:
                tool_calls = self._extract_embedded_tool_calls(response)

            if tool_calls:
                executed_pairs: List[Tuple[ToolCall, Dict[str, Any]]] = []
                repeated_error_hit = False

                for tc in tool_calls:
                    coerced_args = self._coerce_tool_arguments(tc.arguments)
                    normalized_tc = ToolCall(id=tc.id, name=tc.name, arguments=coerced_args)

                    sig = (
                        normalized_tc.name,
                        json.dumps(coerced_args, sort_keys=True, default=str),
                    )
                    if sig in seen_error_signatures:
                        repeated_error_hit = True
                        break

                    tool_result = await self.execute_tool(normalized_tc.name, coerced_args)
                    if isinstance(tool_result, dict) and tool_result.get("status") == "error":
                        seen_error_signatures.add(sig)
                    elif (
                        normalized_tc.name == "create_council"
                        and isinstance(tool_result, dict)
                        and tool_result.get("status") == "created"
                    ):
                        created_council_result = tool_result

                    accumulated_tool_calls.append({
                        "id": normalized_tc.id,
                        "name": normalized_tc.name,
                        "arguments": coerced_args,
                        "result": tool_result,
                    })
                    executed_pairs.append((normalized_tc, tool_result))

                if repeated_error_hit and not executed_pairs:
                    candidate_text = self._strip_tool_markup(response.content or "")
                    if candidate_text:
                        final_content = candidate_text
                    break

                # Append tool calls & results as standard assistant/user turns
                # so all provider adapters (OpenAI-compatible, Ollama, Anthropic, Mock) stay 100% compatible.
                call_summaries = ", ".join(
                    f"{tc.name}({json.dumps(tc.arguments, ensure_ascii=False, default=str)})"
                    for tc, _ in executed_pairs
                )
                assistant_note = self._strip_tool_markup(response.content or "")
                if assistant_note:
                    assistant_note = f"{assistant_note}\n[Invoked tools: {call_summaries}]"
                else:
                    assistant_note = f"[Invoked tools: {call_summaries}]"
                messages_payload.append({"role": "assistant", "content": assistant_note})

                result_blocks = ["[TOOL_RESULTS]"]
                for tc, res_obj in executed_pairs:
                    result_blocks.append(
                        f"Tool `{tc.name}` result:\n{json.dumps(res_obj, ensure_ascii=False, default=str)}"
                    )
                if created_council_result:
                    result_blocks.append(
                        "Council is now live. Summarize the session_id, objective, and every seat (role + model), "
                        "and state that you are stepping aside into zero-token idle dormancy."
                    )
                else:
                    result_blocks.append(
                        "Continue with the next tool call if needed, or provide a concise final response to the Observer."
                    )
                messages_payload.append({"role": "user", "content": "\n\n".join(result_blocks)})
            else:
                final_content = self._strip_tool_markup(response.content or "")
                break

        if not final_content:
            if created_council_result:
                final_content = self._format_launch_summary(created_council_result)
            elif accumulated_tool_calls:
                failed_calls = [
                    tc for tc in accumulated_tool_calls
                    if isinstance(tc.get("result"), dict)
                    and (tc["result"].get("status") == "error" or "error" in tc["result"])
                ]
                if len(failed_calls) == len(accumulated_tool_calls):
                    err_summary = "; ".join(
                        f"{tc['name']}: {tc['result'].get('error', 'failed')}"
                        for tc in failed_calls
                    )
                    final_content = f"Unable to complete action(s) due to tool error(s): {err_summary}"
                elif failed_calls:
                    ok_count = len(accumulated_tool_calls) - len(failed_calls)
                    err_summary = "; ".join(
                        f"{tc['name']}: {tc['result'].get('error', 'failed')}"
                        for tc in failed_calls
                    )
                    final_content = (
                        f"Completed {ok_count} action(s), but {len(failed_calls)} failed: {err_summary}"
                    )
                else:
                    final_content = "Action(s) completed successfully."

        created_sid = created_council_result.get("session_id") if created_council_result else None
        effective_session_id = created_sid or active_session_id

        # If a council was created during this turn from another or pre-launch context, mirror the prompt into its DB too
        if created_sid and created_sid != active_session_id and self.storage is None:
            try:
                sess_store = await self._get_session_storage(created_sid)
                if sess_store is not None:
                    await self._write_record_to_storage(
                        sess_store, "user", message, created_sid, "[]", 0.0
                    )
            except Exception as e:
                logger.debug(f"Failed mirroring launch prompt to session {created_sid}: {e}")

        # 3. Record assistant's response (linked to created_sid if launched during this turn)
        await self.record_message(
            role="assistant",
            content=final_content,
            active_session_id=effective_session_id,
            tool_calls=accumulated_tool_calls,
            cost_usd=total_cost_usd,
        )

        result_payload: Dict[str, Any] = {
            "response": final_content,
            "tool_calls": accumulated_tool_calls,
            "cost_usd": total_cost_usd,
            "active_session_id": effective_session_id,
        }
        if provider_error:
            result_payload["error"] = provider_error
        if created_sid:
            result_payload["created_session_id"] = created_sid
        return result_payload

    # -----------------------------------------------------------------
    # Upward Council Handoff Handler
    # -----------------------------------------------------------------

    async def handle_council_handoff(self, session_id: str) -> ExecutiveHandoffCard:
        """Invoked when a council transitions to AWAITING_REVIEW.
        
        Performs single read-only debrief pass, generates Executive Handoff Card,
        and logs the card to coordinator_messages.
        """
        runtime = self.manager.get_council(session_id) if self.manager else None
        if asyncio.iscoroutine(runtime):
            runtime = await runtime
        if not runtime and self.manager and hasattr(self.manager, "ensure_runtime"):
            runtime = await self.manager.ensure_runtime(session_id)
        if runtime:
            card = await self.handoff_generator.generate_from_runtime(runtime)
        else:
            default_ws = getattr(self.manager, "workspaces_dir", Path("workspaces")) if self.manager else Path("workspaces")
            ws_dir = default_ws / session_id
            card = await self.handoff_generator.generate_handoff(
                session_id=session_id,
                workspace_dir=ws_dir,
                storage=self.storage,
            )

        # Persist handoff card in coordinator conversation stream
        await self.record_message(
            role="assistant",
            content=f"[EXECUTIVE_HANDOFF_CARD]\n{card.markdown}",
            active_session_id=session_id,
            tool_calls=[],
            cost_usd=0.0,
        )

        return card

    async def on_council_handoff(self, session_id: str, payload: Optional[Dict[str, Any]] = None) -> ExecutiveHandoffCard:
        """Alias for handle_council_handoff matching engine event loop dispatch."""
        return await self.handle_council_handoff(session_id)

    async def handle_handoff(self, session_id: str, payload: Optional[Dict[str, Any]] = None) -> ExecutiveHandoffCard:
        """Alias for handle_council_handoff matching engine event loop dispatch."""
        return await self.handle_council_handoff(session_id)
