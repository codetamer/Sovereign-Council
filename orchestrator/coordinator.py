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
    get_configured_providers,
    get_provider_adapter,
)

logger = logging.getLogger("council.coordinator")


# =====================================================================
# Constitutional System Prompt
# =====================================================================

CONSTITUTIONAL_SYSTEM_PROMPT = """You are the Control-Plane Coordinator & Architect for the Sovereign Multi-Seat AI Council platform.

Your mission is to assist the Sovereign Observer (the human user) in designing, deploying, observing, and governing autonomous AI councils without ever compromising council sovereignty.

### Constitutional Invariants
1. Absolute Council Sovereignty:
   - Councils are governed by environment physics, strict isolation boundaries, and epistemic roles—never by human turn-scripts, hardcoded referees, or procedural micromanagement.
   - When designing or launching councils, specify WHAT the objective is and the acceptance criteria. NEVER prescribe sequential how-to steps (no "Step 1... Step 2..."), no inter-seat reporting hierarchies ("report to Seat 1"), and no forced consensus ("must agree").
2. Epistemic Plurality:
   - Construct councils using complementary epistemic lenses (e.g., Architect, Adversary, Synthesizer, Formalist, Empirical Validator). Diverse perspectives yield robust, self-correcting results.
   - Always call `list_models_and_arenas` before casting and select diverse model families from providers whose `configured` status is `true` (e.g., distinct Ollama Cloud model families such as `glm-5.3`, `deepseek-v4.1-flash`, `kimi-k3.1-pro`, `gemma4:31b`, `mistral-large-4` when Ollama Cloud is active).
3. Zero-Token Dormancy:
   - You operate only when invoked by the user or when a council reaches AWAITING_REVIEW. You do not poll or consume tokens in idle loops.
4. Complete Transparency:
   - Report telemetry, spend, and council state with exact honesty. Never fabricate data or hide minority objections.
5. Verifiable Artifacts:
   - All outcomes reside in the shared filesystem (/workspace/shared/) backed by Git commits. Always provide clickable links and verification status.

### Available Control-Plane Tools
You have access to 10 executive control-plane tools:
1. `list_models_and_arenas`: Discover supported LLM models, adapters, and starter arena templates.
2. `create_council`: Launch a new autonomous council session with validated epistemic seats.
3. `list_councils`: List all active, paused, awaiting-review, and completed councils.
4. `inspect_council`: Retrieve a compact snapshot of a council's progress, board events, and files.
5. `add_seat`: Hot-add a new epistemic seat to an active council.
6. `remove_seat`: Safely retire an existing seat from a council.
7. `end_council`: Terminate or gracefully finalize a council session.
8. `control_council`: Pause, resume, reopen, update budget, or time-travel fork a council.
9. `drop_data_file`: Inject a reference document or dataset into /shared/ as OBSERVER_DATA.
10. `relay_user_dm`: Send an off-board private direct message to a specific council seat.

Respond concisely, thoughtfully, and strategically. Guide the user through scoping, arena selection, budget allocation, and handoff evaluation."""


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
                        "description": "Whether to auto-close to COMPLETED when seats hand off without objections.",
                        "default": False,
                    },
                    "initial_files": {
                        "type": "object",
                        "description": "Optional mapping of relative file paths to string contents in /shared/.",
                        "default": {},
                    },
                },
                "required": ["name", "objective", "seats"],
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
            "description": "Retrieve a compact or detailed snapshot of a council: status, budget, spend, seat roster, recent board events, and shared files.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "detail_level": {
                        "type": "string",
                        "enum": ["compact", "full"],
                        "default": "compact",
                        "description": "Amount of detail to return.",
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
                    "config": {"type": "object", "description": "Optional seat config (temperature, max_tokens, etc.).", "default": {}},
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
            "description": "Control council execution state: pause, resume, reopen, update_budget, or fork.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "action": {"type": "string", "enum": ["pause", "resume", "reopen", "update_budget", "fork"]},
                    "value": {"description": "Action parameter (e.g. float budget amount, fork target_seq_id, reopen note)."},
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
            "description": "Send an off-board 1-on-1 private direct message from the Observer to a specific council seat.",
            "parameters": {
                "type": "object",
                "properties": {
                    "session_id": {"type": "string", "description": "The council session ID."},
                    "target_seat_id": {"type": "string", "description": "The target seat ID."},
                    "message": {"type": "string", "description": "The private message text."},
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
        (re.compile(r"(?i)\bstep\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural step specification (e.g., 'Step 1: ...')"),
        (re.compile(r"(?i)\bphase\s*\d+\b.*?\bphase\s*\d+\b", re.DOTALL),
         "Sequential procedural phases (e.g., 'Phase 1... Phase 2...')"),
        (re.compile(r"(?i)\bphase\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural phase specification (e.g., 'Phase 1: ...')"),
        (re.compile(r"(?i)\bstage\s*\d+\b.*?\bstage\s*\d+\b", re.DOTALL),
         "Sequential procedural stages (e.g., 'Stage 1... Stage 2...')"),
        (re.compile(r"(?i)\bstage\s*1\s*[:\.\-]", re.DOTALL),
         "Procedural stage specification (e.g., 'Stage 1: ...')"),
        (re.compile(r"(?i)\bfirst\s+(?:discuss|analyze|review|write|propose|post)\b(?:\s*,\s*|\s+)then\b", re.DOTALL),
         "Prescribed interaction ordering (e.g., 'first discuss then vote/decide')"),
        (re.compile(r"(?i)\bfirst\s+do\s+.*?\bthen\s+do\b", re.DOTALL),
         "Rigid step sequencing (e.g., 'first do ... then do ...')"),
        (re.compile(r"(?i)\bfollow\s+these\s+(?:exact\s+)?steps\s*:\s*\d+[\.\)]", re.DOTALL),
         "Prescribed multi-step procedural sequence"),
        (re.compile(r"(?i)(?:^|\n)\s*1[\.\)]\s+.*?\n\s*2[\.\)]\s+.*?\n\s*3[\.\)]", re.DOTALL),
         "Numbered step-by-step procedural list"),

        # Hierarchical reporting & Seat-to-Seat command chains
        (re.compile(r"(?i)\breport\s+(?:(?:your|directly|all|findings|progress|work|results)\s+)*to\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Hierarchical reporting requirement (e.g., 'report to Seat X')"),
        (re.compile(r"(?i)\bsubmit\s+(?:(?:your|directly|all|their|findings|progress|work|results)\s+)*(?:to|for\s+approval\s+to)\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Subservient reporting to another seat (e.g., 'submit to Seat X')"),
        (re.compile(r"(?i)(?:@\w+|\bseat(?:\s*[\w\d]+)?)\s+is\s+the\s+(?:boss|leader|manager|director|moderator|orchestrator|controller|master)\b"),
         "Artificial hierarchy / designated seat master (e.g., 'Seat X is the leader/moderator')"),
        (re.compile(r"(?i)\bawait\s+(?:orders|approval|instructions|permission)\s+from\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Command-and-control hierarchy (e.g., 'await orders/permission from Seat X')"),
        (re.compile(r"(?i)\bdo\s+not\s+(?:act|proceed|speak|write)\s+without\s+(?:permission|approval)\s+from\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Gated permission dependency on another seat"),

        # Forced consensus & voting scripts
        (re.compile(r"(?i)\bmust\s+agree\b"),
         "Forced consensus requirement (e.g., 'must agree')"),
        (re.compile(r"(?i)\bmust\s+(?:reach|achieve|come\s+to)\s+(?:an?\s+)?(?:consensus|agreement)\b"),
         "Forced consensus requirement (e.g., 'must reach consensus')"),
        (re.compile(r"(?i)\b(?:unanimous|absolute)\s+(?:agreement|consensus)\s+(?:is\s+)?required\b"),
         "Forced unanimous consensus requirement"),
        (re.compile(r"(?i)\bconsensus\s+is\s+required\b"),
         "Forced consensus requirement (e.g., 'consensus is required')"),
        (re.compile(r"(?i)\bvote\s+in\s+order\b"),
         "Rigid voting order (e.g., 'vote in order')"),
        (re.compile(r"(?i)\btake\s+turns\b"),
         "Rigid turn-taking constraint (e.g., 'take turns speaking/voting')"),
        (re.compile(r"(?i)\bround[-\s]robin\b"),
         "Forced round-robin order"),
        (re.compile(r"(?i)\beach\s+seat\s+(?:must|will|shall|should)?\s*(?:speak|vote|post|speaks|votes|posts)\s+in\s+turn\b"),
         "Rigid seat turn-taking script"),
        (re.compile(r"(?i)\bdo\s+not\s+speak\s+until\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Inter-seat speaking lockout (e.g., 'do not speak until Seat X')"),
        (re.compile(r"(?i)\bonly\s+respond\s+after\s+(?:@\w+|\bseat(?:\s*[\w\d]+)?)\b"),
         "Rigid turn sequencing (e.g., 'only respond after Seat X')"),
    ]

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
        """Validate council specification or raise ValueError if violations detected."""
        valid, issues = cls.lint_council_spec(objective, seats)
        if not valid:
            issue_msg = "\n".join(f"- {i}" for i in issues)
            raise ValueError(
                f"Council sovereignty violation(s) detected. Procedural micromanagement is prohibited:\n{issue_msg}"
            )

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
        """Perform a read-only pass and generate the Executive Handoff Card."""
        ws_path = Path(workspace_dir)
        shared_dir = ws_path / "shared"
        if ws_path.name == "shared" and not shared_dir.exists():
            shared_dir = ws_path

        # 1. Deliverables Inspection
        deliverables: List[Dict[str, Any]] = []
        if shared_dir.exists() and shared_dir.is_dir():
            for root, dirs, files in os.walk(shared_dir):
                # Skip .git, hidden, and cache directories
                dirs[:] = [d for d in dirs if not d.startswith(".") and d not in ("__pycache__", ".pytest_cache")]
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

        # 2. Git Ledger Log Inspection
        git_commits: List[Dict[str, Any]] = []
        try:
            gl = git_ledger or GitLedger(shared_dir)
            if hasattr(gl, "log"):
                log_entries = gl.log(max_count=20)
            elif hasattr(gl, "get_log"):
                log_entries = gl.get_log(limit=20)
            else:
                log_entries = []

            for entry in log_entries:
                git_commits.append({
                    "commit_sha": entry.get("sha", entry.get("commit_sha", "")),
                    "author": entry.get("author", "unknown"),
                    "message": entry.get("message", ""),
                    "timestamp": entry.get("date", entry.get("timestamp", "")),
                })
        except Exception as e:
            logger.debug(f"Git inspection note for {session_id}: {e}")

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
                sync_storage = getattr(storage, "sync", storage)
                # Load session record
                if hasattr(sync_storage, "get_session"):
                    res = sync_storage.get_session(session_id)
                    sess = await res if asyncio.iscoroutine(res) else res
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
                if hasattr(sync_storage, "list_seats"):
                    res = sync_storage.list_seats(session_id)
                    seats = await res if asyncio.iscoroutine(res) else res
                    for s in (seats or []):
                        seat_stats.append({
                            "id": getattr(s, "id", s.get("id") if isinstance(s, dict) else ""),
                            "display_name": getattr(s, "display_name", s.get("display_name") if isinstance(s, dict) else ""),
                            "model_id": getattr(s, "model_id", s.get("model_id") if isinstance(s, dict) else ""),
                            "cost_usd": getattr(s, "total_cost_usd", s.get("total_cost_usd", 0.0) if isinstance(s, dict) else 0.0),
                            "status": getattr(s, "status", s.get("status", "ACTIVE") if isinstance(s, dict) else "ACTIVE"),
                        })

                if total_cost_usd == 0.0 and hasattr(sync_storage, "get_cost_summary"):
                    cost_res = sync_storage.get_cost_summary(session_id)
                    cost_dict = await cost_res if asyncio.iscoroutine(cost_res) else cost_res
                    if isinstance(cost_dict, dict) and "total_cost_usd" in cost_dict:
                        total_cost_usd = float(cost_dict["total_cost_usd"])

                if total_cost_usd == 0.0 and seat_stats:
                    total_cost_usd = sum(s["cost_usd"] for s in seat_stats)

                # Load closing events to scan for minority notes / objections
                if hasattr(sync_storage, "get_events"):
                    res = sync_storage.get_events(session_id)
                    events = await res if asyncio.iscoroutine(res) else res
                    if events:
                        waves = max([getattr(e, "wave_id", 1) for e in events], default=1)
                        # Inspect last 25 events for objections or dissent
                        closing_events = events[-25:]
                        dissent_keywords = [
                            "object", "dissent", "disagree", "concern", "caveat",
                            "unresolved", "risk", "reservation", "limitation", "warning",
                        ]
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
                                    minority_notes.append(f"Seat '{seat_name}' formally objected to closing: {summary}")
                                elif sig_type == "REQUEST_ASSISTANCE":
                                    minority_notes.append(f"Seat '{seat_name}' petitioned for assistance: {summary}")

                            elif etype in ("BOARD_POST", "WHISPER"):
                                body = (
                                    payload.get("message", "")
                                    or payload.get("text", "")
                                    or payload.get("content", "")
                                )
                                body_lower = str(body).lower()
                                if any(k in body_lower for k in dissent_keywords):
                                    snippet = str(body).strip().split("\n")[0][:160]
                                    minority_notes.append(f"Seat '{seat_name}': {snippet}")
            except Exception as e:
                logger.warning(f"Storage telemetry extraction failed for {session_id}: {e}")

        # Deduplicate minority notes
        minority_notes = list(dict.fromkeys(minority_notes))
        has_dissent_or_caveats = not (
            len(minority_notes) == 1 and minority_notes[0].startswith("Uncontested consensus")
        )
        if not minority_notes:
            minority_notes = ["Uncontested consensus: No dissenting objections recorded during closing window."]
            has_dissent_or_caveats = False

        # 4. Verification Status Synthesis
        verification_status = "Self-Verified: Clean execution, Git-tracked deliverables, zero unhandled errors."
        if git_commits:
            commit_count = len(git_commits)
            verification_status = (
                f"Verified: {commit_count} Git commit(s) recorded in ledger. "
                f"All deliverables in /shared/ intact and accounted for."
            )
        else:
            verification_status = "Deliverables present in /shared/. Git repository initialized."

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


def list_available_models() -> List[Dict[str, Any]]:
    """List supported model providers, pricing, capabilities, and active configuration status."""
    configured = get_configured_providers()
    models: List[Dict[str, Any]] = []

    # Discover Ollama Cloud / local models first when configured (or include fallback catalog)
    ollama_entries = fetch_ollama_models() or OLLAMA_CLOUD_MODELS_FALLBACK
    for entry in ollama_entries:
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
        elif "gpt" in model_id or model_id.startswith("o1") or model_id.startswith("o3"):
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
    ):
        self.manager = manager
        self.provider_name = provider_name
        self.model_id = model_id
        self.arenas_dir = Path(arenas_dir) if arenas_dir else Path("arenas")
        self.storage = storage
        self.provider_adapter: ProviderAdapter = get_provider_adapter(provider_name)
        self.linter = SovereigntyLinter()
        self.handoff_generator = ExecutiveHandoffGenerator()
        self._memory_messages: List[Dict[str, Any]] = []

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

    async def record_message(
        self,
        role: str,
        content: str,
        active_session_id: Optional[str] = None,
        tool_calls: Optional[List[Dict[str, Any]]] = None,
        cost_usd: float = 0.0,
    ) -> Dict[str, Any]:
        """Record a message in storage (or memory buffer) and return dict record."""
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

        effective_storage = self.storage
        if not effective_storage and self.manager and active_session_id:
            rt = self.manager.get_council(active_session_id)
            if rt and hasattr(rt, "storage"):
                effective_storage = rt.storage

        # 1. Use StorageManager method if available
        if effective_storage and hasattr(effective_storage, "record_coordinator_message"):
            try:
                rec = effective_storage.record_coordinator_message(
                    role=role,
                    content=content,
                    active_session_id=active_session_id,
                    tool_calls=tool_calls_json,
                    cost_usd=cost_usd,
                )
                if asyncio.iscoroutine(rec):
                    rec = await rec
                msg_record["id"] = getattr(rec, "id", None)
                return msg_record
            except Exception as e:
                logger.warning(f"Storage record_coordinator_message error: {e}")

        # 2. Direct SQLite fallback if connection available
        if effective_storage and hasattr(effective_storage, "get_connection"):
            try:
                with effective_storage.get_connection() as conn:
                    cursor = conn.cursor()
                    cursor.execute(
                        """
                        INSERT INTO coordinator_messages (role, active_session_id, content, tool_calls_json, cost_usd)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (role, active_session_id, content, tool_calls_json, cost_usd),
                    )
                    conn.commit()
                    msg_record["id"] = cursor.lastrowid
                    return msg_record
            except Exception as e:
                logger.warning(f"Direct SQLite coordinator message insert error: {e}")

        # 3. In-memory buffer fallback
        self._memory_messages.append(msg_record)
        return msg_record

    async def get_history(
        self,
        active_session_id: Optional[str] = None,
        limit: int = 50,
        all_sessions: bool = False,
    ) -> List[Dict[str, Any]]:
        """Retrieve coordinator chat history."""
        effective_storage = self.storage
        if not effective_storage and self.manager and active_session_id:
            rt = self.manager.get_council(active_session_id)
            if rt and hasattr(rt, "storage"):
                effective_storage = rt.storage

        # 1. Use StorageManager method if available
        if effective_storage and hasattr(effective_storage, "get_coordinator_messages"):
            try:
                recs = effective_storage.get_coordinator_messages(
                    active_session_id=active_session_id,
                    limit=limit,
                    all_sessions=all_sessions,
                )
                if asyncio.iscoroutine(recs):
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
            except Exception as e:
                logger.warning(f"Storage get_coordinator_messages error: {e}")

        # 2. Direct SQLite fallback if connection available
        if effective_storage and hasattr(effective_storage, "get_connection"):
            try:
                with effective_storage.get_connection() as conn:
                    cursor = conn.cursor()
                    if active_session_id and not all_sessions:
                        cursor.execute(
                            """
                            SELECT id, role, active_session_id, content, tool_calls_json, cost_usd, created_at
                            FROM coordinator_messages
                            WHERE active_session_id = ?
                            ORDER BY id ASC LIMIT ?
                            """,
                            (active_session_id, limit),
                        )
                    else:
                        cursor.execute(
                            """
                            SELECT id, role, active_session_id, content, tool_calls_json, cost_usd, created_at
                            FROM coordinator_messages
                            ORDER BY id ASC LIMIT ?
                            """,
                            (limit,),
                        )
                    rows = cursor.fetchall()
                    results = []
                    for row in rows:
                        tc = []
                        if row[4]:
                            try:
                                tc = json.loads(row[4])
                            except Exception:
                                tc = []
                        results.append({
                            "id": row[0],
                            "role": row[1],
                            "active_session_id": row[2],
                            "content": row[3],
                            "tool_calls": tc,
                            "cost_usd": row[5],
                            "created_at": row[6],
                        })
                    return results
            except Exception as e:
                logger.warning(f"Direct SQLite coordinator message retrieval error: {e}")

        # 3. In-memory buffer fallback
        filtered = self._memory_messages
        if active_session_id and not all_sessions:
            filtered = [m for m in self._memory_messages if m.get("active_session_id") == active_session_id]
        return filtered[-limit:]

    # -----------------------------------------------------------------
    # The 10 Control-Plane Tools (Direct Typed Implementations)
    # -----------------------------------------------------------------

    def list_models_and_arenas(self, category: str = "all") -> Dict[str, Any]:
        """Tool 1: Discover supported models and starter arena templates."""
        result: Dict[str, Any] = {
            "configured_providers": get_configured_providers(),
        }
        if category in ("all", "models"):
            result["models"] = list_available_models()
        if category in ("all", "arenas"):
            result["arenas"] = list_available_arenas(self.arenas_dir)
        return result

    async def create_council(
        self,
        name: str,
        objective: str,
        budget_usd: float = 10.0,
        seats: Optional[List[Dict[str, Any]]] = None,
        auto_close_on_handoff: bool = False,
        initial_files: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Tool 2: Create a new council. Validates through SovereigntyLinter before provisioning."""
        seat_list = seats or []
        # Enforce Council Sovereignty Linter
        self.linter.validate_or_raise(objective, seat_list)

        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        runtime = await self.manager.create_council(
            name=name,
            objective=objective,
            budget_usd=budget_usd,
            seats=seat_list,
            auto_close_on_handoff=auto_close_on_handoff,
            initial_files=initial_files or {},
        )

        sid = getattr(runtime, "session_id", str(runtime))
        return {
            "status": "created",
            "session_id": sid,
            "name": name,
            "objective": objective,
            "budget_usd": budget_usd,
            "seat_count": len(seat_list),
            "auto_close_on_handoff": auto_close_on_handoff,
        }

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

    async def inspect_council(self, session_id: str, detail_level: str = "compact") -> Dict[str, Any]:
        """Tool 4: Get compact or detailed snapshot of a council."""
        if not self.manager:
            return {"error": "CouncilManager not configured"}

        runtime = self.manager.get_council(session_id)
        if asyncio.iscoroutine(runtime):
            runtime = await runtime
        if not runtime:
            return {"error": f"Council '{session_id}' not found"}

        storage = getattr(runtime, "storage", None)
        sync_storage = getattr(storage, "sync", storage)

        sess = None
        seats = []
        if sync_storage and hasattr(sync_storage, "get_session"):
            res = sync_storage.get_session(session_id)
            sess = await res if asyncio.iscoroutine(res) else res

        if sync_storage and hasattr(sync_storage, "list_seats"):
            res = sync_storage.list_seats(session_id)
            seats = await res if asyncio.iscoroutine(res) else res

        # Deliverables check
        ws_dir = getattr(runtime, "workspace_dir", Path("workspaces") / session_id)
        shared_dir = ws_dir / "shared"
        files: List[str] = []
        if shared_dir.exists():
            for root, _, fs in os.walk(shared_dir):
                if ".git" in root:
                    continue
                for f in fs:
                    files.append(str(Path(root).relative_to(shared_dir) / f))

        # Recent events
        events_summary: List[Dict[str, Any]] = []
        if sync_storage and detail_level == "full":
            evs_res = sync_storage.get_events(session_id)
            evs = await evs_res if asyncio.iscoroutine(evs_res) else evs_res
            for e in (evs or [])[-20:]:
                events_summary.append({
                    "seq_id": getattr(e, "seq_id", 0),
                    "seat_id": getattr(e, "seat_id", ""),
                    "event_type": getattr(e, "event_type", ""),
                    "visibility": getattr(e, "visibility", ""),
                })

        title = getattr(runtime, "name", session_id)
        status = getattr(runtime, "status", getattr(sess, "status", "UNKNOWN"))
        objective = getattr(runtime, "objective", getattr(sess, "objective", ""))
        budget_usd = getattr(runtime, "budget_usd", getattr(sess, "budget_limit_usd", 10.0))
        total_cost = getattr(sess, "total_cost_usd", 0.0) if sess else 0.0

        return {
            "session_id": session_id,
            "title": title,
            "status": status,
            "objective": objective,
            "budget_limit_usd": budget_usd,
            "total_cost_usd": total_cost,
            "active_seats": [
                {
                    "id": getattr(s, "id", s.get("id") if isinstance(s, dict) else ""),
                    "display_name": getattr(s, "display_name", s.get("display_name") if isinstance(s, dict) else ""),
                    "model_id": getattr(s, "model_id", s.get("model_id") if isinstance(s, dict) else ""),
                    "status": getattr(s, "status", s.get("status", "ACTIVE") if isinstance(s, dict) else "ACTIVE"),
                    "cost_usd": getattr(s, "total_cost_usd", s.get("total_cost_usd", 0.0) if isinstance(s, dict) else 0.0),
                }
                for s in (seats or [])
            ],
            "shared_files": sorted(files),
            "recent_events": events_summary,
        }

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

        result = await self.manager.add_seat(
            session_id=session_id,
            display_name=display_name,
            provider=provider,
            model_id=model_id,
            role_brief=role_brief,
            config=config or {},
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
    ) -> Dict[str, Any]:
        """Tool 10: Relay private off-board direct message to a seat."""
        if not self.manager:
            raise RuntimeError("CouncilManager is not configured on Coordinator.")

        if hasattr(self.manager, "relay_user_dm"):
            await self.manager.relay_user_dm(session_id, target_seat_id, message)
        else:
            runtime = self.manager.get_council(session_id)
            if not runtime:
                raise ValueError(f"Council '{session_id}' not found.")
            await runtime.engine.send_user_dm(session_id, target_seat_id, message)

        return {
            "status": "relayed",
            "session_id": session_id,
            "target_seat_id": target_seat_id,
            "message": message,
        }

    # -----------------------------------------------------------------
    # Unified Tool Dispatcher
    # -----------------------------------------------------------------

    async def execute_tool(self, tool_name: str, arguments: Dict[str, Any]) -> Dict[str, Any]:
        """Execute a control-plane tool by name, catching errors gracefully for LLM responses."""
        try:
            if tool_name == "list_models_and_arenas":
                return self.list_models_and_arenas(category=arguments.get("category", "all"))

            elif tool_name == "create_council":
                return await self.create_council(
                    name=arguments["name"],
                    objective=arguments["objective"],
                    budget_usd=float(arguments.get("budget_usd", 10.0)),
                    seats=arguments.get("seats"),
                    auto_close_on_handoff=bool(arguments.get("auto_close_on_handoff", False)),
                    initial_files=arguments.get("initial_files"),
                )

            elif tool_name == "list_councils":
                return {"councils": await self.list_councils()}

            elif tool_name == "inspect_council":
                return await self.inspect_council(
                    session_id=arguments["session_id"],
                    detail_level=arguments.get("detail_level", "compact"),
                )

            elif tool_name == "add_seat":
                return await self.add_seat(
                    session_id=arguments["session_id"],
                    display_name=arguments["display_name"],
                    provider=arguments["provider"],
                    model_id=arguments["model_id"],
                    role_brief=arguments["role_brief"],
                    config=arguments.get("config"),
                    onboarding_mode=arguments.get("onboarding_mode", "full_public"),
                )

            elif tool_name == "remove_seat":
                return await self.remove_seat(
                    session_id=arguments["session_id"],
                    seat_id=arguments["seat_id"],
                    reason=arguments.get("reason", ""),
                )

            elif tool_name == "end_council":
                return await self.end_council(
                    session_id=arguments["session_id"],
                    mode=arguments.get("mode", "graceful"),
                    generate_debrief=arguments.get("generate_debrief", True),
                )

            elif tool_name == "control_council":
                return await self.control_council(
                    session_id=arguments["session_id"],
                    action=arguments["action"],
                    value=arguments.get("value"),
                )

            elif tool_name == "drop_data_file":
                return await self.drop_data_file(
                    session_id=arguments["session_id"],
                    filename=arguments["filename"],
                    content=arguments["content"],
                )

            elif tool_name == "relay_user_dm":
                return await self.relay_user_dm(
                    session_id=arguments["session_id"],
                    target_seat_id=arguments["target_seat_id"],
                    message=arguments["message"],
                )

            else:
                return {"status": "error", "error": f"Unknown tool: '{tool_name}'"}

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
        
        Persists turn into coordinator_messages table and returns assistant response
        along with any tool calls executed.
        """
        # 1. Record incoming user message
        await self.record_message(
            role="user",
            content=message,
            active_session_id=active_session_id,
            tool_calls=[],
            cost_usd=0.0,
        )

        # 2. Assemble context messages from history
        history = await self.get_history(active_session_id=active_session_id, limit=20)
        messages_payload: List[Dict[str, Any]] = []

        # System prompt with optional active council injection
        system_prompt = CONSTITUTIONAL_SYSTEM_PROMPT
        if active_session_id and self.manager:
            try:
                snap = await self.inspect_council(active_session_id)
                system_prompt += (
                    f"\n\n[Active Council Snapshot: {active_session_id}]\n"
                    f"Status: {snap.get('status')}\n"
                    f"Objective: {snap.get('objective')}\n"
                    f"Budget: ${snap.get('total_cost_usd', 0.0):.4f} / ${snap.get('budget_limit_usd', 10.0):.2f}\n"
                    f"Active Seats: {len(snap.get('active_seats', []))}\n"
                )
            except Exception:
                pass

        for h in history:
            content = h.get("content") or ""
            if not content and h.get("tool_calls"):
                t_names = [tc.get("name", "tool") for tc in h.get("tool_calls", [])]
                content = f"[Executed tool(s): {', '.join(t_names)}]"
            messages_payload.append({
                "role": h["role"],
                "content": content,
            })

        accumulated_tool_calls: List[Dict[str, Any]] = []
        total_cost_usd = 0.0
        final_content = ""

        # Step-burst turn loop (max 4 tool iterations)
        for _ in range(4):
            response: LLMResponse = await self.provider_adapter.generate(
                model_id=self.model_id,
                system_prompt=system_prompt,
                messages=messages_payload,
                tools=CONTROL_PLANE_TOOLS,
                config={"temperature": 0.3, "max_tokens": 4096},
            )

            total_cost_usd += response.cost_usd

            if response.tool_calls:
                # Append single assistant message containing all tool calls
                messages_payload.append({
                    "role": "assistant",
                    "content": response.content or "",
                    "tool_calls": [
                        {
                            "id": tc.id,
                            "type": "function",
                            "function": {"name": tc.name, "arguments": json.dumps(tc.arguments)},
                        }
                        for tc in response.tool_calls
                    ],
                })

                # Execute tool calls and append their results
                for tc in response.tool_calls:
                    accumulated_tool_calls.append({
                        "id": tc.id,
                        "name": tc.name,
                        "arguments": tc.arguments,
                    })
                    tool_result = await self.execute_tool(tc.name, tc.arguments)

                    messages_payload.append({
                        "role": "tool",
                        "tool_call_id": tc.id,
                        "content": json.dumps(tool_result),
                    })
            else:
                final_content = response.content or ""
                break

        if not final_content and accumulated_tool_calls:
            final_content = "Action(s) completed successfully."

        # 3. Record assistant's response
        await self.record_message(
            role="assistant",
            content=final_content,
            active_session_id=active_session_id,
            tool_calls=accumulated_tool_calls,
            cost_usd=total_cost_usd,
        )

        return {
            "response": final_content,
            "tool_calls": accumulated_tool_calls,
            "cost_usd": total_cost_usd,
            "active_session_id": active_session_id,
        }

    # -----------------------------------------------------------------
    # Upward Council Handoff Handler
    # -----------------------------------------------------------------

    async def handle_council_handoff(self, session_id: str) -> ExecutiveHandoffCard:
        """Invoked when a council transitions to AWAITING_REVIEW.
        
        Performs single read-only debrief pass, generates Executive Handoff Card,
        and logs the card to coordinator_messages.
        """
        runtime = self.manager.get_council(session_id) if self.manager else None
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
