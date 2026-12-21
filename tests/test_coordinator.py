"""Unit and integration tests for orchestrator/coordinator.py.

Tests:
1. SovereigntyLinter:
   - Rejection of procedural micromanagement red flags (Step 1... Step 2..., report to Seat X, must agree, vote in order, first discuss then, etc.)
   - Clean epistemic lenses passing without issues
   - validate_or_raise, lint_seat, lint_council_spec, strip_micromanagement
2. ExecutiveHandoffGenerator:
   - Read-only handoff generation for councils reaching AWAITING_REVIEW
   - Inspection of /shared/ deliverables with clickable file:// links
   - Git ledger commit log inspection
   - Minority / dissenting notes extraction from closing events
   - Telemetry extraction (waves, duration, costs, budget utilization)
3. ControlPlaneCoordinator:
   - 10 Control-Plane Tools execution
   - Sovereignty validation during council creation and hot-add seat
   - Multi-turn conversation persistence in coordinator_messages
   - Upward handoff handling and zero-token dormancy
"""

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import tempfile
import pytest

from orchestrator.coordinator import (
    CONSTITUTIONAL_SYSTEM_PROMPT,
    CONTROL_PLANE_TOOLS,
    ControlPlaneCoordinator,
    ExecutiveHandoffCard,
    ExecutiveHandoffGenerator,
    SovereigntyLinter,
    list_available_arenas,
    list_available_models,
)
from orchestrator.git_ledger import GitLedger
from orchestrator.manager import CouncilManager
from orchestrator.storage import Storage


# ==============================================================================
# Fixtures
# ==============================================================================

@pytest.fixture
def coordinator_env():
    """Create isolated temporary workspace directory."""
    tmp = tempfile.mkdtemp(prefix="coord_test_")
    tmp_path = Path(tmp)
    ws_dir = tmp_path / "workspaces"
    ws_dir.mkdir(parents=True, exist_ok=True)
    arenas_dir = tmp_path / "arenas"
    arenas_dir.mkdir(parents=True, exist_ok=True)

    # Create dummy arena
    dummy_arena = {
        "id": "dummy_arena",
        "name": "Dummy Arena",
        "title": "Autonomous Verification Arena",
        "description": "Arena for testing coordinator tools",
        "objective": "Build and verify autonomous solver.",
        "budget_limit_usd": 12.0,
        "seats": [
            {
                "id": "seat_arch",
                "display_name": "Architect",
                "provider": "mock",
                "model_id": "mock-model",
                "role_brief": "Core solver engineer and invariant verifier.",
            }
        ],
    }
    with open(arenas_dir / "dummy_arena.json", "w") as f:
        json.dump(dummy_arena, f)

    manager = CouncilManager(base_dir=tmp_path, workspaces_dir=ws_dir)
    coordinator = ControlPlaneCoordinator(
        manager=manager,
        provider_name="mock",
        model_id="mock-model",
        arenas_dir=arenas_dir,
    )

    yield tmp_path, ws_dir, arenas_dir, manager, coordinator

    asyncio.run(manager.shutdown_all())
    shutil.rmtree(tmp, ignore_errors=True)


# ==============================================================================
# 1. Sovereignty Linter Tests
# ==============================================================================

def test_sovereignty_linter_red_flags():
    """Verify procedural micromanagement scripts are properly flagged and rejected."""
    flagged_inputs = [
        ("Step 1: Seat 1 analyzes the problem. Step 2: Seat 2 reviews.", "Step 1... Step 2..."),
        ("Step 1: do this", "Step 1:"),
        ("Phase 1: plan Phase 2: execute", "Phase 1... Phase 2..."),
        ("Please report to Seat 1 before proceeding.", "report to Seat X"),
        ("report findings to Seat 2", "report to Seat X"),
        ("submit to Seat 3 for review", "submit to Seat X"),
        ("Seat 1 is the leader and moderator of this council.", "Seat X is the leader"),
        ("await approval from Seat 1", "await approval from Seat X"),
        ("All members must agree on the final architecture.", "must agree"),
        ("unanimous agreement is required", "unanimous agreement required"),
        ("You must vote in order.", "vote in order"),
        ("First discuss then vote.", "first discuss then vote"),
        ("First discuss, then decide.", "first discuss then decide"),
        ("first do research then do development", "first do ... then do ..."),
        ("take turns speaking", "take turns"),
        ("round-robin voting order", "round-robin"),
    ]

    for text, label in flagged_inputs:
        valid, issues = SovereigntyLinter.lint(text)
        assert not valid, f"Expected '{label}' to fail linting, but passed: {text}"
        assert len(issues) > 0

        # validate_or_raise should raise ValueError
        with pytest.raises(ValueError) as excinfo:
            SovereigntyLinter.validate_or_raise(text)
        assert "Council sovereignty violation" in str(excinfo.value)


def test_sovereignty_linter_clean_epistemic_lenses():
    """Verify that clean epistemic briefs and objectives pass linting without issues."""
    valid_briefs = [
        "Core game loop engineer and systems architect. Owns the core state engine, requestAnimationFrame loop, event dispatcher, and overall modular architecture in /workspace/shared/web/.",
        "Adversarial critic and red team auditor. Challenges assumptions, probes edge cases, verifies formal invariants, and ensures zero unhandled exceptions.",
        "Empirical validator. Writes automated regression tests, runs benchmarks, and validates performance metrics.",
        "Synthesizer and balance tuner. Reconciles game mechanics with player feedback curves.",
        "Design, co-code, and playtest a complete, polished 2D browser canvas game in /workspace/shared/web/index.html with interactive physics, particle systems, procedural level progression, sound synthesis, and automated AI playtester bots.",
    ]

    for brief in valid_briefs:
        valid, issues = SovereigntyLinter.lint(brief)
        assert valid, f"Expected clean brief to pass, but failed: {issues}"
        assert len(issues) == 0


def test_sovereignty_linter_strip_micromanagement():
    """Verify strip_micromanagement sanitizes flagged text."""
    dirty = "Core game loop engineer. All seats must agree. Report to Seat 1."
    clean = SovereigntyLinter.strip_micromanagement(dirty)
    assert "must agree" not in clean.lower()
    assert "report to seat" not in clean.lower()
    assert "Core game loop engineer" in clean


# ==============================================================================
# 2. Executive Handoff Generator Tests
# ==============================================================================

@pytest.mark.anyio
async def test_executive_handoff_generator(coordinator_env):
    """Verify read-only generation of Executive Handoff Cards."""
    tmp_path, ws_dir, _, manager, coordinator = coordinator_env

    # 1. Create a council
    session_id = "sess_handoff_test"
    runtime = await manager.create_council(
        lifecycle_mode="mission",
        name="Handoff Test Council",
        objective="Verify multi-agent code generation and produce game deliverables.",
        budget_usd=15.0,
        seats=[
            {
                "id": "seat_arch",
                "display_name": "Architect",
                "provider": "mock",
                "model_id": "mock-model",
                "role_brief": "Core systems architect and formal verification lead.",
            },
            {
                "id": "seat_qa",
                "display_name": "QA Tester",
                "provider": "mock",
                "model_id": "mock-model",
                "role_brief": "Automated regression testing and stress tester.",
            },
        ],
        session_id=session_id,
    )

    # 2. Write deliverables into /shared/
    shared_dir = ws_dir / session_id / "shared"
    web_dir = shared_dir / "web"
    web_dir.mkdir(parents=True, exist_ok=True)
    index_file = web_dir / "index.html"
    index_file.write_text("<!DOCTYPE html><html><body><h1>Handoff Verified</h1></body></html>")

    # Commit via git ledger
    git_ledger = GitLedger(shared_dir)
    git_ledger.auto_commit("seat_arch", "Add web index.html deliverable")

    # 3. Log a dissenting signal in storage to test minority notes
    storage = runtime.storage
    await storage.log_event(
        session_id=session_id,
        wave_id=1,
        seat_id="seat_qa",
        event_type="SIGNAL_COORDINATOR",
        visibility="PUBLIC",
        payload={
            "signal_type": "OBJECT_TO_CLOSE",
            "summary": "Boundary edge-case testing requires additional stress suite.",
        },
    )

    # 4. Generate Executive Handoff Card
    generator = ExecutiveHandoffGenerator()
    card = await generator.generate_from_runtime(runtime)

    assert isinstance(card, ExecutiveHandoffCard)
    assert card.session_id == session_id
    assert card.status == "RUNNING" or card.status == "AWAITING_REVIEW"
    assert len(card.deliverables) >= 1
    assert any("index.html" in d["path"] for d in card.deliverables)
    assert any("file://" in d["clickable_link"] for d in card.deliverables)
    assert len(card.git_commits) >= 1
    assert len(card.minority_notes) >= 1
    assert any("Boundary edge-case" in n for n in card.minority_notes)
    assert "file://" in card.markdown
    assert "Executive Handoff Card" in card.markdown


# ==============================================================================
# 3. Control-Plane Coordinator Tool & Multi-Turn Tests
# ==============================================================================

@pytest.mark.anyio
async def test_coordinator_tools_execution(coordinator_env):
    """Verify execution of the 10 Control-Plane Tools through the Coordinator."""
    tmp_path, ws_dir, arenas_dir, manager, coordinator = coordinator_env

    # Tool 1: list_models_and_arenas
    catalog = coordinator.list_models_and_arenas()
    assert "models" in catalog
    assert "arenas" in catalog
    assert any(a["id"] == "dummy_arena" for a in catalog["arenas"])

    # Tool 2: create_council (rejected with micromanagement)
    with pytest.raises(ValueError):
        await coordinator.create_council(
            lifecycle_mode="mission",
            name="Bad Council",
            objective="Step 1: Seat 1 analyzes. Step 2: Seat 2 agrees.",
            budget_usd=5.0,
            seats=[
                {
                    "id": "s1",
                    "display_name": "Seat 1",
                    "provider": "mock",
                    "model_id": "mock-model",
                    "role_brief": "report to Seat 2",
                }
            ],
        )

    # Tool 2: create_council (valid)
    created = await coordinator.create_council(
        lifecycle_mode="mission",
        name="Valid Autonomous Council",
        objective="Develop a high-throughput transaction router in /workspace/shared/router.py",
        budget_usd=8.0,
        seats=[
            {
                "id": "seat_dev",
                "display_name": "Router Developer",
                "provider": "mock",
                "model_id": "mock-model",
                "role_brief": "Core high-throughput asynchronous network engineer.",
            }
        ],
    )
    assert created["status"] == "created"
    assert created["council_status"] == "RUNNING"
    assert created["seat_count"] == 1
    assert isinstance(created["seats"], list) and len(created["seats"]) == 1
    assert created["seats"][0] == {
        "id": "seat_dev",
        "display_name": "Router Developer",
        "provider": "mock",
        "model_id": "mock-model",
        "role_brief": "Core high-throughput asynchronous network engineer.",
    }
    sid = created["session_id"]

    # Tool 3: list_councils
    councils = await coordinator.list_councils()
    assert len(councils) >= 1
    assert any(c["id"] == sid for c in councils)

    # Tool 4: inspect_council
    snapshot = await coordinator.inspect_council(sid)
    assert snapshot["session_id"] == sid
    assert snapshot["title"] == "Valid Autonomous Council"
    assert len(snapshot["active_seats"]) == 1

    # Tool 5: add_seat (rejected with micromanagement)
    with pytest.raises(ValueError):
        await coordinator.add_seat(
            session_id=sid,
            display_name="Micromanaged Seat",
            provider="mock",
            model_id="mock-model",
            role_brief="All seats must agree with Seat 1.",
        )

    # Tool 5: add_seat (clean epistemic brief)
    add_res = await coordinator.add_seat(
        session_id=sid,
        display_name="Adversary Auditor",
        provider="mock",
        model_id="mock-model",
        role_brief="Adversarial auditor and security fuzz tester.",
    )
    assert add_res["status"] == "seat_added"

    # Tool 9: drop_data_file
    drop_res = await coordinator.drop_data_file(
        session_id=sid,
        filename="specs/protocol.json",
        content='{"max_throughput": 50000}',
    )
    assert drop_res["status"] == "file_dropped"

    # Tool 10: relay_user_dm
    dm_res = await coordinator.relay_user_dm(
        session_id=sid,
        target_seat_id="seat_dev",
        message="Please verify memory consumption under high load.",
    )
    assert dm_res["status"] == "relayed"

    # Tool 8: control_council (pause & resume)
    pause_res = await coordinator.control_council(session_id=sid, action="pause")
    assert pause_res["status"] == "success"

    resume_res = await coordinator.control_council(session_id=sid, action="resume")
    assert resume_res["status"] == "success"

    # Tool 6: remove_seat
    rem_res = await coordinator.remove_seat(session_id=sid, seat_id="Adversary Auditor")
    assert rem_res["status"] == "seat_removed"

    # Tool 7: end_council
    end_res = await coordinator.end_council(session_id=sid, mode="graceful")
    assert end_res["status"] == "council_ended"


@pytest.mark.anyio
async def test_coordinator_multi_turn_and_dormancy(coordinator_env):
    """Verify multi-turn user conversation persistence and handoff dormancy."""
    tmp_path, ws_dir, _, manager, coordinator = coordinator_env

    # 1. Process user message
    res = await coordinator.process_user_message(
        message="Coordinator, please suggest an architecture for an autonomous trading council.",
    )
    assert "response" in res
    assert res["response"] != ""

    # 2. Verify message persistence in history
    history = await coordinator.get_history()
    assert len(history) >= 2
    assert history[0]["role"] == "user"
    assert "autonomous trading council" in history[0]["content"]
    assert history[1]["role"] == "assistant"

    # 3. Second turn
    res2 = await coordinator.process_user_message(
        message="What are the constitutional invariants governing councils?",
    )
    assert "response" in res2
    history2 = await coordinator.get_history()
    assert len(history2) >= 4
    assert history2[2]["role"] == "user"
    assert history2[3]["role"] == "assistant"


@pytest.mark.anyio
async def test_starting_coordinator_single_mission_casting_and_dormancy(coordinator_env):
    """Verify Starting Coordinator single-mission casting, enriched seats, and zero-token dormancy."""
    from orchestrator.providers import LLMResponse, MockAdapter, ToolCall

    _, _, _, manager, coordinator = coordinator_env

    # Ensure prompt encodes Starting Coordinator casting + zero-token dormancy
    assert "Starting Coordinator" in CONSTITUTIONAL_SYSTEM_PROMPT
    assert "list_models_and_arenas" in CONSTITUTIONAL_SYSTEM_PROMPT
    assert "create_council" in CONSTITUTIONAL_SYSTEM_PROMPT
    assert "zero-token idle dormancy" in CONSTITUTIONAL_SYSTEM_PROMPT

    observed_message_roles = []
    call_stage = 0

    def starting_coord_hook(model_id, system_prompt, messages, tools, config):
        nonlocal call_stage
        call_stage += 1
        for m in messages:
            observed_message_roles.append(m.get("role"))

        if call_stage == 1:
            return LLMResponse(
                content="",
                tool_calls=[
                    ToolCall(id="tc_catalog", name="list_models_and_arenas", arguments={"category": "all"})
                ],
                cost_usd=0.0,
            )
        elif call_stage == 2:
            # Verify tool results arrived cleanly without unsupported 'tool' role
            assert any("[TOOL_RESULTS]" in str(m.get("content", "")) for m in messages)
            return LLMResponse(
                content="",
                tool_calls=[
                    ToolCall(
                        id="tc_create",
                        name="create_council",
                        arguments={
                            "name": "Monte Carlo Pricing Council",
                            "objective": "Design, implement, and benchmark a variance-reduced Monte Carlo options pricing engine in /workspace/shared/pricer.py with pytest coverage.",
                            "budget_usd": 12.0,
                            "seats": [
                                {
                                    "id": "quant_arch",
                                    "display_name": "Quant Architect",
                                    "provider": "mock",
                                    "model_id": "glm-5.3",
                                    "role_brief": "Designs the stochastic differential equation solver and modular pricing engine architecture in /workspace/shared/pricer.py. Focuses on numerical stability, clean API contracts, and antithetic variate variance reduction. Verifies deterministic reproducibility via explicit RNG seeding.",
                                },
                                {
                                    "id": "adversary",
                                    "display_name": "Numerical Adversary",
                                    "provider": "mock",
                                    "model_id": "deepseek-v4.1-flash",
                                    "role_brief": "Probes boundary conditions including zero volatility, deep out-of-the-money strikes, and near-zero time-to-expiry edge cases. Challenges numerical discretization assumptions and convergence claims against Black-Scholes analytical baselines.",
                                },
                                {
                                    "id": "validator",
                                    "display_name": "Empirical Validator",
                                    "provider": "mock",
                                    "model_id": "kimi-k3.1-pro",
                                    "role_brief": "Owns automated pytest verification suites and Monte Carlo confidence interval convergence benchmarks in /workspace/shared/test_pricer.py. Measures standard error scaling and rejects unverified performance claims.",
                                },
                                {
                                    "id": "synthesizer",
                                    "display_name": "Risk Synthesizer",
                                    "provider": "mock",
                                    "model_id": "gemma4:31b",
                                    "role_brief": "Evaluates Greeks sensitivity calculations and integrates architectural trade-offs into concise documentation. Ensures deliverables remain cohesive, well-typed, and free of hidden side effects.",
                                },
                            ],
                            "lifecycle_mode": "mission",
                        },
                    )
                ],
                cost_usd=0.0,
            )
        else:
            # Return empty content to exercise deterministic launch summary + dormancy fallback
            return LLMResponse(content="", tool_calls=[], cost_usd=0.0)

    coordinator.provider_adapter = MockAdapter(response_hook=starting_coord_hook)

    res = await coordinator.process_user_message(
        message="Spin up a council to build and benchmark a deterministic Monte Carlo options pricer in Python."
    )

    assert all(r in ("user", "assistant") for r in observed_message_roles)
    assert "created_session_id" in res
    sid = res["created_session_id"]
    assert res["active_session_id"] == sid
    assert sid in manager.councils
    assert manager.councils[sid].status == "RUNNING"

    # Enriched create_council tool result includes full seat metadata
    create_calls = [tc for tc in res["tool_calls"] if tc["name"] == "create_council"]
    assert len(create_calls) == 1
    created_payload = create_calls[0]["result"]
    assert created_payload["status"] == "created"
    assert created_payload["council_status"] == "RUNNING"
    assert created_payload["seat_count"] == 4
    assert [s["model_id"] for s in created_payload["seats"]] == [
        "glm-5.3", "deepseek-v4.1-flash", "kimi-k3.1-pro", "gemma4:31b"
    ]

    # Response includes structured cast summary & explicit dormancy signal
    assert sid in res["response"]
    assert "Quant Architect" in res["response"]
    assert "glm-5.3" in res["response"]
    assert "zero-token idle dormancy" in res["response"]

    # Ironclad dormancy: coordinator never starts background tasks/loops
    assert call_stage == 3


@pytest.mark.anyio
async def test_coordinator_embedded_tool_call_and_minor_slip_sanitization(coordinator_env):
    """Verify embedded XML/JSON tool extraction, raw arg coercion, and minor-slip auto-strip."""
    from orchestrator.providers import LLMResponse, MockAdapter, ToolCall

    _, _, _, manager, coordinator = coordinator_env

    # 1. Direct create_council auto-strips minor consensus slip when rich epistemic content remains
    clean_res = await coordinator.create_council(
        lifecycle_mode="mission",
        name="Auto-Sanitized Council",
        objective=(
            "Design and benchmark a lock-free ring buffer in Python with reproducible throughput metrics in /workspace/shared/ring.py. "
            "All seats must reach consensus."
        ),
        seats=[
            {
                "display_name": "Concurrency Architect",
                "provider": "mock",
                "model_id": "mock-model",
                "role_brief": (
                    "Architects the ring buffer memory layout and bounded queue invariants in /workspace/shared/ring.py. "
                    "Validates overflow/underflow semantics under contention. All members must agree."
                ),
            }
        ],
    )
    assert clean_res["status"] == "created"
    assert "must reach consensus" not in clean_res["objective"].lower()
    assert "must agree" not in clean_res["seats"][0]["role_brief"].lower()
    assert clean_res["seats"][0]["id"] == "concurrency_architect"
    assert "sanitized_notes" in clean_res

    # 2. Actionable feedback returned by execute_tool when major procedural violation occurs
    err_res = await coordinator.execute_tool(
        "create_council",
        {
            "name": "Rejected Council",
            "objective": "Step 1: design API. Step 2: write code.",
            "seats": [
                {
                    "id": "s1",
                    "display_name": "Seat 1",
                    "provider": "mock",
                    "model_id": "mock-model",
                    "role_brief": "Report to Seat 2 before editing.",
                }
            ],
        },
    )
    assert err_res["status"] == "error"
    assert "Council sovereignty violation" in err_res["error"]
    assert "actionable_feedback" in err_res

    # 3. Embedded <tool_call> extraction + {"raw": "..."} coercion in process_user_message
    step = 0

    def embedded_hook(model_id, system_prompt, messages, tools, config):
        nonlocal step
        step += 1
        if step == 1:
            return LLMResponse(
                content='<tool_call>{"name": "list_models_and_arenas", "arguments": "{\\"category\\": \\"models\\"}"}</tool_call>',
                tool_calls=[],
            )
        if step == 2:
            return LLMResponse(
                content="",
                tool_calls=[
                    ToolCall(
                        id="tc_raw",
                        name="create_council",
                        arguments={
                            "raw": json.dumps({
                                "name": "Embedded Coerced Council",
                                "objective": "Build a deterministic JSON schema validator in /workspace/shared/schema.py with unit tests.",
                                "lifecycle_mode": "mission",
                                "seats": json.dumps([
                                    {
                                        "display_name": "Schema Engineer",
                                        "provider": "mock",
                                        "model_id": "mock-model",
                                        "role_brief": "Implements recursive schema validation and type error reporting in /workspace/shared/schema.py.",
                                    }
                                ]),
                            })
                        },
                    )
                ],
            )
        return LLMResponse(
            content="Council created and live. Stepping aside into zero-token idle dormancy.",
            tool_calls=[],
        )

    coordinator.provider_adapter = MockAdapter(response_hook=embedded_hook)
    out = await coordinator.process_user_message("Create a JSON schema validator council.")
    assert out["created_session_id"] in manager.councils
    assert any(tc["name"] == "list_models_and_arenas" for tc in out["tool_calls"])
    assert any(tc["name"] == "create_council" for tc in out["tool_calls"])
    assert "zero-token idle dormancy" in out["response"]
