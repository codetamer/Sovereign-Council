"""End-to-End Council Integration Test matching Section 12 of Master Architecture Plan."""

import os
import json
import pytest
from pathlib import Path
from orchestrator.storage import Storage, AsyncStorage, SeatRecord
from orchestrator.git_ledger import GitLedger
from orchestrator.sandbox import SandboxRunner
from orchestrator.engine import CouncilEngine
from orchestrator.providers import MockAdapter, LLMResponse, ToolCall
from orchestrator.watchdog import Watchdog

@pytest.mark.anyio
async def test_e2e_sovereign_council_lifecycle(temp_workspace, monkeypatch):
    """Full End-to-End Council verification:
    1. Tick-0 Blind Opening: All seats awake in parallel.
    2. Shared Live Workspace & Git Auto-Commit: Co-authoring /shared/web/index.html.
    3. Strict Visibility Projection: Whispers & Thoughts remain private.
    4. Off-board DM: Steering a single seat.
    5. Zero-Token Parked state & Watchdog Quiet-Room detection.
    """
    sid = "sess_e2e_council_full"
    db_path = temp_workspace / "council.db"
    shared_dir = temp_workspace / "shared"
    private_dir = temp_workspace / "private"

    # Initialize storage & git ledger
    storage = AsyncStorage(str(db_path), session_id=sid)
    await storage.init_db()

    ledger = GitLedger(shared_dir)
    ledger.auto_init()

    sandbox = SandboxRunner()

    # Create session
    await storage.create_session(
        id=sid,
        title="Autonomous Game Studio",
        objective="Co-create an interactive WebGL canvas game in /shared/web/index.html",
        budget_limit_usd=10.0,
    )

    # Add 3 heterogeneous seats
    await storage.upsert_seat(SeatRecord("seat_1", sid, "Game Architect", "mock", "mock-arch-v1", "Lead Game Architect"))
    await storage.upsert_seat(SeatRecord("seat_2", sid, "Graphics Engineer", "mock", "mock-gfx-v1", "WebGL Shader Specialist"))
    await storage.upsert_seat(SeatRecord("seat_3", sid, "Game Balance Critic", "mock", "mock-critic-v1", "Balance & Game Theory Critic"))

    # Track broadcast events
    recorded_broadcasts = []
    def on_broadcast(ev):
        recorded_broadcasts.append(ev)

    # Initialize Council Engine
    engine = CouncilEngine(
        workspace_dir=temp_workspace,
        storage=storage,
        sandbox_runner=sandbox,
        git_ledger=ledger,
        event_broadcaster=on_broadcast,
        max_tool_steps_per_turn=4,
        debounce_ms=500.0,
    )

    # Custom response hook for mock models to simulate realistic council behavior
    turn_counts = {"seat_1": 0, "seat_2": 0, "seat_3": 0}

    def mock_council_behavior(model_id, system_prompt, messages, tools, config):
        # Identify which seat is calling by model_id
        if model_id == "mock-arch-v1":
            seat_id = "seat_1"
        elif model_id == "mock-gfx-v1":
            seat_id = "seat_2"
        else:
            seat_id = "seat_3"

        turn = turn_counts[seat_id]
        turn_counts[seat_id] += 1

        if seat_id == "seat_1" and turn == 0:
            # Seat 1 Blind Opening: Writes initial HTML game and posts to board
            return LLMResponse(
                content="I have scaffolded the game canvas in /shared/web/index.html. Calling graphics engineer for shaders.",
                thought="Designing particle system and loop architecture.",
                tool_calls=[
                    ToolCall(
                        id="call_w1",
                        name="write_file",
                        arguments={
                            "scope": "shared",
                            "path": "web/index.html",
                            "content": "<!DOCTYPE html><html><body><canvas id='game'></canvas><script>console.log('v1 init');</script></body></html>",
                        },
                    ),
                    ToolCall(
                        id="call_p1",
                        name="post_board",
                        arguments={
                            "message": "Scaffold ready in web/index.html. @seat_2 please enhance the render loop.",
                            "mentions": ["seat_2"],
                        },
                    ),
                ],
                cost_usd=0.001,
            )

        elif seat_id == "seat_2" and turn == 0:
            # Seat 2 Blind Opening: Posts general thoughts and whispers secret to seat_3
            return LLMResponse(
                content="Preparing shader library.",
                thought="Private analysis: canvas 2D vs WebGL trade-offs.",
                tool_calls=[
                    ToolCall(
                        id="call_wh1",
                        name="whisper",
                        arguments={
                            "to_seats": ["seat_3"],
                            "message": "Let us secretly benchmark seat_1's code before endorsing it.",
                        },
                    ),
                    ToolCall(
                        id="call_p2",
                        name="post_board",
                        arguments={
                            "message": "I will handle shaders once the core canvas is verified.",
                            "mentions": [],
                        },
                    ),
                ],
                cost_usd=0.001,
            )

        else:
            # Seat passes turn gracefully
            return LLMResponse(
                content="Satisfied with current state.",
                thought="No further actions required this round.",
                tool_calls=[
                    ToolCall(
                        id=f"call_pass_{seat_id}",
                        name="pass_turn",
                        arguments={"reason": "Awaiting peer updates"},
                    )
                ],
                cost_usd=0.0005,
            )

    # Monkeypatch get_provider_adapter to use our custom mock
    monkeypatch.setattr(
        "orchestrator.engine.get_provider_adapter",
        lambda provider_name, **kwargs: MockAdapter(response_hook=mock_council_behavior),
    )

    # 1. Step Session: Wave 1 (Blind Opening)
    await engine.step_session(sid, count=1)

    # Verify /shared/web/index.html was co-created
    game_file = shared_dir / "web" / "index.html"
    assert game_file.exists()
    assert "<canvas id='game'></canvas>" in game_file.read_text()

    # Verify Git Ledger auto-committed the change stamped with seat_1
    logs = ledger.log(max_count=5)
    assert len(logs) >= 2  # initial commit + write_file commit
    assert any("seat_1" in l["author"] for l in logs)

    # 2. Strict Visibility Proof
    seat1_events = await storage.get_visible_events(seat_id="seat_1", session_id=sid)
    seat2_events = await storage.get_visible_events(seat_id="seat_2", session_id=sid)
    seat3_events = await storage.get_visible_events(seat_id="seat_3", session_id=sid)

    # Whisper from seat_2 to seat_3:
    # Must appear in seat_2 (sender) and seat_3 (recipient)
    assert any(e.event_type == "WHISPER" for e in seat2_events)
    assert any(e.event_type == "WHISPER" for e in seat3_events)
    # Must NOT appear in seat_1
    assert not any(e.event_type == "WHISPER" for e in seat1_events)

    # Seat 2's private thought:
    # Must appear in seat_2, but NEVER in seat_1 or seat_3
    assert any("canvas 2D vs WebGL" in str(e.payload) for e in seat2_events)
    assert not any("canvas 2D vs WebGL" in str(e.payload) for e in seat1_events)
    assert not any("canvas 2D vs WebGL" in str(e.payload) for e in seat3_events)

    # 3. Off-Board User DM: Send secret guidance to seat_1
    await engine.send_user_dm(sid, "seat_1", "Observer tip: Switch to WebGL2 contexts.")
    seat1_after_dm = await storage.get_visible_events(seat_id="seat_1", session_id=sid)
    seat2_after_dm = await storage.get_visible_events(seat_id="seat_2", session_id=sid)

    assert any(e.event_type == "USER_DM" for e in seat1_after_dm)
    assert not any(e.event_type == "USER_DM" for e in seat2_after_dm)

    # 4. Observer Broadcast to board
    await engine.broadcast_observer_post(sid, "Observer challenge: double the frame rate target.")
    all_events = await storage.get_events(session_id=sid)
    assert any(e.event_type in ("OBSERVER_POST", "BOARD_POST") and "frame rate" in str(e.payload) for e in all_events)

    # 5. Quiet-Room & Budget Monitor Check
    watchdog = Watchdog()
    is_quiet = watchdog.is_quiet_room(["PARKED", "PARKED", "PARKED"], "RUNNING", pending_waves=0)
    assert is_quiet is True
    is_not_quiet = watchdog.is_quiet_room(["PARKED", "THINKING", "PARKED"], "RUNNING", pending_waves=0)
    assert is_not_quiet is False
    budget_ok = watchdog.check_budget_limit(0.05, 10.0)
    assert budget_ok is True
    budget_exceeded = watchdog.check_budget_limit(15.0, 10.0)
    assert budget_exceeded is False
