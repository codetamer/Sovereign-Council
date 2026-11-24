"""Unit tests for context builder and visibility projection (orchestrator/context_builder.py)."""

from pathlib import Path
import pytest

from orchestrator.context_builder import (
    ContextBuilder,
    Event,
    SeatInfo,
    check_context_ceiling,
    generate_workspace_manifest,
    project_visible_events,
)


@pytest.fixture
def sample_workspace(tmp_path: Path):
    shared = tmp_path / "shared"
    shared.mkdir(parents=True)
    (shared / "app.py").write_text("print('hello')", encoding="utf-8")
    private_s1 = tmp_path / "private" / "seat_1"
    private_s1.mkdir(parents=True)
    (private_s1 / "notes.txt").write_text("my notes", encoding="utf-8")
    return tmp_path


def test_strict_visibility_projection():
    events = [
        Event(seq_id=1, session_id="s1", wave_id=1, seat_id="seat_1", event_type="THOUGHT", visibility="PRIVATE", payload={"content": "Seat 1 private"}),
        Event(seq_id=2, session_id="s1", wave_id=1, seat_id="seat_2", event_type="THOUGHT", visibility="PRIVATE", payload={"content": "Seat 2 private"}),
        Event(seq_id=3, session_id="s1", wave_id=1, seat_id="seat_1", event_type="WHISPER", visibility="WHISPER", target_seats=["seat_2"], payload={"message": "Whisper to seat 2"}),
        Event(seq_id=4, session_id="s1", wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "Public statement"}),
        Event(seq_id=5, session_id="s1", wave_id=1, seat_id="Observer", event_type="USER_DM", visibility="USER_DM", target_seats=["seat_3"], payload={"message": "DM to seat 3"}),
    ]

    # Seat 1 visibility
    vis_1 = project_visible_events(events, "seat_1")
    seqs_1 = [e.seq_id for e in vis_1]
    assert seqs_1 == [1, 3, 4]  # Own thought, own whisper, public post. Excludes seat_2 thought and DM to seat_3.

    # Seat 2 visibility
    vis_2 = project_visible_events(events, "seat_2")
    seqs_2 = [e.seq_id for e in vis_2]
    assert seqs_2 == [2, 3, 4]  # Own thought, received whisper, public post. Excludes seat_1 thought and DM to seat_3.

    # Seat 3 visibility
    vis_3 = project_visible_events(events, "seat_3")
    seqs_3 = [e.seq_id for e in vis_3]
    assert seqs_3 == [4, 5]  # Public post, received DM. Excludes all private thoughts and whispers between 1 & 2.


def test_context_builder_prefix_cache_and_manifest(sample_workspace: Path):
    cb = ContextBuilder(workspace_dir=sample_workspace, max_context_tokens=1000)
    s1 = SeatInfo(id="seat_1", display_name="Architect", provider="mock", model_id="m1", role_brief="System Architect")
    s2 = SeatInfo(id="seat_2", display_name="Critic", provider="mock", model_id="m2", role_brief="Code Critic")

    events = [
        Event(seq_id=1, session_id="s1", wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "Init"}),
    ]

    pkg = cb.build_prompt_package(
        target_seat=s1,
        all_seats=[s1, s2],
        objective="Build game",
        events=events,
        wave_id=1,
    )

    # Check prefix contract
    assert "ENVIRONMENT PHYSICS" in pkg["system"]
    assert "System Architect" in pkg["system"]
    assert "Build game" in pkg["system"]

    # Check volatile tail contains manifest
    tail_message = pkg["messages"][-1]["content"]
    assert "app.py" in tail_message
    assert "notes.txt" in tail_message


def test_context_ceiling_and_rolling_checkpoint(sample_workspace: Path):
    cb = ContextBuilder(workspace_dir=sample_workspace, max_context_tokens=100)
    # Token ceiling calculation: 80 tokens on 100 max context is >= 75%
    assert check_context_ceiling(80, max_context_tokens=100, ceiling_ratio=0.75) is True
    assert check_context_ceiling(70, max_context_tokens=100, ceiling_ratio=0.75) is False

    s1 = SeatInfo(
        id="seat_1",
        display_name="Architect",
        provider="mock",
        model_id="m1",
        role_brief="Architect",
        context_checkpoint_seq_id=3,
        memory_checkpoint_text="Previous rounds established game mechanics.",
    )

    events = [
        Event(seq_id=1, session_id="s1", wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "Old post 1"}),
        Event(seq_id=2, session_id="s1", wave_id=1, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "Old post 2"}),
        Event(seq_id=3, session_id="s1", wave_id=2, seat_id="seat_1", event_type="BOARD_POST", visibility="PUBLIC", payload={"message": "Post 3"}),
    ]

    pkg = cb.build_prompt_package(s1, [s1], "Objective", events, wave_id=2)
    history_msg = pkg["messages"][0]["content"]

    # Older posts pruned, checkpoint inserted!
    assert "ROLLING MEMORY CHECKPOINT authored at seq_3" in history_msg
    assert "Previous rounds established game mechanics" in history_msg
    assert "Old post 1" not in history_msg
    assert "Post 3" in history_msg
