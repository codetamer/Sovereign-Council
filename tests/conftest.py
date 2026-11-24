"""Pytest configuration and shared fixtures for Sovereign Multi-Seat AI Council tests."""

import os
import shutil
import tempfile
from pathlib import Path
import pytest

@pytest.fixture
def anyio_backend():
    return "asyncio"

@pytest.fixture
def temp_workspace():
    """Create a temporary workspace directory mimicking workspaces/<session_id>/."""
    tmp = tempfile.mkdtemp(prefix="council_test_ws_")
    ws_path = Path(tmp)
    shared_dir = ws_path / "shared"
    private_dir = ws_path / "private"
    run_dir = ws_path / "run"
    stubs_dir = ws_path / "bridge_stubs"

    shared_dir.mkdir(parents=True, exist_ok=True)
    private_dir.mkdir(parents=True, exist_ok=True)
    run_dir.mkdir(parents=True, exist_ok=True)
    stubs_dir.mkdir(parents=True, exist_ok=True)

    # Subdirectories in shared
    (shared_dir / "web").mkdir(exist_ok=True)
    (shared_dir / "papers").mkdir(exist_ok=True)
    (shared_dir / "tools").mkdir(exist_ok=True)

    # Seat private directories
    (private_dir / "seat_1").mkdir(exist_ok=True)
    (private_dir / "seat_2").mkdir(exist_ok=True)
    (private_dir / "seat_3").mkdir(exist_ok=True)

    yield ws_path

    # Teardown
    shutil.rmtree(tmp, ignore_errors=True)
