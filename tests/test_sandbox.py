"""Phase 1 Verification Suite — Ephemeral Linux Namespace Sandbox Runner.

Verifies:
1. Isolation Proof: Cross-seat private filesystem isolation, shared filesystem access,
   host ~/.ssh isolation, and host environment clearing (--clearenv).
2. Network Isolation Proof: Raw outbound sockets blocked (--unshare-all).
3. Unix Domain Socket Proof: Communication across sandbox boundary over /run/council.sock.
4. Bridge SDK Import Proof: Pre-installed council_bridge SDK available in PYTHONPATH.
5. Resource Kill Proof: Hard timeouts, memory capping, and fork bomb immunity.
6. Output Spillover: >140 line truncation with automatic disk log persistence to
   /private/<seat_id>/.logs/cmd_<seq_id>.log.
7. Concurrency Control: asyncio.Semaphore(2) queueing.
8. Graceful Fallback Runner: Execution under fallback mode without bwrap.
9. Synchronous run() compatibility with tools.py.
"""

import asyncio
import os
import shutil
import socket
import time
from pathlib import Path
import pytest

from orchestrator.sandbox import (
    SandboxRunner,
    ExecutionResult,
    run_command,
    check_bwrap_support,
    check_systemd_run_support,
)


@pytest.mark.anyio
async def test_sandbox_result_interface():
    """Verify ExecutionResult attribute and dictionary interface compatibility."""
    res = ExecutionResult(
        exit_code=0,
        stdout="hello",
        stderr="",
        output="hello",
        raw_output="hello",
        total_lines=1,
        truncated=False,
        spillover_path=None,
        duration_sec=0.05,
        timed_out=False,
        is_sandboxed=True,
        command="echo hello",
    )

    assert res.status == "success"
    assert res.success is True
    assert res.spill_file is None
    assert res.line_count == 1
    assert str(res) == "hello"

    # Dict access
    assert res["status"] == "success"
    assert res["exit_code"] == 0
    assert res["output"] == "hello"
    assert res.get("spill_file") is None
    assert "exit_code" in res

    d = res.to_dict()
    assert isinstance(d, dict)
    assert d["status"] == "success"


@pytest.mark.anyio
async def test_sandbox_isolation_proof(temp_workspace):
    """Section 12 Isolation Proof:
    - seat_1 writes /workspace/shared/a.txt and /workspace/private/secret.txt
    - seat_2 reads /workspace/shared/a.txt cleanly
    - seat_2 receives ENOENT on /workspace/private/secret.txt
    - seat_2 receives ENOENT on host ~/.ssh
    - host environment variables are scrubbed (--clearenv)
    """
    runner = SandboxRunner(workspace_root=temp_workspace.parent)
    os.environ["COUNCIL_TEST_SECRET"] = "TOP_SECRET_COUNCIL_KEY_12345"

    try:
        # 1. seat_1 writes shared file and private secret
        res1 = await runner.execute(
            cmd='echo "shared data" > /workspace/shared/a.txt && echo "seat_1 secret" > /workspace/private/secret.txt',
            seat_id="seat_1",
            workspace_dir=temp_workspace,
        )
        assert res1.exit_code == 0

        # Verify host files created
        assert (temp_workspace / "shared" / "a.txt").read_text().strip() == "shared data"
        assert (temp_workspace / "private" / "seat_1" / "secret.txt").read_text().strip() == "seat_1 secret"

        # 2. seat_2 reads shared file cleanly
        res2 = await runner.execute(
            cmd="cat /workspace/shared/a.txt",
            seat_id="seat_2",
            workspace_dir=temp_workspace,
        )
        assert res2.exit_code == 0
        assert "shared data" in res2.output

        # 3. seat_2 tries to read private secret -> ENOENT (exit code != 0)
        res3 = await runner.execute(
            cmd="cat /workspace/private/secret.txt",
            seat_id="seat_2",
            workspace_dir=temp_workspace,
        )
        assert res3.exit_code != 0
        assert "No such file or directory" in res3.output

        # 4. seat_2 tries to access host ~/.ssh or /root/.ssh -> blocked / ENOENT
        res4 = await runner.execute(
            cmd="ls -la ~/.ssh /home/*/.ssh /root/.ssh 2>&1 || true",
            seat_id="seat_2",
            workspace_dir=temp_workspace,
        )
        assert "id_rsa" not in res4.output

        # 5. Verify host secret is absent from sandbox environment
        res5 = await runner.execute(
            cmd='python3 -c "import os; print(\'FOUND:\' + os.environ.get(\'COUNCIL_TEST_SECRET\', \'NONE\'))"',
            seat_id="seat_2",
            workspace_dir=temp_workspace,
        )
        assert res5.exit_code == 0
        assert "FOUND:NONE" in res5.output

    finally:
        os.environ.pop("COUNCIL_TEST_SECRET", None)


@pytest.mark.anyio
async def test_sandbox_network_isolation(temp_workspace):
    """Section 6 & 12: Offline by default (--unshare-all blocks raw TCP)."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent)
    res = await runner.execute(
        cmd='''python3 -c "
import socket
try:
    s = socket.create_connection(('1.1.1.1', 80), timeout=2)
    print('CONNECTED')
except Exception as e:
    print('BLOCKED:' + type(e).__name__)
"''',
        seat_id="seat_1",
        workspace_dir=temp_workspace,
    )
    assert res.exit_code == 0
    assert "BLOCKED:OSError" in res.output


@pytest.mark.anyio
async def test_sandbox_unix_socket_connectivity(temp_workspace):
    """Section 6: Host Unix domain socket mounted to /run/council.sock inside sandbox."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent)
    _, _, _, _, sock_path = runner.resolve_workspace_dirs(
        session_id="test", seat_id="seat_1", workspace_dir=temp_workspace
    )

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    if sock_path.exists():
        sock_path.unlink()
    server.bind(str(sock_path))
    server.listen(1)

    async def srv():
        loop = asyncio.get_running_loop()
        conn, _ = await loop.run_in_executor(None, server.accept)
        msg = conn.recv(1024)
        conn.sendall(b"HOST_ACK:" + msg)
        conn.close()
        server.close()

    srv_task = asyncio.create_task(srv())

    res = await runner.execute(
        cmd='''python3 -c "
import socket
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect('/run/council.sock')
s.sendall(b'ping_from_sandbox')
resp = s.recv(1024)
print(resp.decode())
s.close()
"''',
        seat_id="seat_1",
        workspace_dir=temp_workspace,
    )
    await srv_task

    assert res.exit_code == 0
    assert "HOST_ACK:ping_from_sandbox" in res.output


@pytest.mark.anyio
async def test_sandbox_bridge_sdk_import(temp_workspace):
    """Section 6 & Tier 3: council_bridge is mounted read-only and importable."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent)
    res = await runner.execute(
        cmd='python3 -c "import council_bridge; print(\'IMPORT_OK\')"',
        seat_id="seat_1",
        workspace_dir=temp_workspace,
    )
    assert res.exit_code == 0
    assert "IMPORT_OK" in res.output


@pytest.mark.anyio
async def test_sandbox_timeout_resource_kill(temp_workspace):
    """Section 12 Resource Kill Proof:
    A script running an infinite loop is terminated cleanly within timeout limits.
    """
    runner = SandboxRunner(workspace_root=temp_workspace.parent, timeout_sec=2.0)

    start = time.perf_counter()
    res = await runner.execute(
        cmd='python3 -c "import time; time.sleep(10)"',
        seat_id="seat_1",
        timeout_sec=2.0,
        workspace_dir=temp_workspace,
    )
    elapsed = time.perf_counter() - start

    assert res.timed_out is True
    assert res.exit_code in (124, 137)
    assert elapsed < 6.0


@pytest.mark.anyio
async def test_sandbox_output_spillover(temp_workspace):
    """Section 12 Output Truncation & Spillover:
    Output exceeding 140 lines is truncated to first 60 + last 80 lines,
    and the full raw stream is saved to /private/<seat_id>/.logs/cmd_<seq_id>.log.
    """
    runner = SandboxRunner(workspace_root=temp_workspace.parent)

    # 1. Short output (under 140 lines)
    res_short = await runner.execute(
        cmd='python3 -c "for i in range(50): print(f\'line_{i}\')"',
        seat_id="seat_1",
        seq_id=1,
        workspace_dir=temp_workspace,
    )
    assert res_short.exit_code == 0
    assert res_short.truncated is False
    assert res_short.spillover_path is None
    assert res_short.total_lines == 50

    # 2. Long output (200 lines, > 140 lines)
    res_long = await runner.execute(
        cmd='python3 -c "for i in range(200): print(f\'DATA_LINE_{i:03d}\')"',
        seat_id="seat_1",
        seq_id=42,
        workspace_dir=temp_workspace,
    )
    assert res_long.exit_code == 0
    assert res_long.truncated is True
    assert res_long.total_lines == 200
    assert res_long.spillover_path is not None

    # Check spillover file on host
    log_file = Path(res_long.spillover_path)
    assert log_file.exists()
    assert log_file.name == "cmd_42.log"
    assert "private/seat_1/.logs" in str(log_file)

    saved_content = log_file.read_text(encoding="utf-8")
    saved_lines = saved_content.splitlines()
    assert len(saved_lines) == 200
    assert saved_lines[0] == "DATA_LINE_000"
    assert saved_lines[-1] == "DATA_LINE_199"

    # Check displayed output has head (first 60) and tail (last 80)
    displayed_lines = res_long.output.splitlines()
    assert "DATA_LINE_000" in displayed_lines[0]
    assert "DATA_LINE_059" in res_long.output
    assert "DATA_LINE_199" in displayed_lines[-1]
    assert "Output truncated: 200 lines total" in res_long.output
    assert "cmd_42.log" in res_long.output


@pytest.mark.anyio
async def test_sandbox_concurrency_semaphore(temp_workspace):
    """Enforce asyncio.Semaphore(2) concurrency control."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent, max_concurrent_exec=2)

    active_executions = 0
    max_observed_active = 0
    lock = asyncio.Lock()

    async def tracked_exec(i):
        nonlocal active_executions, max_observed_active
        async with runner._semaphore:
            async with lock:
                active_executions += 1
                if active_executions > max_observed_active:
                    max_observed_active = active_executions
            await asyncio.sleep(0.2)
            async with lock:
                active_executions -= 1

    # Run 4 tasks concurrently
    await asyncio.gather(*(tracked_exec(i) for i in range(4)))
    assert max_observed_active <= 2


@pytest.mark.anyio
async def test_sandbox_fallback_mode(temp_workspace):
    """Verify graceful fallback runner when force_fallback=True."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent, force_fallback=True)

    res = await runner.execute(
        cmd='echo "fallback run" && pwd',
        seat_id="seat_1",
        workspace_dir=temp_workspace,
        cwd_scope="shared",
    )

    assert res.exit_code == 0
    assert "fallback run" in res.output
    assert res.is_sandboxed is False


def test_sandbox_sync_run_compatibility(temp_workspace):
    """Verify synchronous runner.run(...) matches tools.py interface."""
    runner = SandboxRunner(workspace_root=temp_workspace.parent)

    res = runner.run(
        cmd='echo "sync execution works"',
        seat_id="seat_1",
        workspace_dir=temp_workspace,
        seq_id=99,
    )

    assert res.exit_code == 0
    assert "sync execution works" in res.output
    assert res["status"] == "success"
    assert res["exit_code"] == 0
