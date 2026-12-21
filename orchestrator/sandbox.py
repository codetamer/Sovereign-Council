"""Sovereign Multi-Seat AI Council — Ephemeral Linux Namespace Sandbox Runner.

Implements Section 6 of the Master Architecture Plan:
- Ephemeral Linux namespace runner using bubblewrap (`bwrap`) + `systemd-run`
- Hard OS-level isolation: `--unshare-all`, `--die-with-parent`, `--clearenv`
- Resource capping: MemoryMax=512M, TasksMax=64, CPUQuota=100%, timeout --kill-after=3s
- Concurrency limiting: asyncio.Semaphore(2)
- Read-only bind mounts: /usr, /bin, /lib, /lib64, .venv, /opt/bridge_sdk, .bridge_stubs
- Read-write bind mounts: /workspace/shared, /workspace/private/<seat_id>
- Socket bind: /run/council.sock bound to host seat Unix domain socket
- Graceful fallback for non-bwrap/restricted environments
- Automatic disk spillover for output > 140 lines to /private/<seat_id>/.logs/cmd_<seq_id>.log
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import json
import logging
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Set, Tuple, Union

logger = logging.getLogger("council.sandbox")


# ==============================================================================
# Execution Result
# ==============================================================================

@dataclass
class ExecutionResult:
    """Standardized result of a sandboxed or fallback command execution.
    
    Supports attribute access, dict-like indexing, string conversion,
    and JSON serialization for complete caller interoperability.
    """
    exit_code: int
    stdout: str
    stderr: str
    output: str                     # Processed output (truncated if > 140 lines)
    raw_output: str                 # Full un-truncated combined output
    total_lines: int
    truncated: bool = False
    spillover_path: Optional[str] = None
    duration_sec: float = 0.0
    timed_out: bool = False
    is_sandboxed: bool = True
    command: str = ""
    exclusive_perf_lock: bool = False

    @property
    def status(self) -> str:
        """'success' if exit_code == 0 and not timed_out, otherwise 'error'."""
        return "success" if (self.exit_code == 0 and not self.timed_out) else "error"

    @property
    def success(self) -> bool:
        """True if the command succeeded."""
        return self.exit_code == 0 and not self.timed_out

    @property
    def spill_file(self) -> Optional[str]:
        """Alias for spillover_path for tools.py compatibility."""
        return self.spillover_path

    @property
    def line_count(self) -> int:
        """Alias for total_lines for tools.py compatibility."""
        return self.total_lines

    def __str__(self) -> str:
        """Returns displayed output string."""
        return self.output

    def __getitem__(self, key: str) -> Any:
        """Dictionary compatibility interface."""
        if key == "status":
            return self.status
        if key == "spill_file":
            return self.spillover_path
        if key == "line_count":
            return self.total_lines
        if hasattr(self, key):
            return getattr(self, key)
        raise KeyError(key)

    def get(self, key: str, default: Any = None) -> Any:
        """Dictionary get method."""
        try:
            return self[key]
        except KeyError:
            return default

    def __contains__(self, key: str) -> bool:
        """Check if key exists in result."""
        return key in self.keys()

    def keys(self) -> List[str]:
        """List of dictionary keys."""
        return [
            "status",
            "exit_code",
            "output",
            "stdout",
            "stderr",
            "spill_file",
            "spillover_path",
            "line_count",
            "total_lines",
            "truncated",
            "duration_sec",
            "timed_out",
            "is_sandboxed",
            "command",
            "exclusive_perf_lock",
        ]

    def items(self) -> List[Tuple[str, Any]]:
        """Dictionary items method."""
        return [(k, self[k]) for k in self.keys()]

    def values(self) -> List[Any]:
        """Dictionary values method."""
        return [self[k] for k in self.keys()]

    def to_dict(self) -> Dict[str, Any]:
        """Convert result to dictionary."""
        return {
            "status": self.status,
            "exit_code": self.exit_code,
            "output": self.output,
            "stdout": self.stdout,
            "stderr": self.stderr,
            "spill_file": self.spillover_path,
            "line_count": self.total_lines,
            "truncated": self.truncated,
            "duration_sec": self.duration_sec,
            "timed_out": self.timed_out,
            "is_sandboxed": self.is_sandboxed,
            "command": self.command,
            "exclusive_perf_lock": self.exclusive_perf_lock,
        }


# ==============================================================================
# Thread-Safe & Asyncio Concurrency Limiter
# ==============================================================================

class HybridSemaphore:
    """Thread-safe and event-loop-safe concurrency semaphore.
    
    Prevents cross-thread deadlocks when run() or execute() is called
    concurrently from different threads or event loops, and supports an
    exclusive drain barrier for uncontended benchmark runs.
    """
    def __init__(self, value: int = 2):
        self._initial_value = max(1, int(value))
        self._thread_sem = threading.BoundedSemaphore(self._initial_value)
        self._cond = threading.Condition()
        self._permits_avail = self._initial_value
        self._exclusive_waiting = 0
        self._exclusive_active = False

    async def acquire(self) -> bool:
        loop = asyncio.get_running_loop()
        state_lock = threading.Lock()
        state = {"cancelled": False, "acquired": False}

        def _acquire() -> bool:
            with self._cond:
                while True:
                    with state_lock:
                        if state["cancelled"]:
                            return False
                    if (
                        not self._exclusive_active
                        and self._exclusive_waiting == 0
                        and self._permits_avail > 0
                    ):
                        self._permits_avail -= 1
                        self._thread_sem.acquire(blocking=False)
                        with state_lock:
                            if state["cancelled"]:
                                self._thread_sem.release()
                                self._permits_avail += 1
                                self._cond.notify_all()
                                return False
                            state["acquired"] = True
                            return True
                    self._cond.wait(timeout=0.05)

        try:
            return await loop.run_in_executor(None, _acquire)
        except BaseException:
            with state_lock:
                state["cancelled"] = True
                if state["acquired"]:
                    with self._cond:
                        self._thread_sem.release()
                        self._permits_avail += 1
                        self._cond.notify_all()
                    state["acquired"] = False
            raise

    def release(self) -> None:
        with self._cond:
            self._thread_sem.release()
            self._permits_avail += 1
            self._cond.notify_all()

    async def acquire_exclusive(self, timeout_sec: float = 90.0) -> bool:
        """Drain all concurrent slots exclusively with writer priority to prevent starvation."""
        loop = asyncio.get_running_loop()
        state_lock = threading.Lock()
        state = {"cancelled": False, "acquired": False}
        deadline = time.monotonic() + max(5.0, float(timeout_sec))

        def _acquire_all() -> bool:
            with self._cond:
                self._exclusive_waiting += 1
                try:
                    while True:
                        with state_lock:
                            if state["cancelled"]:
                                return False
                        if not self._exclusive_active and self._permits_avail == self._initial_value:
                            for _ in range(self._initial_value):
                                self._thread_sem.acquire(blocking=False)
                            self._permits_avail = 0
                            self._exclusive_active = True
                            with state_lock:
                                if state["cancelled"]:
                                    for _ in range(self._initial_value):
                                        self._thread_sem.release()
                                    self._permits_avail = self._initial_value
                                    self._exclusive_active = False
                                    self._cond.notify_all()
                                    return False
                                state["acquired"] = True
                                return True
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            raise TimeoutError("Timed out draining concurrent sandboxes for exclusive_perf.")
                        self._cond.wait(timeout=min(0.05, rem))
                finally:
                    self._exclusive_waiting -= 1
                    self._cond.notify_all()

        try:
            return await loop.run_in_executor(None, _acquire_all)
        except BaseException:
            with state_lock:
                state["cancelled"] = True
                if state["acquired"]:
                    with self._cond:
                        for _ in range(self._initial_value):
                            self._thread_sem.release()
                        self._permits_avail = self._initial_value
                        self._exclusive_active = False
                        self._cond.notify_all()
                    state["acquired"] = False
            raise

    def release_exclusive(self) -> None:
        with self._cond:
            for _ in range(self._initial_value):
                self._thread_sem.release()
            self._permits_avail = self._initial_value
            self._exclusive_active = False
            self._cond.notify_all()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self.release()

    def locked(self) -> bool:
        with self._cond:
            return self._exclusive_active or self._permits_avail == 0


# ==============================================================================
# Configuration
# ==============================================================================

@dataclass
class SandboxConfig:
    """Configuration parameters for ephemeral sandbox runner."""
    workspace_root: Path = field(default_factory=lambda: Path("workspaces"))
    max_concurrent_exec: int = 2
    memory_max: str = "512M"
    memory_swap_max: str = "0"
    tasks_max: int = 64
    cpu_quota: str = "100%"
    timeout_sec: float = 15.0
    kill_after_sec: float = 3.0
    max_output_lines: int = 140
    truncation_head_lines: int = 60
    truncation_tail_lines: int = 80
    venv_dir: Optional[Path] = None
    bridge_sdk_dir: Optional[Path] = None
    force_fallback: bool = False


# ==============================================================================
# System Capability Detection
# ==============================================================================

@functools.lru_cache(maxsize=1)
def check_bwrap_support() -> bool:
    """Check if bubblewrap (`bwrap`) is functional on this system."""
    bwrap_path = shutil.which("bwrap")
    if not bwrap_path:
        return False

    try:
        cmd = [
            bwrap_path,
            "--unshare-all",
            "--proc", "/proc",
            "--dev", "/dev",
            "--tmpfs", "/tmp",
            "--ro-bind", "/usr", "/usr",
        ]
        # Bind or symlink /bin, /lib, /lib64
        for p_str in ["/bin", "/lib", "/lib64"]:
            if os.path.islink(p_str):
                cmd.extend(["--symlink", os.readlink(p_str), p_str])
            elif os.path.exists(p_str):
                cmd.extend(["--ro-bind", p_str, p_str])

        cmd.extend(["--", "/bin/true"])
        res = subprocess.run(cmd, capture_output=True, timeout=3)
        return res.returncode == 0
    except Exception as e:
        logger.debug(f"bwrap detection probe failed: {e}")
        return False


@functools.lru_cache(maxsize=1)
def check_systemd_run_support() -> bool:
    """Check if `systemd-run --user` is responsive on this system."""
    sr_path = shutil.which("systemd-run")
    if not sr_path:
        return False

    try:
        res = subprocess.run(
            [sr_path, "--user", "--scope", "--quiet", "/bin/true"],
            capture_output=True,
            timeout=3,
        )
        return res.returncode == 0
    except Exception as e:
        logger.debug(f"systemd-run detection probe failed: {e}")
        return False


# ==============================================================================
# Ephemeral Sandbox Runner
# ==============================================================================

class SandboxRunner:
    """Ephemeral Linux namespace sandbox runner and execution coordinator."""

    def __init__(
        self,
        workspace_root: Optional[Union[str, Path]] = None,
        max_concurrent_exec: int = 2,
        memory_max: str = "512M",
        memory_swap_max: str = "0",
        tasks_max: int = 64,
        cpu_quota: str = "100%",
        timeout_sec: float = 15.0,
        kill_after_sec: float = 3.0,
        venv_dir: Optional[Union[str, Path]] = None,
        bridge_sdk_dir: Optional[Union[str, Path]] = None,
        force_fallback: bool = False,
    ):
        ws_root = Path(workspace_root) if workspace_root else Path("workspaces")
        self.config = SandboxConfig(
            workspace_root=ws_root,
            max_concurrent_exec=max_concurrent_exec,
            memory_max=memory_max,
            memory_swap_max=memory_swap_max,
            tasks_max=tasks_max,
            cpu_quota=cpu_quota,
            timeout_sec=timeout_sec,
            kill_after_sec=kill_after_sec,
            venv_dir=Path(venv_dir) if venv_dir else None,
            bridge_sdk_dir=Path(bridge_sdk_dir) if bridge_sdk_dir else None,
            force_fallback=force_fallback,
        )
        self._semaphore = HybridSemaphore(self.config.max_concurrent_exec)
        self._cmd_seq = 0
        self._seq_lock = threading.Lock()
        self._active_procs: Dict[Tuple[str, str], Set[asyncio.subprocess.Process]] = {}
        self._procs_lock = threading.Lock()

        # Resolve paths
        self._detect_runtime_paths()

    def _detect_runtime_paths(self) -> None:
        """Auto-detect Python venv and Bridge SDK paths if not explicitly given."""
        # Detect venv
        if self.config.venv_dir is None or not self.config.venv_dir.exists():
            candidates = [
                Path.cwd() / ".venv",
                Path(__file__).resolve().parent.parent / ".venv",
                Path("/opt/council_venv"),
            ]
            if sys.prefix != getattr(sys, "base_prefix", sys.prefix):
                candidates.insert(0, Path(sys.prefix))

            for cand in candidates:
                if cand.exists() and (cand / "bin" / "python").exists():
                    self.config.venv_dir = cand
                    break

        # Detect Bridge SDK
        if self.config.bridge_sdk_dir is None or not self.config.bridge_sdk_dir.exists():
            candidates = [
                Path.cwd() / "bridge_sdk",
                Path(__file__).resolve().parent.parent / "bridge_sdk",
                Path("/opt/bridge_sdk"),
            ]
            for cand in candidates:
                if cand.exists():
                    self.config.bridge_sdk_dir = cand
                    break
            if self.config.bridge_sdk_dir is None:
                # Default to repo root bridge_sdk
                self.config.bridge_sdk_dir = Path.cwd() / "bridge_sdk"

    def _next_seq_id(self) -> int:
        """Return thread-safe monotonic sequence counter for command logging."""
        with self._seq_lock:
            self._cmd_seq += 1
            return self._cmd_seq

    @staticmethod
    def _validate_identifier(value: str, label: str) -> str:
        clean = (value or "").strip()
        if label == "seat_id":
            clean = clean.lstrip("@")
        if not clean or not re.fullmatch(r"[A-Za-z0-9_.-]+", clean) or clean in (".", ".."):
            raise ValueError(f"Invalid {label}: {value!r}")
        return clean

    def resolve_workspace_dirs(
        self,
        session_id: str = "default",
        seat_id: str = "seat_1",
        workspace_dir: Optional[Union[str, Path]] = None,
    ) -> Tuple[Path, Path, Path, Path, Path]:
        """Resolve and initialize all required workspace directories for a seat.
        
        Returns:
            Tuple of (session_dir, shared_dir, private_dir, bridge_stubs_dir, sock_path)
        """
        clean_session = self._validate_identifier(session_id, "session_id")
        clean_seat = self._validate_identifier(seat_id, "seat_id")

        if workspace_dir:
            session_dir = Path(workspace_dir).resolve()
        else:
            ws_root = self.config.workspace_root.resolve()
            if (
                ws_root.name == clean_session
                or (ws_root / "council.db").exists()
                or ((ws_root / "shared").is_dir() and (ws_root / "private").is_dir())
            ):
                session_dir = ws_root
            else:
                session_dir = (ws_root / clean_session).resolve()

        shared_dir = session_dir / "shared"
        private_dir = session_dir / "private" / clean_seat
        bridge_stubs_dir = session_dir / "bridge_stubs"
        run_dir = session_dir / "run"
        sock_path = run_dir / f"seat_{clean_seat}.sock"

        # Ensure all host directories exist
        shared_dir.mkdir(parents=True, exist_ok=True)
        private_dir.mkdir(parents=True, exist_ok=True)
        (private_dir / ".logs").mkdir(parents=True, exist_ok=True)
        bridge_stubs_dir.mkdir(parents=True, exist_ok=True)
        run_dir.mkdir(parents=True, exist_ok=True)

        return session_dir, shared_dir, private_dir, bridge_stubs_dir, sock_path

    @staticmethod
    def _is_shared_frozen_for_seat(session_dir: Path, seat_id: str) -> bool:
        """Check whether .verification_freeze.json locks /shared/ read-only for this seat."""
        freeze_file = session_dir / ".verification_freeze.json"
        if not freeze_file.is_file():
            return False
        try:
            data = json.loads(freeze_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        if not isinstance(data, dict) or not data.get("enabled"):
            return False
        allowed = {str(s).strip().lstrip("@") for s in (data.get("allowed_seats") or []) if str(s).strip()}
        clean_seat = str(seat_id or "").strip().lstrip("@")
        return clean_seat not in allowed

    def build_bwrap_command(
        self,
        cmd: str,
        session_id: str = "default",
        seat_id: str = "seat_1",
        cwd_scope: str = "shared",
        timeout_sec: float = 15.0,
        workspace_dir: Optional[Union[str, Path]] = None,
        read_only_shared: bool = False,
    ) -> List[str]:
        """Build the complete bwrap + systemd-run command vector."""
        session_dir, shared_dir, private_dir, bridge_stubs_dir, sock_path = self.resolve_workspace_dirs(
            session_id=session_id, seat_id=seat_id, workspace_dir=workspace_dir
        )
        freeze_shared_ro = self._is_shared_frozen_for_seat(session_dir, seat_id)
        py_packages_dir = session_dir / "py_packages"

        bwrap_args: List[str] = [
            "bwrap",
            "--unshare-all",
            "--die-with-parent",
            "--new-session",
            "--proc", "/proc",
            "--dev", "/dev",
            "--tmpfs", "/tmp",
        ]

        # 1. System core mounts
        if Path("/usr").exists():
            bwrap_args.extend(["--ro-bind", "/usr", "/usr"])

        for p_str in ["/bin", "/lib", "/lib64", "/sbin"]:
            if os.path.islink(p_str):
                bwrap_args.extend(["--symlink", os.readlink(p_str), p_str])
            elif os.path.exists(p_str):
                bwrap_args.extend(["--ro-bind", p_str, p_str])

        # Essential system configs (dynamic linker, alternatives, fonts)
        for p_str in ["/etc/alternatives", "/etc/ld.so.cache", "/etc/ld.so.conf", "/etc/ld.so.conf.d", "/etc/fonts"]:
            if os.path.exists(p_str):
                bwrap_args.extend(["--ro-bind", p_str, p_str])

        # Host linuxbrew (when present, for python runtime binaries & libraries)
        if Path("/home/linuxbrew").exists():
            bwrap_args.extend(["--ro-bind", "/home/linuxbrew", "/home/linuxbrew"])

        # 2. Python environment (.venv)
        venv_path = self.config.venv_dir
        if venv_path and venv_path.exists():
            abs_venv = str(venv_path.resolve())
            bwrap_args.extend(["--ro-bind", abs_venv, "/opt/council_venv"])
            if abs_venv != "/opt/council_venv":
                # Mount at host path as well so scripts with static shebangs succeed
                bwrap_args.extend(["--ro-bind", abs_venv, abs_venv])

        # 3. Bridge SDK (support both `import council_bridge` and `from bridge_sdk.council_bridge import bridge`)
        sdk_path = self.config.bridge_sdk_dir
        if sdk_path and sdk_path.exists():
            resolved_sdk = str(sdk_path.resolve())
            bwrap_args.extend(["--ro-bind", resolved_sdk, "/opt/bridge_sdk"])
            bwrap_args.extend(["--ro-bind", resolved_sdk, "/opt/pylibs/bridge_sdk"])

        # 4. Bridge Stubs
        bwrap_args.extend(["--ro-bind", str(bridge_stubs_dir.resolve()), "/workspace/.bridge_stubs"])

        # 5. Socket mount (only bind if live Unix domain socket exists; never mount stale regular files)
        try:
            if sock_path.exists() and stat.S_ISSOCK(sock_path.stat().st_mode):
                bwrap_args.extend(["--bind", str(sock_path.resolve()), "/run/council.sock"])
        except OSError:
            pass

        # 6. Workspace mounts (read-only shared + scratch private on Coordinator run_check,
        #    or read-only shared + persistent private when verification_freeze is enabled)
        if read_only_shared:
            bwrap_args.extend(["--ro-bind", str(shared_dir.resolve()), "/workspace/shared"])
            bwrap_args.extend(["--tmpfs", "/workspace/private"])
        elif freeze_shared_ro:
            bwrap_args.extend(["--ro-bind", str(shared_dir.resolve()), "/workspace/shared"])
            bwrap_args.extend(["--bind", str(private_dir.resolve()), "/workspace/private"])
        else:
            bwrap_args.extend(["--bind", str(shared_dir.resolve()), "/workspace/shared"])
            bwrap_args.extend(["--bind", str(private_dir.resolve()), "/workspace/private"])

        has_py_packages = py_packages_dir.is_dir()
        if has_py_packages:
            bwrap_args.extend(["--ro-bind", str(py_packages_dir.resolve()), "/workspace/py_packages"])

        # 7. Working directory
        if cwd_scope == "private":
            bwrap_args.extend(["--chdir", "/workspace/private"])
        else:
            bwrap_args.extend(["--chdir", "/workspace/shared"])

        # 8. Environment clearing and sterile sandbox injection
        bwrap_args.append("--clearenv")

        path_str = "/opt/council_venv/bin:/usr/bin:/bin"
        if Path("/home/linuxbrew/.linuxbrew/bin").exists():
            path_str += ":/home/linuxbrew/.linuxbrew/bin"

        clean_session = self._validate_identifier(session_id, "session_id")
        clean_seat = self._validate_identifier(seat_id, "seat_id")
        py_path_parts = ["/opt/pylibs", "/opt/bridge_sdk", "/workspace/.bridge_stubs"]
        if has_py_packages:
            py_path_parts.append("/workspace/py_packages")
        py_path_parts.append("/workspace/shared/tools")
        bwrap_pythonpath = ":".join(py_path_parts)
        sterile_env = {
            "PATH": path_str,
            "PYTHONPATH": bwrap_pythonpath,
            "HOME": "/workspace/private",
            "COUNCIL_SOCK": "/run/council.sock",
            "COUNCIL_IPC_SOCK": "/run/council.sock",
            "SESSION_ID": clean_session,
            "SEAT_ID": clean_seat,
            "MPLBACKEND": "Agg",
            "MPLCONFIGDIR": "/tmp/matplotlib",
            "XDG_CACHE_HOME": "/tmp/.cache",
            "OPENBLAS_NUM_THREADS": "2",
            "OMP_NUM_THREADS": "2",
            "MKL_NUM_THREADS": "2",
            "TERM": "xterm-256color",
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PYTHONUNBUFFERED": "1",
        }
        for k, v in sterile_env.items():
            bwrap_args.extend(["--setenv", k, v])

        # 9. Exec command payload
        bwrap_args.extend(["--", "/bin/bash", "-c", cmd])

        # Wrap with systemd-run and timeout if available
        prefix: List[str] = []
        if check_systemd_run_support() and not self.config.force_fallback:
            prefix.extend([
                "systemd-run",
                "--user",
                "--scope",
                "--quiet",
                f"-p", f"MemoryMax={self.config.memory_max}",
                f"-p", f"MemorySwapMax={self.config.memory_swap_max}",
                f"-p", f"CPUQuota={self.config.cpu_quota}",
                f"-p", f"TasksMax={self.config.tasks_max}",
            ])

        if shutil.which("timeout"):
            prefix.extend([
                "timeout",
                f"--kill-after={self.config.kill_after_sec}s",
                f"{timeout_sec}s",
            ])

        return prefix + bwrap_args

    async def execute(
        self,
        cmd: str,
        session_id: str = "default",
        seat_id: str = "seat_1",
        cwd_scope: str = "shared",
        timeout_sec: Optional[float] = None,
        seq_id: Optional[int] = None,
        workspace_dir: Optional[Union[str, Path]] = None,
        exclusive_perf: bool = False,
        read_only_shared: bool = False,
        **kwargs: Any,
    ) -> ExecutionResult:
        """Asynchronously execute a command inside the ephemeral sandbox."""
        effective_timeout = timeout_sec if timeout_sec is not None else self.config.timeout_sec
        effective_timeout = max(1.0, float(effective_timeout))
        cmd_seq_id = seq_id if (seq_id is not None and seq_id > 0) else self._next_seq_id()

        if exclusive_perf:
            await self._semaphore.acquire_exclusive(timeout_sec=min(120.0, effective_timeout + 45.0))
        else:
            await self._semaphore.acquire()

        try:
            start_time = time.perf_counter()

            # Determine whether to use bwrap or fallback
            use_sandbox = check_bwrap_support() and not self.config.force_fallback

            if use_sandbox:
                try:
                    result = await self._execute_bwrap(
                        cmd=cmd,
                        session_id=session_id,
                        seat_id=seat_id,
                        cwd_scope=cwd_scope,
                        timeout_sec=effective_timeout,
                        seq_id=cmd_seq_id,
                        workspace_dir=workspace_dir,
                        read_only_shared=read_only_shared,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    # Fail closed: never downgrade silently to unisolated host execution
                    logger.error(f"bwrap sandbox execution failed (fail-closed): {e}")
                    result = ExecutionResult(
                        exit_code=1,
                        stdout="",
                        stderr=str(e),
                        output=f"Sandbox execution failed (fail-closed): {e}",
                        raw_output=str(e),
                        total_lines=1,
                        timed_out=False,
                        is_sandboxed=True,
                        command=cmd,
                    )
            else:
                result = await self._execute_fallback(
                    cmd=cmd,
                    session_id=session_id,
                    seat_id=seat_id,
                    cwd_scope=cwd_scope,
                    timeout_sec=effective_timeout,
                    seq_id=cmd_seq_id,
                    workspace_dir=workspace_dir,
                    read_only_shared=read_only_shared,
                )

            result.duration_sec = round(time.perf_counter() - start_time, 3)
            result.exclusive_perf_lock = bool(exclusive_perf)
            return result
        finally:
            if exclusive_perf:
                self._semaphore.release_exclusive()
            else:
                self._semaphore.release()

    def _register_proc(self, session_id: str, seat_id: str, proc: asyncio.subprocess.Process) -> Tuple[str, str]:
        clean_session = self._validate_identifier(session_id, "session_id")
        clean_seat = self._validate_identifier(seat_id, "seat_id")
        key = (clean_session, clean_seat)
        with self._procs_lock:
            self._active_procs.setdefault(key, set()).add(proc)
        return key

    def _unregister_proc(self, key: Tuple[str, str], proc: asyncio.subprocess.Process) -> None:
        with self._procs_lock:
            procs = self._active_procs.get(key)
            if procs is not None:
                procs.discard(proc)
                if not procs:
                    self._active_procs.pop(key, None)

    @staticmethod
    async def _kill_process_group(proc: asyncio.subprocess.Process) -> None:
        """Terminate an entire subprocess process group safely."""
        if proc.returncode is not None:
            return
        try:
            pgid = os.getpgid(proc.pid)
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except Exception:
            pass

    async def kill_seat_processes(self, session_id: str, seat_id: Optional[str] = None) -> int:
        """Kill all active sandbox subprocesses for a seat (or entire session if seat_id is None)."""
        if seat_id is None:
            return await self.kill_session_processes(session_id)
        clean_session = self._validate_identifier(session_id, "session_id")
        clean_seat = self._validate_identifier(seat_id, "seat_id")
        key = (clean_session, clean_seat)
        with self._procs_lock:
            procs = list(self._active_procs.get(key, set()))
        killed = 0
        for proc in procs:
            if proc.returncode is None:
                await self._kill_process_group(proc)
                killed += 1
            self._unregister_proc(key, proc)
        return killed

    async def kill_session_processes(self, session_id: str) -> int:
        """Kill all active sandbox subprocesses belonging to a session."""
        clean_session = self._validate_identifier(session_id, "session_id")
        with self._procs_lock:
            matching = [
                (key, list(procs))
                for key, procs in self._active_procs.items()
                if key[0] == clean_session
            ]
        killed = 0
        for key, procs in matching:
            for proc in procs:
                if proc.returncode is None:
                    await self._kill_process_group(proc)
                    killed += 1
                self._unregister_proc(key, proc)
        return killed

    async def _await_process_with_timeout(
        self,
        proc: asyncio.subprocess.Process,
        timeout_sec: float,
    ) -> Tuple[bytes, bytes, int, bool]:
        """Await subprocess output with process-group timeout and cancellation cleanup."""
        try:
            stdout_bytes, stderr_bytes = await asyncio.wait_for(
                proc.communicate(),
                timeout=timeout_sec + self.config.kill_after_sec + 2.0,
            )
            exit_code = proc.returncode if proc.returncode is not None else 0
            return stdout_bytes, stderr_bytes, exit_code, False
        except asyncio.TimeoutError:
            await self._kill_process_group(proc)
            return b"", b"Command execution timed out.", 124, True
        except BaseException:
            await self._kill_process_group(proc)
            raise

    async def _execute_bwrap(
        self,
        cmd: str,
        session_id: str,
        seat_id: str,
        cwd_scope: str,
        timeout_sec: float,
        seq_id: int,
        workspace_dir: Optional[Union[str, Path]],
        read_only_shared: bool = False,
    ) -> ExecutionResult:
        """Execute command via bwrap + systemd-run."""
        full_cmd = self.build_bwrap_command(
            cmd=cmd,
            session_id=session_id,
            seat_id=seat_id,
            cwd_scope=cwd_scope,
            timeout_sec=timeout_sec,
            workspace_dir=workspace_dir,
            read_only_shared=read_only_shared,
        )

        _, _, private_dir, _, _ = self.resolve_workspace_dirs(
            session_id=session_id, seat_id=seat_id, workspace_dir=workspace_dir
        )

        proc: Optional[asyncio.subprocess.Process] = None
        proc_key: Optional[Tuple[str, str]] = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *full_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
            proc_key = self._register_proc(session_id, seat_id, proc)
            stdout_bytes, stderr_bytes, exit_code, timed_out = await self._await_process_with_timeout(
                proc, timeout_sec
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Failed to launch bwrap process: {e}")
            raise
        finally:
            if proc is not None and proc_key is not None:
                self._unregister_proc(proc_key, proc)

        if exit_code in (124, 137) and not timed_out:
            # Code 124 from timeout command or 137 from kill-after
            timed_out = True

        return self._process_output(
            stdout_bytes=stdout_bytes,
            stderr_bytes=stderr_bytes,
            exit_code=exit_code,
            timed_out=timed_out,
            command=cmd,
            seat_id=seat_id,
            seq_id=seq_id,
            private_dir=private_dir,
            is_sandboxed=True,
        )

    async def _execute_fallback(
        self,
        cmd: str,
        session_id: str,
        seat_id: str,
        cwd_scope: str,
        timeout_sec: float,
        seq_id: int,
        workspace_dir: Optional[Union[str, Path]],
        read_only_shared: bool = False,
    ) -> ExecutionResult:
        """Graceful fallback runner for environments where bwrap/namespaces are unavailable.
        
        Emulates:
        - Environmental clearing (--clearenv emulation with only allowed keys)
        - Restricted working directory (shared vs private)
        - Strict timeout enforcement
        - Fail-closed enforcement when read_only_shared or verification_freeze is active
        """
        session_dir, shared_dir, private_dir, bridge_stubs_dir, sock_path = self.resolve_workspace_dirs(
            session_id=session_id, seat_id=seat_id, workspace_dir=workspace_dir
        )

        # Fail closed when read-only shared or verification freeze is requested:
        # fallback execution cannot enforce OS-level read-only bind mounts.
        freeze_shared_ro = self._is_shared_frozen_for_seat(session_dir, seat_id)
        if read_only_shared or freeze_shared_ro:
            reason = (
                "Fallback execution refused (fail-closed): "
                + ("read_only_shared=True" if read_only_shared else "verification_freeze is enabled")
                + " requires bubblewrap (bwrap) OS-level read-only isolation."
            )
            logger.error(reason)
            return ExecutionResult(
                exit_code=1,
                stdout="",
                stderr=reason,
                output=reason,
                raw_output=reason,
                total_lines=1,
                timed_out=False,
                is_sandboxed=False,
                command=cmd,
            )

        # Working directory
        cwd = private_dir if cwd_scope == "private" else shared_dir

        # Emulated sterile environment (zero host secrets)
        venv_path = self.config.venv_dir
        sdk_path = self.config.bridge_sdk_dir

        bin_path = f"{venv_path}/bin:/usr/bin:/bin" if venv_path else "/usr/bin:/bin"
        if Path("/home/linuxbrew/.linuxbrew/bin").exists():
            bin_path += ":/home/linuxbrew/.linuxbrew/bin"
        py_parts: List[str] = []
        if sdk_path:
            resolved_sdk = sdk_path.resolve()
            if resolved_sdk.name == "bridge_sdk":
                py_parts.append(str(resolved_sdk.parent))
            py_parts.append(str(resolved_sdk))
        py_parts.append(str(bridge_stubs_dir))
        py_packages_dir = session_dir / "py_packages"
        if py_packages_dir.is_dir():
            py_parts.append(str(py_packages_dir.resolve()))
        py_parts.append(str(shared_dir / "tools"))
        python_path = ":".join(py_parts)

        clean_session = self._validate_identifier(session_id, "session_id")
        clean_seat = self._validate_identifier(seat_id, "seat_id")
        sterile_env = {
            "PATH": bin_path,
            "PYTHONPATH": python_path,
            "HOME": str(private_dir),
            "COUNCIL_SOCK": str(sock_path),
            "COUNCIL_IPC_SOCK": str(sock_path),
            "SESSION_ID": clean_session,
            "SEAT_ID": clean_seat,
            "MPLBACKEND": "Agg",
            "MPLCONFIGDIR": "/tmp/matplotlib",
            "XDG_CACHE_HOME": "/tmp/.cache",
            "OPENBLAS_NUM_THREADS": "2",
            "OMP_NUM_THREADS": "2",
            "MKL_NUM_THREADS": "2",
            "TERM": "xterm-256color",
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PYTHONUNBUFFERED": "1",
        }

        # Build fallback execution command
        exec_args = []
        if shutil.which("timeout"):
            exec_args.extend(["timeout", f"--kill-after={self.config.kill_after_sec}s", f"{timeout_sec}s"])
        bash_bin = shutil.which("bash") or "/bin/sh"
        exec_args.extend([bash_bin, "-c", cmd])

        proc: Optional[asyncio.subprocess.Process] = None
        proc_key: Optional[Tuple[str, str]] = None
        try:
            proc = await asyncio.create_subprocess_exec(
                *exec_args,
                cwd=str(cwd),
                env=sterile_env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )
            proc_key = self._register_proc(session_id, seat_id, proc)
            stdout_bytes, stderr_bytes, exit_code, timed_out = await self._await_process_with_timeout(
                proc, timeout_sec
            )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return ExecutionResult(
                exit_code=1,
                stdout="",
                stderr=str(e),
                output=f"Fallback execution error: {e}",
                raw_output=str(e),
                total_lines=1,
                timed_out=False,
                is_sandboxed=False,
                command=cmd,
            )
        finally:
            if proc is not None and proc_key is not None:
                self._unregister_proc(proc_key, proc)

        if exit_code in (124, 137):
            timed_out = True

        return self._process_output(
            stdout_bytes=stdout_bytes,
            stderr_bytes=stderr_bytes,
            exit_code=exit_code,
            timed_out=timed_out,
            command=cmd,
            seat_id=seat_id,
            seq_id=seq_id,
            private_dir=private_dir,
            is_sandboxed=False,
        )

    def _allocate_spillover_log_file(self, logs_dir: Path, seq_id: int) -> Tuple[Path, str]:
        """Allocate a non-overwriting spillover log filename under logs_dir."""
        logs_dir.mkdir(parents=True, exist_ok=True)
        with self._seq_lock:
            candidate_name = f"cmd_{seq_id}.log"
            candidate = logs_dir / candidate_name
            suffix = 2
            while candidate.exists():
                candidate_name = f"cmd_{seq_id}_{suffix}.log"
                candidate = logs_dir / candidate_name
                suffix += 1
            # Reserve filename atomically so concurrent commands never clobber
            fd = os.open(candidate, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            os.close(fd)
            return candidate, candidate_name

    def _process_output(
        self,
        stdout_bytes: bytes,
        stderr_bytes: bytes,
        exit_code: int,
        timed_out: bool,
        command: str,
        seat_id: str,
        seq_id: int,
        private_dir: Path,
        is_sandboxed: bool,
    ) -> ExecutionResult:
        """Process command output, formatting combined streams and applying 140-line spillover."""
        stdout_str = stdout_bytes.decode("utf-8", errors="replace")
        stderr_str = stderr_bytes.decode("utf-8", errors="replace")

        # Combine stdout and stderr cleanly
        if stdout_str and stderr_str:
            raw_output = f"{stdout_str}\nSTDERR:\n{stderr_str}"
        elif stdout_str:
            raw_output = stdout_str
        elif stderr_str:
            raw_output = stderr_str
        else:
            raw_output = ""

        lines = raw_output.splitlines()
        total_lines = len(lines)
        truncated = False
        spillover_path = None
        displayed_output = raw_output

        # Check for 140-line spillover threshold
        if total_lines > self.config.max_output_lines:
            truncated = True
            logs_dir = private_dir / ".logs"
            log_file, log_filename = self._allocate_spillover_log_file(logs_dir, seq_id)

            try:
                log_file.write_text(raw_output, encoding="utf-8", errors="replace")
                spillover_path = str(log_file)
            except Exception as e:
                logger.error(f"Failed to write output spillover log to {log_file}: {e}")
                try:
                    log_file.unlink(missing_ok=True)
                except OSError:
                    pass

            head_count = min(self.config.truncation_head_lines, total_lines)
            remaining = max(0, total_lines - head_count)
            tail_count = min(self.config.truncation_tail_lines, remaining)

            head_lines = lines[:head_count]
            tail_lines = lines[-tail_count:] if tail_count > 0 else []

            if spillover_path is not None:
                sandbox_log_path = f"/workspace/private/.logs/{log_filename}"
                notice = (
                    f"\n... [Output truncated: {total_lines} lines total. "
                    f"Showing first {head_count} and last {tail_count} lines. "
                    f"Full output saved to {sandbox_log_path} (host: {log_file})] ...\n"
                )
            else:
                notice = (
                    f"\n... [Output truncated: {total_lines} lines total. "
                    f"Showing first {head_count} and last {tail_count} lines. "
                    f"Spillover save failed.] ...\n"
                )

            displayed_output = "\n".join(head_lines) + "\n" + notice + "\n".join(tail_lines)

        return ExecutionResult(
            exit_code=exit_code,
            stdout=stdout_str,
            stderr=stderr_str,
            output=displayed_output,
            raw_output=raw_output,
            total_lines=total_lines,
            truncated=truncated,
            spillover_path=spillover_path,
            timed_out=timed_out,
            is_sandboxed=is_sandboxed,
            command=command,
        )

    def run(
        self,
        cmd: str = "",
        seat_id: str = "seat_1",
        session_id: str = "default",
        cwd_scope: str = "shared",
        timeout_sec: Optional[float] = None,
        seq_id: Optional[int] = None,
        workspace_dir: Optional[Union[str, Path]] = None,
        **kwargs: Any,
    ) -> ExecutionResult:
        """Synchronous execution wrapper compatible with tools.py and sync callers."""
        coro = self.execute(
            cmd=cmd,
            session_id=session_id,
            seat_id=seat_id,
            cwd_scope=cwd_scope,
            timeout_sec=timeout_sec,
            seq_id=seq_id,
            workspace_dir=workspace_dir,
            **kwargs,
        )

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        if loop and loop.is_running():
            # Run in a background thread to prevent nested event loop conflict
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                return pool.submit(lambda: asyncio.run(coro)).result()
        else:
            return asyncio.run(coro)

    def execute_sync(self, *args: Any, **kwargs: Any) -> ExecutionResult:
        """Alias for synchronous execution."""
        return self.run(*args, **kwargs)


# ==============================================================================
# Global Singleton & Helper Functions
# ==============================================================================

_default_runner: Optional[SandboxRunner] = None
_runner_lock = threading.Lock()


def get_sandbox_runner(
    workspace_root: Optional[Union[str, Path]] = None,
    **kwargs: Any,
) -> SandboxRunner:
    """Retrieve or create the singleton SandboxRunner instance."""
    global _default_runner
    with _runner_lock:
        if _default_runner is None:
            _default_runner = SandboxRunner(workspace_root=workspace_root, **kwargs)
        return _default_runner


async def run_command(
    cmd: str,
    cwd_scope: str = "shared",
    timeout_sec: float = 15.0,
    session_id: str = "default",
    seat_id: str = "seat_1",
    seq_id: Optional[int] = None,
    workspace_dir: Optional[Union[str, Path]] = None,
    runner: Optional[SandboxRunner] = None,
    **kwargs: Any,
) -> ExecutionResult:
    """Top-level async function to execute a command inside the ephemeral sandbox."""
    active_runner = runner or get_sandbox_runner()
    return await active_runner.execute(
        cmd=cmd,
        session_id=session_id,
        seat_id=seat_id,
        cwd_scope=cwd_scope,
        timeout_sec=timeout_sec,
        seq_id=seq_id,
        workspace_dir=workspace_dir,
        **kwargs,
    )


async def run_sandboxed_command(*args: Any, **kwargs: Any) -> ExecutionResult:
    """Alias for run_command."""
    return await run_command(*args, **kwargs)
