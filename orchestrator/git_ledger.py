"""Sovereign Multi-Seat AI Council — Silent Git Ledger & Workspace Tracking.

This module provides Git operations on the shared workspace (`/shared/`):
- Automatic Git repository initialization with sensible defaults and empty initial commit.
- Silent per-seat auto-commits (`author: seat_id <seat_id@council.local>`) linked to events.
- Diff generation between commits, working trees, or individual files.
- Blame and log inspection with structured JSON outputs.
- Optional Git worktree management for parallel isolation and refactoring.
- Robust error handling for uninitialized repositories, missing files, or merge collisions.
"""

from __future__ import annotations

import logging
import os
import re
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

logger = logging.getLogger("council.git_ledger")


class GitLedgerError(Exception):
    """Base exception for Git Ledger failures."""
    pass


class GitLedger:
    """Git Ledger managing versioning, commits, diffs, and worktrees on `/shared/`."""

    def __init__(self, shared_dir: Union[str, Path]):
        """Initialize Git Ledger with target shared directory.
        
        Args:
            shared_dir: Path to the shared directory (e.g. `workspaces/<sid>/shared/`).
        """
        self.shared_dir = Path(shared_dir)
        self._lock = threading.RLock()

    def _normalize_path(self, file_path: Union[str, Path]) -> str:
        """Normalize file path to be relative to shared_dir and enforce containment."""
        raw = str(file_path).strip()
        if not raw:
            raise GitLedgerError("File path cannot be empty.")
        shared_root = self.shared_dir.resolve()
        p = Path(raw)
        resolved = p.resolve() if p.is_absolute() else (shared_root / p).resolve()
        try:
            rel = resolved.relative_to(shared_root)
        except ValueError as exc:
            raise GitLedgerError(
                f"Path '{file_path}' is outside shared directory '{self.shared_dir}'."
            ) from exc
        if ".git" in rel.parts:
            raise GitLedgerError(f"Access to .git path '{file_path}' is forbidden.")
        rel_str = rel.as_posix()
        if rel_str in ("", "."):
            raise GitLedgerError("File path cannot refer to the shared root directory itself.")
        return rel_str

    @staticmethod
    def _validate_ref(ref: str, label: str = "reference") -> str:
        """Reject empty or option-like git refs to prevent flag injection."""
        cleaned = ref.strip()
        if not cleaned or cleaned.startswith("-"):
            raise GitLedgerError(f"Invalid git {label}: '{ref}'.")
        return cleaned

    @staticmethod
    def _sanitize_author_identity(seat_id: str) -> tuple[str, str]:
        """Sanitize seat_id into safe git author/committer name and email."""
        raw = str(seat_id or "").strip()
        clean_name = re.sub(r"[\x00-\x1f\x7f<>]", "", raw)
        clean_name = re.sub(r"\s+", " ", clean_name).strip() or "Council"
        email_local = re.sub(r"[^A-Za-z0-9_.-]", "_", clean_name).strip("._-") or "seat"
        return clean_name, f"{email_local}@council.local"

    def _validate_branch_name(self, branch_name: str) -> str:
        """Strictly validate a branch name against traversal and git ref-format rules."""
        cleaned = self._validate_ref(branch_name, "branch_name")
        if (
            ".." in cleaned
            or cleaned.startswith("/")
            or cleaned.endswith("/")
            or cleaned.endswith(".")
            or cleaned.endswith(".lock")
            or "@{" in cleaned
            or re.search(r"[\x00-\x20\x7f~^:?*\[\\]", cleaned)
        ):
            raise GitLedgerError(f"Invalid git branch_name: '{branch_name}'.")
        res = self._run_git(["check-ref-format", "--branch", cleaned], check=False)
        if res.returncode != 0:
            raise GitLedgerError(f"Invalid git branch_name: '{branch_name}'.")
        return cleaned

    def _is_commit_or_ref(self, token: str) -> bool:
        """Return True if token looks like a git commit SHA/ref rather than a workspace file path."""
        t = token.strip()
        if not t or t.startswith("-"):
            return False
        # Existing workspace file always wins over ref heuristics
        try:
            norm = self._normalize_path(t)
            if (self.shared_dir / norm).exists():
                return False
        except GitLedgerError:
            pass
        if t == "HEAD" or t.startswith("HEAD~") or t.startswith("HEAD^"):
            return True
        if re.fullmatch(r"[0-9a-fA-F]{7,40}", t):
            return True
        with self._lock:
            if self.is_initialized():
                res = self._run_git(
                    ["rev-parse", "--verify", "--quiet", f"{t}^{{commit}}"],
                    check=False,
                )
                if res.returncode == 0:
                    return True
        return False

    def _run_git(
        self,
        args: List[str],
        cwd: Optional[Path] = None,
        check: bool = True,
        input_text: Optional[str] = None,
        extra_env: Optional[Dict[str, str]] = None,
        timeout: float = 30.0,
    ) -> subprocess.CompletedProcess[str]:
        """Execute a git command safely with clean environment and timeout."""
        target_cwd = cwd or self.shared_dir
        if not target_cwd.exists():
            target_cwd.mkdir(parents=True, exist_ok=True)

        env = os.environ.copy()
        env["GIT_CONFIG_NOSYSTEM"] = "1"
        env["LC_ALL"] = "C"
        env["GIT_TERMINAL_PROMPT"] = "0"
        # Scrub external git environment variables to prevent host repo contamination
        env.pop("GIT_DIR", None)
        env.pop("GIT_WORK_TREE", None)
        env.pop("GIT_INDEX_FILE", None)
        if extra_env:
            env.update(extra_env)

        try:
            res = subprocess.run(
                ["git"] + args,
                cwd=str(target_cwd),
                capture_output=True,
                text=True,
                check=False,
                input=input_text,
                env=env,
                timeout=timeout,
            )
            if check and res.returncode != 0:
                err_msg = res.stderr.strip() or res.stdout.strip() or f"Git error code {res.returncode}"
                raise GitLedgerError(f"Git command failed: git {' '.join(args)} -> {err_msg}")
            return res
        except subprocess.TimeoutExpired as exc:
            raise GitLedgerError(f"Git command timed out after {timeout}s: git {' '.join(args)}") from exc
        except FileNotFoundError:
            raise GitLedgerError("git executable not found in system PATH.")

    # -----------------------------------------------------------------
    # Auto-Init & Status
    # -----------------------------------------------------------------

    def is_initialized(self) -> bool:
        """Check if shared_dir is an initialized Git repository (supports worktree .git files)."""
        return (self.shared_dir / ".git").exists()

    def auto_init(self) -> bool:
        """Initialize a Git repository in shared_dir if not already initialized.
        
        Configures user name, email, default branch, .gitignore, and creates
        an initial empty commit so rev-parse HEAD always succeeds.
        
        Returns:
            True if newly initialized, False if already present.
        """
        with self._lock:
            if self.is_initialized():
                return False

            self.shared_dir.mkdir(parents=True, exist_ok=True)

            # 1. git init with master branch
            res = self._run_git(["init", "-b", "master"], check=False)
            if res.returncode != 0:
                # Fallback for older git without -b flag
                self._run_git(["init"])
                self._run_git(["checkout", "-B", "master"], check=False)

            # 2. Local config (zero global contamination)
            self._run_git(["config", "user.name", "Sovereign Council"])
            self._run_git(["config", "user.email", "council@local"])
            self._run_git(["config", "commit.gpgSign", "false"])

            # 3. Create .gitignore if absent
            gitignore_path = self.shared_dir / ".gitignore"
            if not gitignore_path.exists():
                gitignore_path.write_text(
                    ".worktrees/\n"
                    "__pycache__/\n"
                    "*.pyc\n"
                    ".DS_Store\n"
                )

            # 4. Stage & create initial baseline commit
            self._run_git(["add", "-A"])
            self._run_git(
                [
                    "commit",
                    "--allow-empty",
                    "-m", "chore: initial council workspace commit",
                    "--author=Council <system@council.local>",
                ]
            )

            logger.info("Initialized Git Ledger repository at %s", self.shared_dir)
            return True

    def get_head_commit(self) -> Optional[str]:
        """Retrieve current HEAD commit SHA (40-char hex) or None if uninitialized."""
        with self._lock:
            if not self.is_initialized():
                return None
            res = self._run_git(["rev-parse", "HEAD"], check=False)
            if res.returncode == 0:
                return res.stdout.strip()
            return None

    def status(self) -> str:
        """Retrieve concise git status (--short)."""
        with self._lock:
            if not self.is_initialized():
                return "Repository not initialized."
            res = self._run_git(["status", "--short"], check=False)
            return res.stdout.strip()

    # -----------------------------------------------------------------
    # Auto-Commit (Per-Seat Silent Tracking)
    # -----------------------------------------------------------------

    def auto_commit(
        self,
        seat_id: str,
        message: Optional[str] = None,
        files: Optional[List[str]] = None,
    ) -> Optional[str]:
        """Silently commit workspace changes authored by seat_id.
        
        Args:
            seat_id: Identifier of the acting seat (e.g. "seat_1").
            message: Optional descriptive commit message.
            files: Optional explicit list of relative file paths to commit; stages all if None.
            
        Returns:
            The commit SHA (new or current HEAD if working tree is clean).
        """
        with self._lock:
            if not self.is_initialized():
                self.auto_init()

            # 1. Stage changes
            if files:
                for f in files:
                    rel_f = self._normalize_path(f)
                    add_res = self._run_git(["add", "--", rel_f], check=False)
                    if add_res.returncode != 0:
                        err_msg = (add_res.stderr or add_res.stdout or "").strip()
                        if not (self.shared_dir / rel_f).exists() and "did not match any files" in err_msg.lower():
                            logger.debug("Skipping already-deleted untracked path during auto_commit: %s", rel_f)
                            continue
                        raise GitLedgerError(
                            f"Failed to stage '{rel_f}': {err_msg or f'Git error code {add_res.returncode}'}"
                        )
            else:
                self._run_git(["add", "-A"])

            # 2. Check for staged changes
            staged_check = self._run_git(["diff", "--cached", "--name-only"], check=False)
            if not staged_check.stdout.strip():
                # Clean staging area; return current HEAD
                return self.get_head_commit()

            # 3. Commit with sanitized matching seat_id author and committer
            author_name, author_email = self._sanitize_author_identity(seat_id)
            author = f"{author_name} <{author_email}>"
            commit_msg = message or f"seat[{author_name}]: auto-commit workspace changes"
            env_override = {
                "GIT_AUTHOR_NAME": author_name,
                "GIT_AUTHOR_EMAIL": author_email,
                "GIT_COMMITTER_NAME": author_name,
                "GIT_COMMITTER_EMAIL": author_email,
            }
            self._run_git(
                ["commit", "-m", commit_msg, f"--author={author}"],
                extra_env=env_override,
            )

            head_sha = self.get_head_commit()
            logger.debug("Auto-committed changes by %s: SHA=%s", author_name, head_sha)
            return head_sha

    def write_shared_and_commit(
        self,
        rel_path: Union[str, Path],
        content: Union[str, bytes],
        seat_id: str,
        message: Optional[str] = None,
        encoding: str = "utf-8",
    ) -> Optional[str]:
        """Atomically write a file inside shared_dir (temp + os.replace) and commit it under self._lock."""
        with self._lock:
            norm_rel = self._normalize_path(rel_path)
            target = (self.shared_dir / norm_rel).resolve()
            target.parent.mkdir(parents=True, exist_ok=True)
            data = content if isinstance(content, bytes) else content.encode(encoding)
            fd, tmp_name = tempfile.mkstemp(
                dir=str(target.parent),
                prefix=f".{target.name}.",
                suffix=".tmp",
            )
            try:
                with os.fdopen(fd, "wb") as tmp_fh:
                    tmp_fh.write(data)
                    tmp_fh.flush()
                    os.fsync(tmp_fh.fileno())
                os.replace(tmp_name, target)
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
            return self.auto_commit(seat_id=seat_id, message=message, files=[norm_rel])

    # -----------------------------------------------------------------
    # Diff, Blame, Show & Log Inspection
    # -----------------------------------------------------------------

    def get_diff(
        self,
        commit_a: Optional[str] = None,
        commit_b: Optional[str] = None,
        file_path: Optional[str] = None,
        cached: bool = False,
    ) -> str:
        """Generate git diff output.
        
        Args:
            commit_a: Base commit or branch (optional).
            commit_b: Target commit or branch (optional).
            file_path: Optional specific file path to scope the diff.
            cached: If True and no commits specified, diff staged changes against HEAD.
            
        Returns:
            Unified diff string.
        """
        with self._lock:
            if not self.is_initialized():
                return ""

            args = ["diff"]
            if cached and not commit_a and not commit_b:
                args.append("--cached")

            if commit_a and commit_b:
                ca = self._validate_ref(commit_a, "commit_a")
                cb = self._validate_ref(commit_b, "commit_b")
                args.append(f"{ca}..{cb}")
            elif commit_a:
                args.append(self._validate_ref(commit_a, "commit_a"))

            if file_path:
                rel_fp = self._normalize_path(file_path)
                args.extend(["--", rel_fp])

            res = self._run_git(args, check=False)
            return res.stdout

    def blame(
        self,
        file_path: str,
        start_line: Optional[int] = None,
        end_line: Optional[int] = None,
    ) -> str:
        """Run git blame on a file in shared_dir.
        
        Args:
            file_path: Relative or absolute path to the file.
            start_line: Optional starting line number.
            end_line: Optional ending line number.
            
        Returns:
            Formatted blame output.
        """
        with self._lock:
            if not self.is_initialized():
                raise GitLedgerError("Git repository is not initialized.")

            rel_target = self._normalize_path(file_path)
            target = (self.shared_dir / rel_target).resolve()
            if not target.exists():
                raise GitLedgerError(f"Target file does not exist: {file_path}")

            args = ["blame", "-w", "-M"]
            if start_line is not None and end_line is not None:
                args.extend(["-L", f"{int(start_line)},{int(end_line)}"])
            elif start_line is not None:
                args.extend(["-L", f"{int(start_line)},"])

            args.extend(["--", rel_target])
            res = self._run_git(args, check=False)
            if res.returncode != 0:
                err = res.stderr.strip()
                if "no such path" in err.lower() or "has not been committed" in err.lower():
                    return f"File '{file_path}' has not yet been committed to Git history."
                raise GitLedgerError(f"Git blame failed: {err}")
            return res.stdout

    def log(
        self,
        max_count: int = 20,
        file_path: Optional[str] = None,
        revision: Optional[str] = None,
        include_stat: bool = False,
    ) -> List[Dict[str, Any]]:
        """Retrieve structured Git commit history.
        
        Returns:
            List of commit dicts: `[{"sha", "author", "email", "timestamp", "date", "message", "files"}]`
        """
        with self._lock:
            if not self.is_initialized():
                return []

            safe_count = max(1, min(500, int(max_count)))
            # %x1e (record separator), %H (sha), %an (author), %ae (email), %at (ts), %s (subject)
            args = ["log", f"-n{safe_count}", "--format=%x1e%H%x00%an%x00%ae%x00%at%x00%s", "--name-status"]
            if revision:
                args.append(self._validate_ref(revision, "revision"))
            if file_path:
                rel_fp = self._normalize_path(file_path)
                args.extend(["--", rel_fp])

            res = self._run_git(args, check=False)
            if res.returncode != 0:
                return []

            commits: List[Dict[str, Any]] = []
            raw_entries = res.stdout.split("\x1e")

            for entry in raw_entries:
                entry = entry.strip()
                if not entry:
                    continue

                lines = entry.split("\n")
                header_parts = lines[0].split("\x00")
                if len(header_parts) < 5:
                    continue

                sha, author, email, ts_str, subject = header_parts[:5]
                ts = int(ts_str) if ts_str.isdigit() else 0
                date_str = datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else ""

                changed_files: List[Dict[str, str]] = []
                for file_line in lines[1:]:
                    file_line = file_line.strip()
                    if not file_line:
                        continue
                    parts = file_line.split("\t", 1)
                    if len(parts) == 2:
                        changed_files.append({"status": parts[0], "path": parts[1]})
                    elif len(parts) == 1 and parts[0]:
                        changed_files.append({"status": "M", "path": parts[0]})

                commit_entry: Dict[str, Any] = {
                    "sha": sha,
                    "author": author,
                    "email": email,
                    "timestamp": ts,
                    "date": date_str,
                    "message": subject,
                    "files": changed_files,
                }
                if include_stat:
                    stat_res = self._run_git(["show", "--stat", "--format=", sha], check=False)
                    if stat_res.returncode == 0:
                        commit_entry["stat"] = stat_res.stdout.strip()
                commits.append(commit_entry)

            return commits

    def show(self, commit_sha: str = "HEAD", file_path: Optional[str] = None) -> str:
        """Show commit metadata and patch diff."""
        with self._lock:
            if not self.is_initialized():
                return "Repository not initialized."

            safe_sha = self._validate_ref(commit_sha, "commit_sha")
            args = ["show", "--stat", "--patch", safe_sha]
            if file_path:
                rel_fp = self._normalize_path(file_path)
                args.extend(["--", rel_fp])

            res = self._run_git(args, check=False)
            return res.stdout if res.returncode == 0 else res.stderr

    def revert_commit(
        self,
        commit_sha: str,
        seat_id: str = "OBSERVER_DATA",
    ) -> Dict[str, Any]:
        """Safely revert a specific commit in /shared/ with seat_id attribution.

        Refuses cleanly on a dirty working tree, handles merge commits via `-m 1`,
        and aborts cleanly on conflict while preserving the existing working tree.
        """
        with self._lock:
            if not self.is_initialized():
                raise GitLedgerError("Repository not initialized.")

            safe_sha = self._validate_ref(commit_sha, "commit_sha")
            rev_res = self._run_git(["rev-parse", "--verify", "--quiet", f"{safe_sha}^{{commit}}"], check=False)
            if rev_res.returncode != 0:
                raise GitLedgerError(f"Commit '{commit_sha}' not found.")
            resolved_sha = rev_res.stdout.strip()

            dirty_res = self._run_git(["status", "--porcelain"], check=False)
            if dirty_res.stdout.strip():
                dirty_files = [
                    line[3:].strip() if len(line) >= 4 else line.strip()
                    for line in dirty_res.stdout.splitlines()
                    if line.strip()
                ]
                return {
                    "status": "dirty",
                    "reverted_sha": resolved_sha,
                    "dirty_files": dirty_files,
                    "error": "Working tree has uncommitted changes; commit or discard them before reverting.",
                }

            author_name, author_email = self._sanitize_author_identity(seat_id or "OBSERVER_DATA")
            env_override = {
                "GIT_AUTHOR_NAME": author_name,
                "GIT_AUTHOR_EMAIL": author_email,
                "GIT_COMMITTER_NAME": author_name,
                "GIT_COMMITTER_EMAIL": author_email,
            }

            revert_args = ["revert", "--no-commit"]
            parents_res = self._run_git(["rev-list", "--parents", "-n", "1", resolved_sha], check=False)
            if parents_res.returncode == 0:
                parts = parents_res.stdout.strip().split()
                if len(parts) > 2:
                    revert_args.extend(["-m", "1"])
            revert_args.append(resolved_sha)

            res = self._run_git(
                revert_args,
                check=False,
                extra_env=env_override,
            )
            if res.returncode != 0:
                self._run_git(["revert", "--abort"], check=False)
                err_msg = res.stderr.strip() or res.stdout.strip() or "Revert conflict"
                return {
                    "status": "conflict",
                    "reverted_sha": resolved_sha,
                    "error": err_msg,
                }

            commit_res = self._run_git(
                [
                    "commit",
                    "--no-edit",
                    "-m",
                    f"{author_name} reverted commit {resolved_sha[:8]}",
                    f"--author={author_name} <{author_email}>",
                ],
                check=False,
                extra_env=env_override,
            )
            if commit_res.returncode != 0:
                self._run_git(["revert", "--abort"], check=False)
                err_msg = commit_res.stderr.strip() or commit_res.stdout.strip() or "Commit failed"
                return {
                    "status": "error",
                    "reverted_sha": resolved_sha,
                    "error": err_msg,
                }

            return {
                "status": "reverted",
                "reverted_sha": resolved_sha,
                "commit_sha": self.get_head_commit(),
            }

    # -----------------------------------------------------------------
    # Optional Worktree Management (Section 4 & 10)
    # -----------------------------------------------------------------

    def worktree_create(
        self,
        branch_name: str,
        path: Optional[Union[str, Path]] = None,
    ) -> Dict[str, Any]:
        """Create a new isolated Git worktree for parallel refactoring or testing.
        
        Args:
            branch_name: Name of the new branch.
            path: Destination worktree path (must be contained inside shared_dir;
                defaults to `shared_dir/.worktrees/<branch>`).
            
        Returns:
            Metadata dictionary for the created worktree.
        """
        with self._lock:
            if not self.is_initialized():
                self.auto_init()

            safe_branch = self._validate_branch_name(branch_name)
            shared_root = self.shared_dir.resolve()
            if path is not None:
                p = Path(str(path).strip())
                wt_path = p.resolve() if p.is_absolute() else (shared_root / p).resolve()
                try:
                    rel = wt_path.relative_to(shared_root)
                except ValueError as exc:
                    raise GitLedgerError(
                        f"Worktree path '{path}' is outside shared directory '{self.shared_dir}'."
                    ) from exc
                if rel.as_posix() in ("", ".") or ".git" in rel.parts:
                    raise GitLedgerError(f"Invalid worktree destination path: '{path}'.")
            else:
                worktrees_root = (shared_root / ".worktrees").resolve()
                wt_path = (worktrees_root / safe_branch).resolve()
                try:
                    wt_path.relative_to(worktrees_root)
                except ValueError as exc:
                    raise GitLedgerError(
                        f"Worktree branch '{branch_name}' escapes '{worktrees_root}'."
                    ) from exc
                if wt_path == worktrees_root:
                    raise GitLedgerError(f"Invalid worktree branch name: '{branch_name}'.")

            wt_path.parent.mkdir(parents=True, exist_ok=True)

            res = self._run_git(["worktree", "add", "-b", safe_branch, str(wt_path), "HEAD"], check=False)
            if res.returncode != 0:
                err = res.stderr.strip()
                # If branch already exists, try checking out existing branch
                if "already exists" in err.lower():
                    res = self._run_git(["worktree", "add", str(wt_path), safe_branch], check=False)
                if res.returncode != 0:
                    raise GitLedgerError(f"Failed to create worktree '{branch_name}': {res.stderr.strip()}")

            return {
                "branch": safe_branch,
                "path": str(wt_path),
                "status": "created",
            }

    def worktree_list(self) -> List[Dict[str, Any]]:
        """List active Git worktrees."""
        with self._lock:
            if not self.is_initialized():
                return []

            res = self._run_git(["worktree", "list", "--porcelain"], check=False)
            if res.returncode != 0:
                return []

            worktrees: List[Dict[str, Any]] = []
            current: Dict[str, Any] = {}

            for line in res.stdout.strip().split("\n"):
                line = line.strip()
                if not line:
                    if current:
                        worktrees.append(current)
                        current = {}
                    continue

                if line.startswith("worktree "):
                    current["path"] = line[9:]
                elif line.startswith("HEAD "):
                    current["head"] = line[5:]
                elif line.startswith("branch "):
                    current["branch"] = line[7:]
                elif line == "bare":
                    current["bare"] = True

            if current:
                worktrees.append(current)

            return worktrees

    def worktree_diff(self, branch_name: str) -> str:
        """Diff worktree branch against master/HEAD."""
        with self._lock:
            if not self.is_initialized():
                return ""
            safe_branch = self._validate_ref(branch_name, "branch_name")
            return self.get_diff(commit_a="HEAD", commit_b=safe_branch)

    def worktree_merge(self, branch_name: str, seat_id: Optional[str] = None) -> Dict[str, Any]:
        """Merge a worktree branch into current HEAD with conflict protection and seat attribution.
        
        Returns:
            Dict containing merge status and conflicted files if collision occurs.
        """
        with self._lock:
            if not self.is_initialized():
                raise GitLedgerError("Repository not initialized.")

            safe_branch = self._validate_ref(branch_name, "branch_name")
            author_seat, author_email = self._sanitize_author_identity(seat_id or "Council")
            merge_msg = f"seat[{author_seat}]: merge branch '{safe_branch}'"
            env_override = {
                "GIT_AUTHOR_NAME": author_seat,
                "GIT_AUTHOR_EMAIL": author_email,
                "GIT_COMMITTER_NAME": author_seat,
                "GIT_COMMITTER_EMAIL": author_email,
            }

            res = self._run_git(
                [
                    "merge",
                    "--no-ff",
                    "-m", merge_msg,
                    safe_branch,
                ],
                check=False,
                extra_env=env_override,
            )

            if res.returncode == 0:
                head_sha = self.get_head_commit()
                return {"status": "merged", "branch": safe_branch, "commit_sha": head_sha}

            # Check for conflicts without stripping leading porcelain status column
            status_res = self._run_git(["status", "--porcelain"], check=False)
            conflicted_files = []
            for line in status_res.stdout.splitlines():
                if len(line) >= 4:
                    xy = line[:2]
                    if "U" in xy or xy in ("AA", "DD"):
                        conflicted_files.append(line[3:].strip().strip('"'))

            # Abort merge cleanly to leave working tree intact
            self._run_git(["merge", "--abort"], check=False)

            return {
                "status": "conflict",
                "branch": safe_branch,
                "conflicted_files": conflicted_files,
                "message": "Merge conflict detected; merge was safely aborted.",
            }

    def worktree_remove(self, branch_name_or_path: str, force: bool = False) -> bool:
        """Remove a Git worktree and clean up references."""
        with self._lock:
            if not self.is_initialized():
                return False

            raw = str(branch_name_or_path).strip()
            if not raw or raw.startswith("-"):
                raise GitLedgerError(f"Invalid worktree target: '{branch_name_or_path}'.")

            # Resolve worktree path from active worktree list or .worktrees/<branch>
            wt_path: Optional[Path] = None
            for wt in self.worktree_list():
                wt_branch = wt.get("branch", "")
                wt_p_str = wt.get("path", "")
                if (
                    wt_branch == f"refs/heads/{raw}"
                    or wt_branch == raw
                    or wt_p_str == raw
                    or (wt_p_str and Path(wt_p_str).name == raw)
                ):
                    wt_path = Path(wt_p_str)
                    break

            if wt_path is None:
                cand = Path(raw)
                wt_path = cand if cand.is_absolute() else (self.shared_dir / ".worktrees" / raw)

            args = ["worktree", "remove"]
            if force:
                args.append("--force")
            args.append(str(wt_path))

            res = self._run_git(args, check=False)
            if res.returncode != 0:
                if not force:
                    return False
                # Force-only fallback cleanup strictly contained inside shared_dir
                shared_root = self.shared_dir.resolve()
                try:
                    wt_resolved = wt_path.resolve()
                    wt_resolved.relative_to(shared_root)
                except ValueError:
                    return False
                if wt_resolved != shared_root and wt_resolved.exists():
                    shutil.rmtree(wt_resolved, ignore_errors=True)
                    self._run_git(["worktree", "prune"], check=False)
                    return True
                return False

            self._run_git(["worktree", "prune"], check=False)
            return True

    # -----------------------------------------------------------------
    # Unified Tool Dispatcher: git_inspect (Section 4 Tier 1 Primitives)
    # -----------------------------------------------------------------

    def create_milestone_tag(
        self,
        label: str = "",
        message: str = "",
        seat_id: str = "OBSERVER",
        wave_id: Optional[int] = None,
    ) -> Optional[Dict[str, str]]:
        """Create an annotated milestone Git tag at HEAD (collision-safe, sanitized ref)."""
        with self._lock:
            if not self.is_initialized():
                return None
            head_sha = self.get_head_commit()
            if not head_sha:
                return None
            short_sha = head_sha[:8]
            raw_label = str(label or "").strip().lower()
            slug = re.sub(r"[^a-z0-9._-]+", "-", raw_label).strip("-._")[:48]
            if not slug:
                slug = f"w{wave_id}" if wave_id is not None else "checkpoint"
            base_tag = f"milestone/{slug}-{short_sha}"

            # Validate base_tag once before collision probing so fallback never reverts to an invalid ref
            chk = self._run_git(["check-ref-format", "--allow-onelevel", f"refs/tags/{base_tag}"], check=False)
            if chk.returncode != 0:
                base_tag = f"milestone/cp-{short_sha}"

            # Pick a collision-free valid ref name (unbounded counter fallback to monotonic ns)
            tag_name = base_tag
            exists = self._run_git(["rev-parse", "-q", "--verify", f"refs/tags/{tag_name}"], check=False)
            if exists.returncode == 0:
                found_free = False
                for idx in range(1, 1000):
                    candidate = f"{base_tag}-{idx}"
                    exists = self._run_git(["rev-parse", "-q", "--verify", f"refs/tags/{candidate}"], check=False)
                    if exists.returncode != 0:
                        tag_name = candidate
                        found_free = True
                        break
                if not found_free:
                    tag_name = f"{base_tag}-{time.time_ns()}"
                    chk_fb = self._run_git(["check-ref-format", "--allow-onelevel", f"refs/tags/{tag_name}"], check=False)
                    if chk_fb.returncode != 0:
                        tag_name = f"milestone/cp-{short_sha}-{time.time_ns()}"

            author_name, author_email = self._sanitize_author_identity(seat_id or "OBSERVER")
            tag_msg = (message or f"Milestone {tag_name} by {author_name}").strip()[:500]
            res = self._run_git(
                ["tag", "-a", tag_name, head_sha, "-m", tag_msg],
                check=False,
                extra_env={
                    "GIT_AUTHOR_NAME": author_name,
                    "GIT_AUTHOR_EMAIL": author_email,
                    "GIT_COMMITTER_NAME": author_name,
                    "GIT_COMMITTER_EMAIL": author_email,
                },
            )
            if res.returncode != 0:
                return None
            return {"tag": tag_name, "commit_sha": head_sha}

    def git_inspect(self, action: str, target: Optional[str] = None, **kwargs) -> Any:
        """Unified dispatch for the Tier 1 `git_inspect(action, target)` tool primitive.
        
        Supported actions:
            - `log`: inspect commit log (target = optional file_path or flags like '-n 5 --stat')
            - `diff`: inspect diff (target = optional commit_a, range a..b, or file_path)
            - `blame`: inspect line-by-line authorship (target = file_path)
            - `show`: inspect commit details/patch (target = commit_sha)
            - `status`: inspect working tree status
            - `head`: get current HEAD commit SHA
            - `worktree`: manage worktrees (subaction in create, list, diff, merge, remove)
        """
        action = action.lower().strip()

        if action == "log":
            max_count = int(kwargs.get("max_count", 20))
            include_stat = bool(kwargs.get("stat", False))
            file_path: Optional[str] = kwargs.get("file_path")
            revision: Optional[str] = kwargs.get("revision")

            if target and target.strip():
                try:
                    tokens = shlex.split(target.strip())
                except ValueError:
                    tokens = target.strip().split()
                i = 0
                while i < len(tokens):
                    tok = tokens[i]
                    if tok == "-n" and i + 1 < len(tokens) and tokens[i + 1].isdigit():
                        max_count = max(1, min(500, int(tokens[i + 1])))
                        i += 2
                        continue
                    m_num = re.fullmatch(r"-n?(\d+)", tok)
                    if m_num:
                        max_count = max(1, min(500, int(m_num.group(1))))
                        i += 1
                        continue
                    if tok.startswith("--max-count=") and tok.split("=", 1)[1].isdigit():
                        max_count = max(1, min(500, int(tok.split("=", 1)[1])))
                        i += 1
                        continue
                    if tok == "--stat":
                        include_stat = True
                        i += 1
                        continue
                    if tok.startswith("-"):
                        raise GitLedgerError(f"Unsupported git log flag '{tok}'. Allowed: -n <N>, --max-count=<N>, --stat.")
                    if tok.isdigit() and not (self.shared_dir / tok).exists() and "max_count" not in kwargs:
                        max_count = max(1, min(500, int(tok)))
                    elif revision is None and self._is_commit_or_ref(tok):
                        revision = tok
                    elif file_path is None:
                        file_path = tok
                    i += 1

            return self.log(
                max_count=max_count,
                file_path=file_path,
                revision=revision,
                include_stat=include_stat,
            )

        elif action == "diff":
            commit_a = kwargs.get("commit_a")
            commit_b = kwargs.get("commit_b")
            file_path = kwargs.get("file_path")
            if target and not commit_a:
                t = target.strip()
                if ".." in t and not (self.shared_dir / t).exists():
                    parts = t.split("..", 1)
                    return self.get_diff(
                        commit_a=parts[0] or None,
                        commit_b=parts[1] or None,
                        file_path=file_path,
                    )
                if self._is_commit_or_ref(t):
                    return self.get_diff(commit_a=t, commit_b=commit_b, file_path=file_path)
                return self.get_diff(commit_a=None, commit_b=commit_b, file_path=file_path or t)
            return self.get_diff(commit_a=commit_a, commit_b=commit_b, file_path=file_path or target)

        elif action == "blame":
            if not target:
                raise GitLedgerError("git_inspect blame requires a target file_path.")
            start = kwargs.get("start_line")
            end = kwargs.get("end_line")
            return self.blame(file_path=target, start_line=start, end_line=end)

        elif action == "show":
            commit_sha = target or "HEAD"
            return self.show(commit_sha=commit_sha, file_path=kwargs.get("file_path"))

        elif action == "status":
            return self.status()

        elif action == "head":
            return self.get_head_commit() or "Uncommitted"

        elif action == "worktree":
            subaction = kwargs.get("subaction")
            branch = kwargs.get("branch")
            force = bool(kwargs.get("force", False))
            seat_id = kwargs.get("seat_id")
            wt_path = kwargs.get("path")

            if subaction:
                subaction = str(subaction).lower().strip()
                if not branch and subaction != "list":
                    branch = target
            elif target and target.strip():
                try:
                    parts = shlex.split(target.strip())
                except ValueError:
                    parts = target.strip().split()
                subaction = parts[0].lower()
                rest = parts[1:]
                positional: List[str] = []
                idx = 0
                while idx < len(rest):
                    tok = rest[idx]
                    if tok in ("--force", "-f"):
                        force = True
                    elif tok == "--seat" and idx + 1 < len(rest):
                        seat_id = rest[idx + 1]
                        idx += 2
                        continue
                    elif tok.startswith("-"):
                        raise GitLedgerError(f"Unsupported worktree flag '{tok}'.")
                    else:
                        positional.append(tok)
                    idx += 1
                if not branch and positional:
                    branch = positional[0]
            else:
                subaction = "list"

            if subaction == "create":
                if not branch:
                    raise GitLedgerError("worktree create requires a branch name.")
                return self.worktree_create(branch_name=branch, path=wt_path)
            elif subaction == "list":
                return self.worktree_list()
            elif subaction == "diff":
                if not branch:
                    raise GitLedgerError("worktree diff requires a branch name.")
                return self.worktree_diff(branch_name=branch)
            elif subaction == "merge":
                if not branch:
                    raise GitLedgerError("worktree merge requires a branch name.")
                return self.worktree_merge(branch_name=branch, seat_id=seat_id)
            elif subaction == "remove":
                if not branch:
                    raise GitLedgerError("worktree remove requires a branch name or path.")
                return self.worktree_remove(branch_name_or_path=branch, force=force)
            else:
                raise GitLedgerError(f"Unknown worktree subaction '{subaction}'.")

        else:
            raise GitLedgerError(f"Unknown git_inspect action '{action}'. Choose from: log, diff, blame, show, status, head, worktree.")


# =====================================================================
# Standalone Module Functions (Functional API)
# =====================================================================

def auto_init(shared_dir: Union[str, Path]) -> bool:
    """Initialize a Git repository in shared_dir."""
    return GitLedger(shared_dir).auto_init()


def auto_commit(
    shared_dir: Union[str, Path],
    seat_id: str,
    message: Optional[str] = None,
    files: Optional[List[str]] = None,
) -> Optional[str]:
    """Auto-commit changes in shared_dir authored by seat_id."""
    return GitLedger(shared_dir).auto_commit(seat_id=seat_id, message=message, files=files)


def get_diff(
    shared_dir: Union[str, Path],
    commit_a: Optional[str] = None,
    commit_b: Optional[str] = None,
    file_path: Optional[str] = None,
) -> str:
    """Get git diff in shared_dir."""
    return GitLedger(shared_dir).get_diff(commit_a=commit_a, commit_b=commit_b, file_path=file_path)


def blame(
    shared_dir: Union[str, Path],
    file_path: str,
    start_line: Optional[int] = None,
    end_line: Optional[int] = None,
) -> str:
    """Run git blame on a file in shared_dir."""
    return GitLedger(shared_dir).blame(file_path=file_path, start_line=start_line, end_line=end_line)


def log(
    shared_dir: Union[str, Path],
    max_count: int = 20,
    file_path: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Retrieve structured commit log from shared_dir."""
    return GitLedger(shared_dir).log(max_count=max_count, file_path=file_path)


def show(
    shared_dir: Union[str, Path],
    commit_sha: str = "HEAD",
    file_path: Optional[str] = None,
) -> str:
    """Run git show on shared_dir."""
    return GitLedger(shared_dir).show(commit_sha=commit_sha, file_path=file_path)


def git_inspect(
    shared_dir: Union[str, Path],
    action: str,
    target: Optional[str] = None,
    **kwargs,
) -> Any:
    """Execute git_inspect tool primitive on shared_dir."""
    return GitLedger(shared_dir).git_inspect(action=action, target=target, **kwargs)
