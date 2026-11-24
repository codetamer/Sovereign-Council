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
import shutil
import subprocess
import threading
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
        """Normalize file path to be relative to shared_dir."""
        p = Path(file_path)
        if p.is_absolute():
            try:
                return str(p.resolve().relative_to(self.shared_dir.resolve()))
            except ValueError:
                return p.name
        return str(p)

    def _run_git(
        self,
        args: List[str],
        cwd: Optional[Path] = None,
        check: bool = True,
        input_text: Optional[str] = None,
        extra_env: Optional[Dict[str, str]] = None,
    ) -> subprocess.CompletedProcess[str]:
        """Execute a git command safely with clean environment."""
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
            )
            if check and res.returncode != 0:
                err_msg = res.stderr.strip() or res.stdout.strip() or f"Git error code {res.returncode}"
                raise GitLedgerError(f"Git command failed: git {' '.join(args)} -> {err_msg}")
            return res
        except FileNotFoundError:
            raise GitLedgerError("git executable not found in system PATH.")

    # -----------------------------------------------------------------
    # Auto-Init & Status
    # -----------------------------------------------------------------

    def is_initialized(self) -> bool:
        """Check if shared_dir is an initialized Git repository."""
        return (self.shared_dir / ".git").is_dir()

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
        if not self.is_initialized():
            return None
        res = self._run_git(["rev-parse", "HEAD"], check=False)
        if res.returncode == 0:
            return res.stdout.strip()
        return None

    def status(self) -> str:
        """Retrieve concise git status (--short)."""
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
                    self._run_git(["add", "--", rel_f], check=False)
            else:
                self._run_git(["add", "-A"])

            # 2. Check for staged changes
            staged_check = self._run_git(["diff", "--cached", "--name-only"], check=False)
            if not staged_check.stdout.strip():
                # Clean staging area; return current HEAD
                return self.get_head_commit()

            # 3. Commit with seat_id author
            author = f"{seat_id} <{seat_id}@council.local>"
            commit_msg = message or f"seat[{seat_id}]: auto-commit workspace changes"
            self._run_git(["commit", "-m", commit_msg, f"--author={author}"])

            head_sha = self.get_head_commit()
            logger.debug("Auto-committed changes by %s: SHA=%s", seat_id, head_sha)
            return head_sha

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
        if not self.is_initialized():
            return ""

        args = ["diff"]
        if cached and not commit_a and not commit_b:
            args.append("--cached")

        if commit_a and commit_b:
            args.append(f"{commit_a}..{commit_b}")
        elif commit_a:
            args.append(commit_a)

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
        if not self.is_initialized():
            raise GitLedgerError("Git repository is not initialized.")

        target = Path(file_path) if Path(file_path).is_absolute() else (self.shared_dir / file_path)
        if not target.exists():
            raise GitLedgerError(f"Target file does not exist: {file_path}")

        rel_target = self._normalize_path(target)
        args = ["blame", "-w", "-M"]
        if start_line is not None and end_line is not None:
            args.extend(["-L", f"{start_line},{end_line}"])
        elif start_line is not None:
            args.extend(["-L", f"{start_line},"])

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
    ) -> List[Dict[str, Any]]:
        """Retrieve structured Git commit history.
        
        Returns:
            List of commit dicts: `[{"sha", "author", "email", "timestamp", "date", "message", "files"}]`
        """
        if not self.is_initialized():
            return []

        # %x1e (record separator), %H (sha), %an (author), %ae (email), %at (ts), %s (subject)
        args = ["log", f"-n{max_count}", "--format=%x1e%H%x00%an%x00%ae%x00%at%x00%s", "--name-status"]
        if revision:
            args.append(revision)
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

            commits.append(
                {
                    "sha": sha,
                    "author": author,
                    "email": email,
                    "timestamp": ts,
                    "date": date_str,
                    "message": subject,
                    "files": changed_files,
                }
            )

        return commits

    def show(self, commit_sha: str = "HEAD", file_path: Optional[str] = None) -> str:
        """Show commit metadata and patch diff."""
        if not self.is_initialized():
            return "Repository not initialized."

        args = ["show", commit_sha]
        if file_path:
            rel_fp = self._normalize_path(file_path)
            args.extend(["--", rel_fp])

        res = self._run_git(args, check=False)
        return res.stdout if res.returncode == 0 else res.stderr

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
            path: Destination worktree path (defaults to `shared_dir/.worktrees/<branch>`).
            
        Returns:
            Metadata dictionary for the created worktree.
        """
        with self._lock:
            if not self.is_initialized():
                self.auto_init()

            wt_path = Path(path) if path else (self.shared_dir / ".worktrees" / branch_name)
            wt_path.parent.mkdir(parents=True, exist_ok=True)

            res = self._run_git(["worktree", "add", "-b", branch_name, str(wt_path), "HEAD"], check=False)
            if res.returncode != 0:
                err = res.stderr.strip()
                # If branch already exists, try checking out existing branch
                if "already exists" in err.lower():
                    res = self._run_git(["worktree", "add", str(wt_path), branch_name], check=False)
                if res.returncode != 0:
                    raise GitLedgerError(f"Failed to create worktree '{branch_name}': {res.stderr.strip()}")

            return {
                "branch": branch_name,
                "path": str(wt_path),
                "status": "created",
            }

    def worktree_list(self) -> List[Dict[str, Any]]:
        """List active Git worktrees."""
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
        if not self.is_initialized():
            return ""
        return self.get_diff(commit_a="HEAD", commit_b=branch_name)

    def worktree_merge(self, branch_name: str, seat_id: Optional[str] = None) -> Dict[str, Any]:
        """Merge a worktree branch into current HEAD with conflict protection and seat attribution.
        
        Returns:
            Dict containing merge status and conflicted files if collision occurs.
        """
        with self._lock:
            if not self.is_initialized():
                raise GitLedgerError("Repository not initialized.")

            author_seat = seat_id or "Council"
            merge_msg = f"seat[{author_seat}]: merge branch '{branch_name}'"
            env_override = {
                "GIT_AUTHOR_NAME": author_seat,
                "GIT_AUTHOR_EMAIL": f"{author_seat}@council.local",
                "GIT_COMMITTER_NAME": author_seat,
                "GIT_COMMITTER_EMAIL": f"{author_seat}@council.local",
            }

            res = self._run_git(
                [
                    "merge",
                    "--no-ff",
                    "-m", merge_msg,
                    branch_name,
                ],
                check=False,
                extra_env=env_override,
            )

            if res.returncode == 0:
                head_sha = self.get_head_commit()
                return {"status": "merged", "branch": branch_name, "commit_sha": head_sha}

            # Check for conflicts
            status_res = self._run_git(["status", "--porcelain"], check=False)
            conflicted_files = []
            for line in status_res.stdout.splitlines():
                line_s = line.strip()
                if len(line_s) >= 3 and (line_s[0] == "U" or line_s[1] == "U" or line_s[:2] in ("AA", "DD")):
                    conflicted_files.append(line_s[3:].strip())

            # Abort merge cleanly to leave working tree intact
            self._run_git(["merge", "--abort"], check=False)

            return {
                "status": "conflict",
                "branch": branch_name,
                "conflicted_files": conflicted_files,
                "message": "Merge conflict detected; merge was safely aborted.",
            }

    def worktree_remove(self, branch_name_or_path: str, force: bool = False) -> bool:
        """Remove a Git worktree and clean up references."""
        with self._lock:
            if not self.is_initialized():
                return False

            args = ["worktree", "remove"]
            if force:
                args.append("--force")
            args.append(str(branch_name_or_path))

            res = self._run_git(args, check=False)
            if res.returncode != 0:
                # Fallback path cleanup
                wt_p = Path(branch_name_or_path)
                wt_path = wt_p if wt_p.is_absolute() else (self.shared_dir / ".worktrees" / branch_name_or_path)
                if wt_path.exists():
                    shutil.rmtree(wt_path, ignore_errors=True)
                    self._run_git(["worktree", "prune"], check=False)
                    return True
                return False

            self._run_git(["worktree", "prune"], check=False)
            return True

    # -----------------------------------------------------------------
    # Unified Tool Dispatcher: git_inspect (Section 4 Tier 1 Primitives)
    # -----------------------------------------------------------------

    def git_inspect(self, action: str, target: Optional[str] = None, **kwargs) -> Any:
        """Unified dispatch for the Tier 1 `git_inspect(action, target)` tool primitive.
        
        Supported actions:
            - `log`: inspect commit log (target = optional file_path)
            - `diff`: inspect diff (target = optional commit_a or file_path)
            - `blame`: inspect line-by-line authorship (target = file_path)
            - `show`: inspect commit details/patch (target = commit_sha)
            - `status`: inspect working tree status
            - `head`: get current HEAD commit SHA
            - `worktree`: manage worktrees (subaction in create, list, diff, merge, remove)
        """
        action = action.lower().strip()

        if action == "log":
            max_count = int(kwargs.get("max_count", 20))
            return self.log(max_count=max_count, file_path=target)

        elif action == "diff":
            commit_b = kwargs.get("commit_b")
            file_path = kwargs.get("file_path")
            # If target looks like a commit sha / range, treat as commit_a
            if target and (target.startswith("HEAD") or len(target) in (7, 40) or ".." in target):
                if ".." in target:
                    parts = target.split("..", 1)
                    return self.get_diff(commit_a=parts[0], commit_b=parts[1], file_path=file_path)
                return self.get_diff(commit_a=target, commit_b=commit_b, file_path=file_path)
            elif target:
                return self.get_diff(file_path=target)
            return self.get_diff(commit_a=target, commit_b=commit_b, file_path=file_path)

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
            subaction = kwargs.get("subaction", target or "list").lower()
            branch = kwargs.get("branch") or (target if subaction != "list" else None)

            if subaction == "create":
                if not branch:
                    raise GitLedgerError("worktree create requires a branch name.")
                return self.worktree_create(branch_name=branch, path=kwargs.get("path"))
            elif subaction == "list":
                return self.worktree_list()
            elif subaction == "diff":
                if not branch:
                    raise GitLedgerError("worktree diff requires a branch name.")
                return self.worktree_diff(branch_name=branch)
            elif subaction == "merge":
                if not branch:
                    raise GitLedgerError("worktree merge requires a branch name.")
                seat_id = kwargs.get("seat_id")
                return self.worktree_merge(branch_name=branch, seat_id=seat_id)
            elif subaction == "remove":
                if not branch:
                    raise GitLedgerError("worktree remove requires a branch name or path.")
                return self.worktree_remove(branch_name_or_path=branch, force=kwargs.get("force", False))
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
