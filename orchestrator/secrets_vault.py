"""Host-Side Secrets Vault for Sovereign Multi-Seat AI Council.

Stores scoped credentials strictly outside /shared/ and /private/<seat_id>/
at ``workspaces/<session_id>/.auth/secrets.json`` (0600, atomic writes,
symlink-resistant). Raw secret values are NEVER returned to the UI list API,
NEVER logged in audit summaries, and NEVER passed into LLM prompts or sandboxes.
"""

from __future__ import annotations

import base64
import datetime
import json
import os
import re
import tempfile
import threading
import urllib.parse
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse

VALID_SECRET_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
VALID_HTTP_METHODS = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE")
WRITE_HTTP_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
VALID_INJECTIONS = ("header_bearer", "header_custom", "query_param", "basic_x_access_token")
VALID_WRITE_POLICIES = ("approve", "allow")
_VALID_HEADER_NAME_RE = re.compile(r"^[A-Za-z0-9-]+$")
_VALID_PARAM_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def _normalize_domain_pattern(raw: str) -> str:
    d = str(raw or "").strip().lower().rstrip(".")
    # Accept pasted URLs gracefully by extracting hostname
    if "://" in d:
        d = (urlparse(d).hostname or "").strip().lower().rstrip(".")
    if not d or d == "*" or d == "*.*" or "/" in d or " " in d or "\x00" in d:
        raise ValueError(f"Invalid domain allowlist entry '{raw}'. Use an exact host (e.g. api.gumroad.com) or '*.example.com'.")
    if d.startswith("*."):
        base = d[2:]
        if not base or "*" in base or "." not in base:
            raise ValueError(f"Invalid wildcard domain '{raw}'. Use '*.example.com'.")
        return d
    if "*" in d:
        raise ValueError(f"Wildcard only permitted as leading '*.' in '{raw}'.")
    return d


def domain_matches(hostname: str, patterns: Sequence[str]) -> bool:
    """Return True if hostname strictly matches any exact or '*.suffix' allowlist entry."""
    host = str(hostname or "").strip().lower().rstrip(".")
    if not host:
        return False
    for pat in patterns:
        p = str(pat or "").strip().lower().rstrip(".")
        if not p:
            continue
        if p.startswith("*."):
            suffix = p[1:]  # '.example.com'
            if host.endswith(suffix) and len(host) > len(suffix):
                return True
        elif host == p:
            return True
    return False


class SecretsVault:
    """Thread-safe host-side secrets store scoped to one council workspace."""

    def __init__(self, workspace_dir: Path):
        self.workspace_dir = Path(workspace_dir)
        self.auth_dir = self.workspace_dir / ".auth"
        self.vault_path = self.auth_dir / "secrets.json"
        self._lock = threading.RLock()

    def _check_paths_safe(self, create_dir: bool = False) -> Optional[Path]:
        if self.auth_dir.is_symlink():
            raise ValueError("Refusing to access symlinked .auth directory.")
        if create_dir:
            self.auth_dir.mkdir(parents=True, exist_ok=True)
            try:
                os.chmod(self.auth_dir, 0o700)
            except OSError:
                pass
        if self.vault_path.is_symlink():
            raise ValueError("Refusing to access symlinked secrets.json.")
        if not self.vault_path.exists():
            return None
        try:
            self.vault_path.resolve().relative_to(self.workspace_dir.resolve())
        except ValueError:
            raise ValueError("secrets.json escapes workspace directory.")
        return self.vault_path

    def _read_all_unlocked(self) -> Dict[str, Dict[str, Any]]:
        path = self._check_paths_safe(create_dir=False)
        if path is None:
            return {}
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as e:
            raise ValueError(f"Unreadable secrets vault: {e}")
        if not isinstance(data, dict):
            return {}
        secrets = data.get("secrets", data)
        return secrets if isinstance(secrets, dict) else {}

    def _write_all_unlocked(self, secrets: Dict[str, Dict[str, Any]]) -> None:
        self._check_paths_safe(create_dir=True)
        payload = json.dumps({"version": 1, "secrets": secrets}, indent=2, sort_keys=True).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(prefix=".secrets_", dir=str(self.auth_dir))
        try:
            os.chmod(tmp_name, 0o600)
            with os.fdopen(fd, "wb") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, str(self.vault_path))
            os.chmod(self.vault_path, 0o600)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise

    @staticmethod
    def _public_view(entry: Dict[str, Any]) -> Dict[str, Any]:
        """Return safe metadata with zero secret material."""
        raw_val = str(entry.get("value", ""))
        return {
            "name": entry.get("name", ""),
            "description": entry.get("description", ""),
            "allowed_domains": list(entry.get("allowed_domains") or []),
            "allowed_methods": list(entry.get("allowed_methods") or ["GET"]),
            "injection": entry.get("injection", "header_bearer"),
            "header_name": entry.get("header_name"),
            "header_prefix": entry.get("header_prefix", ""),
            "param_name": entry.get("param_name"),
            "write_policy": entry.get("write_policy", "approve"),
            "allowed_seats": list(entry.get("allowed_seats") or []),
            "value_length": len(raw_val),
            "updated_at": entry.get("updated_at"),
        }

    def list_secrets(self) -> List[Dict[str, Any]]:
        """List all configured secrets (metadata only — never values)."""
        with self._lock:
            secrets = self._read_all_unlocked()
            return [self._public_view(secrets[k]) for k in sorted(secrets.keys()) if isinstance(secrets[k], dict)]

    def get_metadata(self, name: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._read_all_unlocked().get(name)
            if not isinstance(entry, dict):
                return None
            return self._public_view(entry)

    def get_raw_value(self, name: str) -> Optional[str]:
        """Internal host-side accessor (e.g., SearchHandler reading BRAVE_API_KEY)."""
        with self._lock:
            entry = self._read_all_unlocked().get(name)
            if not isinstance(entry, dict):
                return None
            val = entry.get("value")
            return str(val) if val else None

    def set_secret(
        self,
        name: str,
        value: str,
        allowed_domains: Sequence[str],
        *,
        allowed_methods: Optional[Sequence[str]] = None,
        injection: str = "header_bearer",
        header_name: Optional[str] = None,
        header_prefix: str = "",
        param_name: Optional[str] = None,
        write_policy: str = "approve",
        allowed_seats: Optional[Sequence[str]] = None,
        description: str = "",
    ) -> Dict[str, Any]:
        clean_name = str(name or "").strip()
        if not VALID_SECRET_NAME_RE.fullmatch(clean_name):
            raise ValueError("Secret name must start with a letter and use only letters, digits, '_' or '-' (max 64 chars).")

        clean_val = str(value if value is not None else "")
        if not clean_val or any(ch in clean_val for ch in ("\r", "\n", "\x00")):
            raise ValueError("Secret value must be non-empty and free of newlines or null bytes.")

        norm_domains: List[str] = []
        for raw_d in (allowed_domains or []):
            nd = _normalize_domain_pattern(raw_d)
            if nd not in norm_domains:
                norm_domains.append(nd)
        if not norm_domains:
            raise ValueError("At least one allowed domain is required (e.g. api.gumroad.com).")

        raw_methods = allowed_methods if allowed_methods is not None else ["GET"]
        norm_methods: List[str] = []
        for m in raw_methods:
            mu = str(m or "").strip().upper()
            if mu not in VALID_HTTP_METHODS:
                raise ValueError(f"Unsupported HTTP method '{m}'.")
            if mu not in norm_methods:
                norm_methods.append(mu)
        if not norm_methods:
            raise ValueError("At least one allowed HTTP method is required.")

        inj = str(injection or "header_bearer").strip().lower()
        if inj not in VALID_INJECTIONS:
            raise ValueError(f"Invalid injection mode '{injection}'.")

        clean_header: Optional[str] = None
        clean_prefix = str(header_prefix or "")
        if any(ch in clean_prefix for ch in ("\r", "\n", "\x00")):
            raise ValueError("header_prefix cannot contain newlines or null bytes.")
        clean_param: Optional[str] = None
        if inj == "header_custom":
            clean_header = str(header_name or "").strip()
            if not clean_header or not _VALID_HEADER_NAME_RE.fullmatch(clean_header):
                raise ValueError("header_custom requires a valid header_name (e.g. X-Subscription-Token).")
        elif inj == "query_param":
            clean_param = str(param_name or "").strip()
            if not clean_param or not _VALID_PARAM_NAME_RE.fullmatch(clean_param):
                raise ValueError("query_param requires a valid param_name (e.g. access_token).")

        wp = str(write_policy or "approve").strip().lower()
        if wp not in VALID_WRITE_POLICIES:
            raise ValueError("write_policy must be 'approve' or 'allow'.")

        norm_seats: List[str] = []
        for s in (allowed_seats or []):
            cs = str(s or "").strip().lstrip("@")
            if cs and cs not in norm_seats:
                norm_seats.append(cs)

        entry = {
            "name": clean_name,
            "value": clean_val,
            "description": str(description or "").strip()[:240],
            "allowed_domains": norm_domains,
            "allowed_methods": norm_methods,
            "injection": inj,
            "header_name": clean_header,
            "header_prefix": clean_prefix,
            "param_name": clean_param,
            "write_policy": wp,
            "allowed_seats": norm_seats,
            "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
        with self._lock:
            secrets = self._read_all_unlocked()
            secrets[clean_name] = entry
            self._write_all_unlocked(secrets)
            return self._public_view(entry)

    def delete_secret(self, name: str) -> bool:
        clean_name = str(name or "").strip()
        with self._lock:
            secrets = self._read_all_unlocked()
            if clean_name not in secrets:
                return False
            del secrets[clean_name]
            self._write_all_unlocked(secrets)
            return True

    def check_access(
        self,
        name: str,
        url: str,
        method: str,
        seat_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[str], Optional[Dict[str, Any]]]:
        """Validate secret existence, domain, HTTP method, and seat scoping."""
        clean_name = str(name or "").strip()
        mu = str(method or "GET").strip().upper()
        host = (urlparse(str(url or "")).hostname or "").strip().lower()

        with self._lock:
            entry = self._read_all_unlocked().get(clean_name)
        if not isinstance(entry, dict):
            return False, f"Secret '{clean_name}' is not configured in the Host Secrets Vault.", None

        allowed_domains = entry.get("allowed_domains") or []
        if not domain_matches(host, allowed_domains):
            return False, f"Secret '{clean_name}' is not permitted for host '{host}' (allowed: {', '.join(allowed_domains)}).", None

        allowed_methods = [str(m).upper() for m in (entry.get("allowed_methods") or ["GET"])]
        if mu not in allowed_methods:
            return False, f"Secret '{clean_name}' does not allow HTTP {mu} (allowed: {', '.join(allowed_methods)}).", None

        allowed_seats = [str(s).lstrip("@") for s in (entry.get("allowed_seats") or []) if s]
        if allowed_seats:
            clean_seat = str(seat_id or "").strip().lstrip("@")
            if clean_seat not in allowed_seats:
                return False, f"Secret '{clean_name}' is restricted to seats: {', '.join(allowed_seats)}.", None

        return True, None, entry

    @staticmethod
    def inject_credentials(
        entry: Dict[str, Any],
        headers: Dict[str, str],
        params: Dict[str, str],
    ) -> Tuple[Dict[str, str], Dict[str, str]]:
        """Inject secret into outgoing headers or query params without mutating caller dicts (case-insensitive override)."""
        out_headers = dict(headers or {})
        out_params = dict(params or {})
        inj = str(entry.get("injection") or "header_bearer").lower()
        val = str(entry.get("value") or "")

        def _set_header_ci(name: str, header_val: str) -> None:
            low = name.lower()
            for existing_k in [k for k in list(out_headers.keys()) if k.lower() == low]:
                out_headers.pop(existing_k, None)
            out_headers[name] = header_val

        if inj == "header_bearer":
            _set_header_ci("Authorization", f"Bearer {val}")
        elif inj == "header_custom":
            hname = str(entry.get("header_name") or "").strip()
            prefix = str(entry.get("header_prefix") or "")
            if hname:
                _set_header_ci(hname, f"{prefix}{val}")
        elif inj == "query_param":
            pname = str(entry.get("param_name") or "").strip()
            if pname:
                out_params[pname] = val
        elif inj == "basic_x_access_token":
            b64 = base64.b64encode(f"x-access-token:{val}".encode("utf-8")).decode("ascii")
            _set_header_ci("Authorization", f"Basic {b64}")
        return out_headers, out_params

    def redact(self, text: str) -> str:
        """Best-effort scrubbing of raw/URL-encoded/basic-encoded vault values from logs/responses."""
        if not text:
            return text
        out = str(text)
        try:
            with self._lock:
                secrets = self._read_all_unlocked()
        except Exception:
            return out
        for entry in secrets.values():
            if not isinstance(entry, dict):
                continue
            val = str(entry.get("value") or "")
            if len(val) < 6:
                continue
            for form in (
                val,
                urllib.parse.quote(val, safe=""),
                base64.b64encode(f"x-access-token:{val}".encode("utf-8")).decode("ascii"),
            ):
                if form and form in out:
                    out = out.replace(form, "[REDACTED]")
        return out
