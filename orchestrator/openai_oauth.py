"""Sovereign Multi-Seat AI Council — OpenAI ChatGPT / Codex OAuth 2.0 (PKCE) Manager.

Enables users to authenticate with their ChatGPT subscription (Plus, Pro, Team, Enterprise)
using the OpenAI Codex public PKCE flow (`auth.openai.com`) and call the Codex Responses
backend (`https://chatgpt.com/backend-api/codex/responses`).

Security & Privacy Guarantees:
- Tokens are stored strictly locally in `workspaces/.auth/openai_oauth.json` (mode 0o600,
  atomic temp-file + `os.replace`, gitignored via `workspaces/`).
- Raw `access_token`, `refresh_token`, and `id_token` values are NEVER returned by
  `status()` or REST API endpoints and NEVER written to logs.
- Supports automatic loopback callback on `http://127.0.0.1:1455/auth/callback` AND a
  manual paste-callback-URL / auth-code completion fallback for headless or remote setups.
- Supports optional import from existing `~/.codex/auth.json` credentials.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import html
import json
import logging
import math
import os
import secrets
import tempfile
import threading
import time
import urllib.parse
import weakref
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import httpx

logger = logging.getLogger("council.openai_oauth")

BASE_DIR = Path(__file__).resolve().parent.parent

# OpenAI Codex / ChatGPT Subscription OAuth 2.0 PKCE constants
OPENAI_OAUTH_ISSUER = "https://auth.openai.com"
OPENAI_OAUTH_AUTHORIZE_URL = f"{OPENAI_OAUTH_ISSUER}/oauth/authorize"
OPENAI_OAUTH_TOKEN_URL = f"{OPENAI_OAUTH_ISSUER}/oauth/token"
OPENAI_OAUTH_DEFAULT_CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
OPENAI_OAUTH_REDIRECT_PORT = 1455
OPENAI_OAUTH_REDIRECT_PATH = "/auth/callback"
OPENAI_OAUTH_REDIRECT_URI = f"http://localhost:{OPENAI_OAUTH_REDIRECT_PORT}{OPENAI_OAUTH_REDIRECT_PATH}"
OPENAI_OAUTH_SCOPES = "openid profile email offline_access"

# Codex Backend API constants
CODEX_RESPONSES_URL = "https://chatgpt.com/backend-api/codex/responses"
CODEX_MODELS_URL = "https://chatgpt.com/backend-api/codex/models"
CODEX_CLIENT_VERSION = "0.99.0"
CODEX_ORIGINATOR = "codex_cli_rs"

TOKEN_REFRESH_MARGIN_SEC = 120.0
PENDING_LOGIN_TTL_SEC = 600.0

CODEX_OAUTH_MODELS_FALLBACK: List[Dict[str, Any]] = [
    {"model_id": "gpt-6.3-astra", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-6.2-sol", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-6.1-sol", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-6-luna", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-5.3-codex", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-5.2-codex", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-5.1-codex", "capabilities": ["completion", "thinking", "tools", "vision"]},
    {"model_id": "gpt-5.1-codex-mini", "capabilities": ["completion", "thinking", "tools"]},
]

_CODEX_MODELS_CACHE: Tuple[float, List[Dict[str, Any]]] = (0.0, [])
_CODEX_MODELS_CACHE_LOCK = threading.Lock()


# ---------------------------------------------------------------------------
# Helpers: Token Path, PKCE, JWT Claims
# ---------------------------------------------------------------------------

def get_oauth_client_id() -> str:
    return (os.environ.get("OPENAI_OAUTH_CLIENT_ID") or OPENAI_OAUTH_DEFAULT_CLIENT_ID).strip()


def get_oauth_token_path() -> Path:
    custom = (os.environ.get("OPENAI_OAUTH_TOKEN_PATH") or "").strip()
    if custom:
        return Path(custom).expanduser()
    return BASE_DIR / "workspaces" / ".auth" / "openai_oauth.json"


def get_codex_auth_path() -> Path:
    codex_home = (os.environ.get("CODEX_HOME") or "").strip()
    if codex_home:
        return Path(codex_home).expanduser() / "auth.json"
    return Path.home() / ".codex" / "auth.json"


def generate_pkce_pair() -> Tuple[str, str]:
    """Generate RFC 7636 PKCE (code_verifier, S256 code_challenge)."""
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def decode_jwt_claims(token: str) -> Dict[str, Any]:
    """Decode JWT payload claims without signature verification (display/routing metadata only)."""
    if not token or not isinstance(token, str):
        return {}
    parts = token.split(".")
    if len(parts) < 2:
        return {}
    payload_b64 = parts[1]
    padding = "=" * (-len(payload_b64) % 4)
    try:
        raw = base64.urlsafe_b64decode((payload_b64 + padding).encode("ascii"))
        parsed = json.loads(raw.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _is_valid_timestamp(val: Any) -> bool:
    """Return True only for finite real numeric timestamps (explicitly excluding bool)."""
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(float(val))


def _format_oauth_http_error(prefix: str, resp: httpx.Response) -> str:
    """Format an OAuth HTTP error using parsed JSON error fields without exposing raw bodies."""
    detail = ""
    try:
        parsed = resp.json()
        if isinstance(parsed, dict):
            err = parsed.get("error")
            err_desc = parsed.get("error_description")
            if isinstance(err, dict):
                err_desc = err_desc or err.get("message")
                err = err.get("code") or err.get("type")
            parts = [str(p).strip() for p in (err, err_desc) if p]
            detail = ": ".join(parts)
    except Exception:
        detail = ""
    if not detail:
        return f"{prefix} (HTTP {resp.status_code})"
    clean = " ".join(detail.split())[:200]
    return f"{prefix} (HTTP {resp.status_code}): {clean}"


def extract_account_metadata(
    access_token: str = "",
    id_token: str = "",
    fallback_account_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Extract ChatGPT account ID, plan type, email, and expiry from OAuth JWTs."""
    id_claims = decode_jwt_claims(id_token)
    acc_claims = decode_jwt_claims(access_token)

    id_auth = id_claims.get("https://api.openai.com/auth") if isinstance(id_claims.get("https://api.openai.com/auth"), dict) else {}
    acc_auth = acc_claims.get("https://api.openai.com/auth") if isinstance(acc_claims.get("https://api.openai.com/auth"), dict) else {}

    account_id = (
        id_auth.get("chatgpt_account_id")
        or acc_auth.get("chatgpt_account_id")
        or id_claims.get("chatgpt_account_id")
        or acc_claims.get("chatgpt_account_id")
        or fallback_account_id
        or None
    )
    plan_type = (
        id_auth.get("chatgpt_plan_type")
        or acc_auth.get("chatgpt_plan_type")
        or None
    )
    email = (
        id_claims.get("email")
        or acc_claims.get("email")
        or None
    )
    exp_val = acc_claims.get("exp") or id_claims.get("exp")
    expires_at: Optional[float] = None
    if _is_valid_timestamp(exp_val) and float(exp_val) > 0:
        expires_at = float(exp_val)

    return {
        "account_id": str(account_id).strip() if account_id else None,
        "plan_type": str(plan_type).strip().lower() if plan_type else None,
        "email": str(email).strip() if email else None,
        "expires_at": expires_at,
    }


def _mask_email(email: Optional[str]) -> Optional[str]:
    if not email or "@" not in email:
        return email
    local, domain = email.split("@", 1)
    if len(local) <= 2:
        masked_local = local[0] + "*"
    else:
        masked_local = local[0] + "*" * min(4, len(local) - 2) + local[-1]
    return f"{masked_local}@{domain}"


def parse_callback_input(callback_url_or_code: str) -> Tuple[str, Optional[str], Optional[str]]:
    """Parse either a full OAuth callback URL or raw authorization code.

    Returns (code, state, error_description).
    """
    raw = (callback_url_or_code or "").strip()
    if not raw:
        raise ValueError("Authorization code or callback URL is required.")

    if raw.startswith(("http://", "https://")) or ("code=" in raw and ("?" in raw or "&" in raw)):
        query_str = urllib.parse.urlparse(raw).query if raw.startswith(("http://", "https://")) else raw.lstrip("?")
        params = urllib.parse.parse_qs(query_str)
        err = (params.get("error") or [None])[0]
        if err:
            desc = (params.get("error_description") or [err])[0]
            return "", (params.get("state") or [None])[0], str(desc)
        code = (params.get("code") or [""])[0].strip()
        state = (params.get("state") or [None])[0]
        if not code:
            raise ValueError("No authorization `code` parameter found in callback URL.")
        return code, state.strip() if isinstance(state, str) else None, None

    if "#" in raw:
        code_part, state_part = raw.split("#", 1)
        return code_part.strip(), state_part.strip() or None, None

    return raw, None, None


def _atomic_write_secret_json(path: Path, payload: Dict[str, Any]) -> None:
    """Atomically write JSON with strict 0o600 owner-only permissions."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, 0o700)
    except OSError:
        pass
    fd, tmp_name = tempfile.mkstemp(prefix=".openai_oauth_", suffix=".tmp", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except Exception:
        try:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
        except OSError:
            pass
        raise


def build_authorize_url(
    *,
    code_challenge: str,
    state: str,
    client_id: Optional[str] = None,
    redirect_uri: str = OPENAI_OAUTH_REDIRECT_URI,
) -> str:
    """Build the OpenAI Codex PKCE OAuth authorization URL."""
    params = {
        "response_type": "code",
        "client_id": client_id or get_oauth_client_id(),
        "redirect_uri": redirect_uri,
        "scope": OPENAI_OAUTH_SCOPES,
        "code_challenge": code_challenge,
        "code_challenge_method": "S256",
        "id_token_add_organizations": "true",
        "codex_cli_simplified_flow": "true",
        "state": state,
        "originator": CODEX_ORIGINATOR,
    }
    return f"{OPENAI_OAUTH_AUTHORIZE_URL}?{urllib.parse.urlencode(params)}"


def clear_codex_models_cache() -> None:
    global _CODEX_MODELS_CACHE
    with _CODEX_MODELS_CACHE_LOCK:
        _CODEX_MODELS_CACHE = (0.0, [])


@dataclass
class PendingOAuthLogin:
    state: str
    code_verifier: str
    redirect_uri: str
    auth_url: str
    created_at: float
    callback_server_active: bool = False


class _ReusableCallbackServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


# ---------------------------------------------------------------------------
# OAuth Manager
# ---------------------------------------------------------------------------

class OpenAIOAuthManager:
    """Thread-safe / async-safe manager for OpenAI ChatGPT Subscription OAuth tokens."""

    def __init__(
        self,
        token_path: Optional[Path] = None,
        client_id: Optional[str] = None,
        http_client_factory: Optional[Callable[[], httpx.AsyncClient]] = None,
    ):
        self._token_path_override = Path(token_path) if token_path is not None else None
        self._client_id_override = client_id
        self._http_client_factory = http_client_factory
        self._lock = threading.RLock()
        self._refresh_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = weakref.WeakKeyDictionary()
        self._refresh_thread_lock = threading.Lock()
        self._pending: Optional[PendingOAuthLogin] = None
        self._callback_server: Optional[_ReusableCallbackServer] = None
        self._callback_thread: Optional[threading.Thread] = None
        self._last_error: Optional[str] = None

    @property
    def token_path(self) -> Path:
        return self._token_path_override or get_oauth_token_path()

    @property
    def client_id(self) -> str:
        return self._client_id_override or get_oauth_client_id()

    def _get_async_refresh_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        with self._lock:
            lock = self._refresh_locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                self._refresh_locks[loop] = lock
            return lock

    async def _acquire_refresh_thread_lock(self) -> None:
        """Acquire cross-loop/cross-thread refresh lock without blocking loop or leaking on cancel."""
        while not self._refresh_thread_lock.acquire(blocking=False):
            await asyncio.sleep(0.01)

    def _load_credentials(self) -> Optional[Dict[str, Any]]:
        path = self.token_path
        if not path.is_file():
            return None
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or not data.get("access_token"):
                return None
            return data
        except Exception as exc:
            logger.warning("Failed to read OpenAI OAuth token file: %s", exc)
            return None

    def _save_credentials(self, creds: Dict[str, Any]) -> None:
        _atomic_write_secret_json(self.token_path, creds)
        clear_codex_models_cache()

    def is_connected(self) -> bool:
        creds = self._load_credentials()
        if not creds:
            return False
        if creds.get("refresh_token"):
            return True
        expires_at = creds.get("expires_at")
        if expires_at is None:
            return True
        if not _is_valid_timestamp(expires_at):
            return False
        return float(expires_at) > time.time()

    def _stop_callback_server(self) -> None:
        with self._lock:
            srv = self._callback_server
            self._callback_server = None
            self._callback_thread = None
        if srv is not None:
            try:
                srv.shutdown()
            except Exception:
                pass
            try:
                srv.server_close()
            except Exception:
                pass

    def _start_callback_server(self, expected_state: str) -> bool:
        self._stop_callback_server()
        manager = self

        class _CallbackHandler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlparse(self.path)
                if parsed.path != OPENAI_OAUTH_REDIRECT_PATH:
                    self.send_response(404)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.end_headers()
                    self.wfile.write(b"Not found.")
                    return

                params = urllib.parse.parse_qs(parsed.query)
                err = (params.get("error") or [None])[0]
                code = (params.get("code") or [""])[0].strip()
                got_state = (params.get("state") or [""])[0].strip()

                if err:
                    desc = " ".join(str((params.get("error_description") or [err])[0]).split())[:200]
                    manager._record_error(f"OpenAI OAuth declined: {desc}")
                    self._render_html(400, "Sign-In Cancelled", desc, ok=False)
                    return

                if not code or not secrets.compare_digest(got_state, expected_state):
                    manager._record_error("OAuth callback state mismatch or missing authorization code.")
                    self._render_html(400, "Verification Failed", "State mismatch or missing code. Please retry sign-in from Sovereign Council.", ok=False)
                    return

                try:
                    manager.complete_login_sync(code=code, state=got_state)
                    self._render_html(
                        200,
                        "ChatGPT Connected",
                        "Sovereign Council is now connected to your OpenAI subscription. You can close this tab.",
                        ok=True,
                    )
                except Exception as exc:
                    manager._record_error(str(exc))
                    self._render_html(500, "Connection Error", str(exc), ok=False)
                finally:
                    threading.Thread(target=manager._stop_callback_server, daemon=True).start()

            def _render_html(self, status_code: int, title: str, message: str, ok: bool) -> None:
                accent = "#30d158" if ok else "#ff453a"
                safe_title = html.escape(title)
                safe_msg = html.escape(message)
                body = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>{safe_title}</title>
<style>
  body {{ margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center;
         background:#0f1115; color:#f5f5f7; font-family:-apple-system,BlinkMacSystemFont,sans-serif; }}
  .card {{ max-width:440px; padding:32px; border-radius:16px; background:#181b22;
           border:1px solid rgba(255,255,255,0.1); text-align:center; box-shadow:0 20px 60px rgba(0,0,0,0.5); }}
  .dot {{ width:12px; height:12px; border-radius:50%; background:{accent}; display:inline-block; margin-bottom:12px; }}
  h1 {{ font-size:20px; margin:0 0 10px; font-weight:600; }}
  p {{ font-size:14px; line-height:1.5; color:#a1a1aa; margin:0; }}
</style></head>
<body><div class="card"><div class="dot"></div><h1>{safe_title}</h1><p>{safe_msg}</p></div>
<script>{'setTimeout(() => window.close(), 1800);' if ok else ''}</script></body></html>"""
                raw = body.encode("utf-8")
                self.send_response(status_code)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        try:
            server = _ReusableCallbackServer(("127.0.0.1", OPENAI_OAUTH_REDIRECT_PORT), _CallbackHandler)
        except OSError as exc:
            logger.info(
                "Could not bind OpenAI OAuth callback listener on 127.0.0.1:%d (%s); manual paste flow enabled.",
                OPENAI_OAUTH_REDIRECT_PORT,
                exc,
            )
            return False

        thread = threading.Thread(target=server.serve_forever, name="openai-oauth-callback", daemon=True)
        thread.start()
        with self._lock:
            self._callback_server = server
            self._callback_thread = thread
        return True

    def _record_error(self, msg: str) -> None:
        with self._lock:
            self._last_error = msg

    def start_login(self, start_callback_listener: bool = True) -> Dict[str, Any]:
        """Begin a new OAuth 2.0 PKCE login session."""
        verifier, challenge = generate_pkce_pair()
        state = secrets.token_urlsafe(32)
        auth_url = build_authorize_url(
            code_challenge=challenge,
            state=state,
            client_id=self.client_id,
            redirect_uri=OPENAI_OAUTH_REDIRECT_URI,
        )
        listener_ok = self._start_callback_server(state) if start_callback_listener else False
        pending = PendingOAuthLogin(
            state=state,
            code_verifier=verifier,
            redirect_uri=OPENAI_OAUTH_REDIRECT_URI,
            auth_url=auth_url,
            created_at=time.time(),
            callback_server_active=listener_ok,
        )
        with self._lock:
            self._pending = pending
            self._last_error = None
        return {
            "status": "pending",
            "auth_url": auth_url,
            "redirect_uri": OPENAI_OAUTH_REDIRECT_URI,
            "state": state,
            "callback_server_active": listener_ok,
            "expires_in_sec": int(PENDING_LOGIN_TTL_SEC),
        }

    def _build_credentials_from_token_response(
        self,
        data: Dict[str, Any],
        *,
        existing_refresh_token: Optional[str] = None,
        source: str = "oauth_pkce",
    ) -> Dict[str, Any]:
        access_token = str(data.get("access_token") or "").strip()
        if not access_token:
            raise RuntimeError("OpenAI token endpoint response did not include an access_token.")
        refresh_token = str(data.get("refresh_token") or existing_refresh_token or "").strip() or None
        id_token = str(data.get("id_token") or "").strip() or None

        meta = extract_account_metadata(access_token=access_token, id_token=id_token or "")
        expires_at = meta["expires_at"]
        expires_in = data.get("expires_in")
        if expires_in is not None:
            try:
                expires_at = time.time() + max(0.0, float(expires_in))
            except (TypeError, ValueError):
                pass

        return {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "id_token": id_token,
            "account_id": meta["account_id"],
            "plan_type": meta["plan_type"],
            "email": meta["email"],
            "expires_at": expires_at,
            "updated_at": time.time(),
            "source": source,
        }

    def _exchange_code_payload(self, code: str, pending: PendingOAuthLogin) -> Dict[str, str]:
        return {
            "grant_type": "authorization_code",
            "client_id": self.client_id,
            "code": code,
            "code_verifier": pending.code_verifier,
            "redirect_uri": pending.redirect_uri,
        }

    def _get_valid_pending(
        self,
        state: Optional[str] = None,
        *,
        require_state: bool = True,
        consume: bool = False,
    ) -> PendingOAuthLogin:
        expired = False
        with self._lock:
            pending = self._pending
            if pending is None:
                raise ValueError("No pending OpenAI OAuth login. Click 'Sign in with ChatGPT' first.")
            if (time.time() - pending.created_at) > PENDING_LOGIN_TTL_SEC:
                self._pending = None
                expired = True
            else:
                clean_state = (state or "").strip()
                if require_state:
                    if not clean_state:
                        raise ValueError(
                            "Missing OAuth state parameter. Paste the full callback URL containing `state` "
                            "(or provide `state` explicitly)."
                        )
                    if not secrets.compare_digest(clean_state, pending.state):
                        raise ValueError("OAuth state mismatch. Please start a fresh sign-in session.")
                elif clean_state and not secrets.compare_digest(clean_state, pending.state):
                    raise ValueError("OAuth state mismatch. Please start a fresh sign-in session.")
                if consume:
                    self._pending = None
                return pending
        if expired:
            self._stop_callback_server()
        raise ValueError("Pending OpenAI OAuth login expired. Please start sign-in again.")

    def complete_login_sync(
        self,
        code: str,
        state: Optional[str] = None,
        *,
        allow_missing_state: bool = False,
    ) -> Dict[str, Any]:
        """Exchange authorization code synchronously (used by loopback callback thread)."""
        pending = self._get_valid_pending(
            state=state,
            require_state=not allow_missing_state,
            consume=True,
        )
        payload = self._exchange_code_payload(code, pending)
        with httpx.Client(timeout=20.0) as client:
            resp = client.post(
                OPENAI_OAUTH_TOKEN_URL,
                data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            )
            if resp.status_code != 200:
                raise RuntimeError(_format_oauth_http_error("OpenAI token exchange failed", resp))
            data = resp.json()

        creds = self._build_credentials_from_token_response(data, source="oauth_pkce")
        self._save_credentials(creds)
        with self._lock:
            self._last_error = None
        return self.status()

    async def complete_login(
        self,
        callback_url_or_code: str,
        expected_state: Optional[str] = None,
        *,
        allow_missing_state: bool = False,
    ) -> Dict[str, Any]:
        """Exchange code parsed from a callback URL or raw code asynchronously."""
        code, parsed_state, err_desc = parse_callback_input(callback_url_or_code)
        if err_desc:
            safe_err = " ".join(str(err_desc).split())[:200]
            self._record_error(safe_err)
            raise ValueError(f"OpenAI OAuth error: {safe_err}")

        if parsed_state and expected_state and not secrets.compare_digest(parsed_state.strip(), expected_state.strip()):
            raise ValueError("OAuth state mismatch. Please start a fresh sign-in session.")
        state_to_check = parsed_state or expected_state
        pending = self._get_valid_pending(
            state=state_to_check,
            require_state=not allow_missing_state,
            consume=True,
        )
        payload = self._exchange_code_payload(code, pending)

        async def _post(client: httpx.AsyncClient) -> Dict[str, Any]:
            resp = await client.post(
                OPENAI_OAUTH_TOKEN_URL,
                data=payload,
                headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            )
            if resp.status_code != 200:
                raise RuntimeError(_format_oauth_http_error("OpenAI token exchange failed", resp))
            return resp.json()

        if self._http_client_factory:
            async with self._http_client_factory() as client:
                data = await _post(client)
        else:
            async with httpx.AsyncClient(timeout=20.0) as client:
                data = await _post(client)

        creds = self._build_credentials_from_token_response(data, source="oauth_pkce")
        self._save_credentials(creds)
        self._stop_callback_server()
        with self._lock:
            self._last_error = None
        return self.status()

    def import_codex_auth(self, path: Optional[Path] = None) -> Dict[str, Any]:
        """Import credentials from an existing Codex CLI `auth.json` file."""
        src = Path(path).expanduser() if path else get_codex_auth_path()
        if not src.is_file():
            raise FileNotFoundError(f"Codex auth file not found at {src}")
        raw = json.loads(src.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("Invalid Codex auth.json format.")

        tokens_obj = raw.get("tokens") if isinstance(raw.get("tokens"), dict) else raw
        access_token = str(tokens_obj.get("access_token") or "").strip()
        if not access_token:
            raise ValueError("No access_token found in Codex auth.json (API-key-only file cannot be imported as OAuth).")
        refresh_token = str(tokens_obj.get("refresh_token") or "").strip() or None
        id_token = str(tokens_obj.get("id_token") or "").strip() or None
        fallback_acc = tokens_obj.get("account_id") or raw.get("account_id")

        meta = extract_account_metadata(
            access_token=access_token,
            id_token=id_token or "",
            fallback_account_id=str(fallback_acc) if fallback_acc else None,
        )
        creds = {
            "access_token": access_token,
            "refresh_token": refresh_token,
            "id_token": id_token,
            "account_id": meta["account_id"],
            "plan_type": meta["plan_type"],
            "email": meta["email"],
            "expires_at": meta["expires_at"],
            "updated_at": time.time(),
            "source": "codex_import",
        }
        self._save_credentials(creds)
        with self._lock:
            self._last_error = None
        return self.status()

    async def refresh_tokens(
        self,
        client: Optional[httpx.AsyncClient] = None,
        *,
        force: bool = True,
        expected_access_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Refresh the stored OAuth access token using `refresh_token`."""
        async with self._get_async_refresh_lock():
            await self._acquire_refresh_thread_lock()
            try:
                creds = self._load_credentials()
                if not creds:
                    raise RuntimeError("OpenAI OAuth is not connected. Sign in with ChatGPT first.")

                # Double-check inside both locks so concurrent parallel calls share one rotation
                if expected_access_token is not None and str(creds.get("access_token") or "") != expected_access_token:
                    return creds
                if not force:
                    expires_at = creds.get("expires_at")
                    if _is_valid_timestamp(expires_at) and (float(expires_at) - time.time()) > TOKEN_REFRESH_MARGIN_SEC:
                        return creds

                refresh_token = str(creds.get("refresh_token") or "").strip()
                if not refresh_token:
                    raise RuntimeError("Stored OpenAI OAuth credentials have no refresh_token; please sign in again.")

                payload = {
                    "grant_type": "refresh_token",
                    "client_id": self.client_id,
                    "refresh_token": refresh_token,
                }

                async def _do_post(http_client: httpx.AsyncClient) -> Dict[str, Any]:
                    resp = await http_client.post(
                        OPENAI_OAUTH_TOKEN_URL,
                        data=payload,
                        headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
                    )
                    if resp.status_code != 200:
                        raise RuntimeError(_format_oauth_http_error("OpenAI OAuth token refresh failed", resp))
                    return resp.json()

                if client is not None:
                    data = await _do_post(client)
                elif self._http_client_factory:
                    async with self._http_client_factory() as temp_client:
                        data = await _do_post(temp_client)
                else:
                    async with httpx.AsyncClient(timeout=20.0) as temp_client:
                        data = await _do_post(temp_client)

                new_creds = self._build_credentials_from_token_response(
                    data,
                    existing_refresh_token=refresh_token,
                    source=str(creds.get("source") or "oauth_pkce"),
                )
                if not new_creds.get("account_id") and creds.get("account_id"):
                    new_creds["account_id"] = creds["account_id"]
                if not new_creds.get("plan_type") and creds.get("plan_type"):
                    new_creds["plan_type"] = creds["plan_type"]
                if not new_creds.get("email") and creds.get("email"):
                    new_creds["email"] = creds["email"]
                if not new_creds.get("id_token") and creds.get("id_token"):
                    new_creds["id_token"] = creds["id_token"]

                self._save_credentials(new_creds)
                with self._lock:
                    self._last_error = None
                return new_creds
            finally:
                self._refresh_thread_lock.release()

    async def get_valid_access_token(
        self,
        *,
        force_refresh: bool = False,
        client: Optional[httpx.AsyncClient] = None,
    ) -> Tuple[str, Optional[str]]:
        """Return `(access_token, account_id)`, auto-refreshing if expiring or forced."""
        creds = self._load_credentials()
        if not creds:
            raise RuntimeError(
                "OpenAI OAuth is not connected. Open the Coordinator drawer and click 'OpenAI OAuth' to sign in with ChatGPT."
            )

        expires_at = creds.get("expires_at")
        needs_refresh = force_refresh or (
            _is_valid_timestamp(expires_at)
            and (float(expires_at) - time.time()) <= TOKEN_REFRESH_MARGIN_SEC
        )
        if needs_refresh and creds.get("refresh_token"):
            creds = await self.refresh_tokens(
                client=client,
                force=force_refresh,
                expected_access_token=str(creds.get("access_token") or "") if force_refresh else None,
            )
        elif needs_refresh and not creds.get("refresh_token"):
            if _is_valid_timestamp(expires_at) and float(expires_at) <= time.time():
                raise RuntimeError("OpenAI OAuth access token expired and no refresh_token is available. Please sign in again.")

        return str(creds["access_token"]), str(creds["account_id"]) if creds.get("account_id") else None

    def disconnect(self) -> Dict[str, Any]:
        """Stop any pending login server and remove local OAuth token storage."""
        self._stop_callback_server()
        with self._lock:
            self._pending = None
            self._last_error = None
        path = self.token_path
        if path.exists():
            try:
                path.unlink()
            except OSError as exc:
                logger.warning("Failed to remove OpenAI OAuth token file: %s", exc)
        clear_codex_models_cache()
        return self.status()

    def status(self) -> Dict[str, Any]:
        """Return secret-free public connection status for API/UI."""
        creds = self._load_credentials()
        now = time.time()
        with self._lock:
            pending = self._pending
            if pending and (now - pending.created_at) > PENDING_LOGIN_TTL_SEC:
                pending = None
                self._pending = None
            callback_active = self._callback_server is not None
            last_error = self._last_error

        codex_path = get_codex_auth_path()
        codex_detected = False
        if codex_path.is_file():
            try:
                raw_codex = json.loads(codex_path.read_text(encoding="utf-8"))
                toks = raw_codex.get("tokens") if isinstance(raw_codex.get("tokens"), dict) else raw_codex
                codex_detected = bool(isinstance(toks, dict) and toks.get("access_token"))
            except Exception:
                codex_detected = False

        if not creds:
            return {
                "connected": False,
                "account_id": None,
                "email": None,
                "plan_type": None,
                "expires_at": None,
                "expires_in_sec": None,
                "is_expired": False,
                "has_refresh_token": False,
                "source": None,
                "codex_auth_detected": codex_detected,
                "pending_login": pending is not None,
                "callback_server_active": callback_active,
                "redirect_uri": OPENAI_OAUTH_REDIRECT_URI,
                "last_error": last_error,
            }

        expires_at = creds.get("expires_at")
        expires_in_sec: Optional[int] = None
        is_expired = False
        if _is_valid_timestamp(expires_at):
            diff = int(float(expires_at) - now)
            expires_in_sec = max(0, diff)
            is_expired = diff <= 0
        elif expires_at is not None:
            is_expired = True

        connected = bool(creds.get("refresh_token")) or not is_expired
        return {
            "connected": connected,
            "account_id": creds.get("account_id"),
            "email": _mask_email(creds.get("email")),
            "plan_type": creds.get("plan_type"),
            "expires_at": expires_at,
            "expires_in_sec": expires_in_sec,
            "is_expired": is_expired,
            "has_refresh_token": bool(creds.get("refresh_token")),
            "source": creds.get("source"),
            "codex_auth_detected": codex_detected,
            "pending_login": pending is not None,
            "callback_server_active": callback_active,
            "redirect_uri": OPENAI_OAUTH_REDIRECT_URI,
            "last_error": last_error,
        }


# Singleton manager used by providers, coordinator, and FastAPI endpoints
_GLOBAL_MANAGER: Optional[OpenAIOAuthManager] = None
_GLOBAL_MANAGER_LOCK = threading.Lock()


def get_openai_oauth_manager() -> OpenAIOAuthManager:
    global _GLOBAL_MANAGER
    with _GLOBAL_MANAGER_LOCK:
        if _GLOBAL_MANAGER is None:
            _GLOBAL_MANAGER = OpenAIOAuthManager()
        return _GLOBAL_MANAGER


def is_openai_oauth_configured() -> bool:
    """Quick check whether OpenAI subscription OAuth credentials are connected."""
    return get_openai_oauth_manager().is_connected()


def _parse_codex_models_payload(payload: Any) -> List[Dict[str, Any]]:
    """Normalize `GET /backend-api/codex/models` response into Council model descriptors."""
    items: List[Any] = []
    if isinstance(payload, dict):
        items = payload.get("models") or payload.get("data") or []
    elif isinstance(payload, list):
        items = payload

    out: List[Dict[str, Any]] = []
    seen = set()
    for entry in items:
        if isinstance(entry, str):
            mid = entry.strip()
            caps = ["completion", "thinking", "tools"]
        elif isinstance(entry, dict):
            mid = str(entry.get("slug") or entry.get("id") or entry.get("model_id") or "").strip()
            if entry.get("visibility") == "hide":
                continue
            caps = ["completion", "thinking", "tools"]
            if entry.get("supports_image_detail_original") or entry.get("input_modalities"):
                modalities = entry.get("input_modalities") or []
                if not modalities or "image" in modalities:
                    caps.append("vision")
            elif any(tok in mid for tok in ("gpt-5", "gpt-6", "astra", "sol", "luna", "codex")):
                caps.append("vision")
        else:
            continue
        if not mid or mid in seen:
            continue
        seen.add(mid)
        out.append({"model_id": mid, "capabilities": caps})
    return out


async def fetch_codex_models_async(
    force_refresh: bool = False,
    client: Optional[httpx.AsyncClient] = None,
) -> List[Dict[str, Any]]:
    """Fetch live available models from the user's ChatGPT Codex subscription (60s cache)."""
    global _CODEX_MODELS_CACHE
    mgr = get_openai_oauth_manager()
    if not mgr.is_connected():
        return []

    now = time.monotonic()
    with _CODEX_MODELS_CACHE_LOCK:
        cached_at, cached_models = _CODEX_MODELS_CACHE
        if not force_refresh and cached_models and (now - cached_at) < 60.0:
            return [dict(m) for m in cached_models]

    try:
        access_token, account_id = await mgr.get_valid_access_token(client=client)
        headers = {
            "Authorization": f"Bearer {access_token}",
            "originator": CODEX_ORIGINATOR,
            "OpenAI-Beta": "responses=experimental",
            "Accept": "application/json",
        }
        if account_id:
            headers["ChatGPT-Account-ID"] = account_id

        url = f"{CODEX_MODELS_URL}?client_version={CODEX_CLIENT_VERSION}"
        if client is not None:
            resp = await client.get(url, headers=headers, timeout=10.0)
        else:
            async with httpx.AsyncClient(timeout=10.0) as tmp_client:
                resp = await tmp_client.get(url, headers=headers)

        if resp.status_code == 200:
            parsed = _parse_codex_models_payload(resp.json())
            if parsed:
                with _CODEX_MODELS_CACHE_LOCK:
                    _CODEX_MODELS_CACHE = (time.monotonic(), parsed)
                return [dict(m) for m in parsed]
        else:
            logger.debug("Codex /models returned HTTP %s; using fallback catalog.", resp.status_code)
    except Exception as exc:
        logger.debug("Codex /models discovery failed; using fallback catalog: %s", exc)

    return [dict(m) for m in CODEX_OAUTH_MODELS_FALLBACK]
