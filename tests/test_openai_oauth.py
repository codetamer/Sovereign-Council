"""Comprehensive offline tests for OpenAI ChatGPT / Codex Subscription OAuth integration."""

from __future__ import annotations

import base64
import json
import os
import stat
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List

import httpx
import pytest

from orchestrator.openai_oauth import (
    OPENAI_OAUTH_DEFAULT_CLIENT_ID,
    OPENAI_OAUTH_REDIRECT_URI,
    OpenAIOAuthManager,
    _parse_codex_models_payload,
    build_authorize_url,
    decode_jwt_claims,
    extract_account_metadata,
    generate_pkce_pair,
    parse_callback_input,
)
from orchestrator.providers import (
    OpenAICodexOAuthAdapter,
    _convert_messages_to_responses_input,
    _convert_tools_to_responses_api,
    get_configured_providers,
    get_provider_adapter,
    parse_codex_sse_lines,
)


def _make_fake_jwt(payload: Dict[str, Any]) -> str:
    hdr = base64.urlsafe_b64encode(json.dumps({"alg": "RS256", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    sig = base64.urlsafe_b64encode(b"fake-sig").rstrip(b"=").decode()
    return f"{hdr}.{body}.{sig}"


def test_pkce_and_authorize_url():
    verifier, challenge = generate_pkce_pair()
    assert len(verifier) >= 43
    assert challenge != verifier
    assert "=" not in challenge

    url = build_authorize_url(code_challenge=challenge, state="state_123")
    assert url.startswith("https://auth.openai.com/oauth/authorize?")
    assert f"client_id={OPENAI_OAUTH_DEFAULT_CLIENT_ID}" in url
    assert "code_challenge_method=S256" in url
    assert f"code_challenge={challenge}" in url
    assert "codex_cli_simplified_flow=true" in url
    assert "state=state_123" in url
    assert "originator=codex_cli_rs" in url


def test_jwt_claims_and_callback_parsing():
    jwt_tok = _make_fake_jwt({
        "email": "alice.smith@example.com",
        "exp": int(time.time()) + 3600,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": "acct_987654321",
            "chatgpt_plan_type": "plus",
        },
    })
    claims = decode_jwt_claims(jwt_tok)
    assert claims["email"] == "alice.smith@example.com"
    meta = extract_account_metadata(access_token=jwt_tok)
    assert meta["account_id"] == "acct_987654321"
    assert meta["plan_type"] == "plus"
    assert meta["email"] == "alice.smith@example.com"
    assert meta["expires_at"] is not None

    code, st, err = parse_callback_input(f"{OPENAI_OAUTH_REDIRECT_URI}?code=abc_xyz&state=st_1")
    assert (code, st, err) == ("abc_xyz", "st_1", None)

    code2, st2, err2 = parse_callback_input("raw_code_only")
    assert (code2, st2, err2) == ("raw_code_only", None, None)

    _, _, err3 = parse_callback_input(f"{OPENAI_OAUTH_REDIRECT_URI}?error=access_denied&error_description=User+cancelled")
    assert err3 == "User cancelled"


@pytest.mark.anyio
async def test_oauth_manager_full_lifecycle_security_and_refresh():
    with tempfile.TemporaryDirectory() as tmp:
        tok_path = Path(tmp) / "auth" / "openai_oauth.json"
        seen_requests: List[Dict[str, Any]] = []

        exp_soon = int(time.time()) + 30
        exp_later = int(time.time()) + 7200
        jwt_1 = _make_fake_jwt({
            "email": "builder@example.com",
            "exp": exp_soon,
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct_live_1", "chatgpt_plan_type": "pro"},
        })
        jwt_2 = _make_fake_jwt({
            "email": "builder@example.com",
            "exp": exp_later,
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct_live_1", "chatgpt_plan_type": "pro"},
        })

        def _handler(request: httpx.Request) -> httpx.Response:
            body_text = request.content.decode("utf-8")
            seen_requests.append({"url": str(request.url), "body": body_text})
            if "grant_type=authorization_code" in body_text:
                return httpx.Response(200, json={
                    "access_token": jwt_1,
                    "refresh_token": "rt_secret_1",
                    "id_token": jwt_1,
                    "expires_in": 30,
                })
            if "grant_type=refresh_token" in body_text:
                # Simulate omitting refresh_token on refresh (must preserve existing rt_secret_1)
                return httpx.Response(200, json={
                    "access_token": jwt_2,
                    "expires_in": 7200,
                })
            return httpx.Response(400, json={"error": "unexpected"})

        transport = httpx.MockTransport(_handler)
        mgr = OpenAIOAuthManager(
            token_path=tok_path,
            http_client_factory=lambda: httpx.AsyncClient(transport=transport),
        )

        # Start login without binding real port 1455 in CI/parallel tests
        started = mgr.start_login(start_callback_listener=False)
        assert started["status"] == "pending"
        assert started["auth_url"].startswith("https://auth.openai.com/oauth/authorize?")

        # Wrong state must fail
        with pytest.raises(ValueError, match="state mismatch"):
            await mgr.complete_login(f"{OPENAI_OAUTH_REDIRECT_URI}?code=c1&state=wrong_state")

        # Valid completion stores file atomically with 0o600 and never leaks raw tokens in status()
        st = await mgr.complete_login(f"{OPENAI_OAUTH_REDIRECT_URI}?code=c1&state={started['state']}")
        assert st["connected"] is True
        assert st["account_id"] == "acct_live_1"
        assert st["plan_type"] == "pro"
        assert st["email"] != "builder@example.com"  # masked
        assert "rt_secret_1" not in json.dumps(st)
        assert jwt_1 not in json.dumps(st)
        assert stat.S_IMODE(tok_path.stat().st_mode) == 0o600

        # Auto-refresh triggers because expires_in was 30s (< 120s margin)
        acc, acct_id = await mgr.get_valid_access_token()
        assert acc == jwt_2
        assert acct_id == "acct_live_1"
        stored_after = json.loads(tok_path.read_text(encoding="utf-8"))
        assert stored_after["refresh_token"] == "rt_secret_1"

        # Disconnect deletes token cleanly
        st_after = mgr.disconnect()
        assert st_after["connected"] is False
        assert not tok_path.exists()


def test_import_codex_auth_nested_and_flat():
    with tempfile.TemporaryDirectory() as tmp:
        tok_path = Path(tmp) / "oauth.json"
        codex_nested = Path(tmp) / "codex_nested.json"
        jwt_tok = _make_fake_jwt({
            "email": "codex@example.com",
            "exp": int(time.time()) + 3600,
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct_codex", "chatgpt_plan_type": "team"},
        })
        codex_nested.write_text(json.dumps({
            "OPENAI_API_KEY": None,
            "tokens": {
                "access_token": jwt_tok,
                "refresh_token": "rt_codex",
                "id_token": jwt_tok,
                "account_id": "acct_codex",
            },
        }), encoding="utf-8")

        mgr = OpenAIOAuthManager(token_path=tok_path)
        st = mgr.import_codex_auth(codex_nested)
        assert st["connected"] is True
        assert st["source"] == "codex_import"
        assert st["account_id"] == "acct_codex"
        assert st["plan_type"] == "team"

        codex_bad = Path(tmp) / "api_key_only.json"
        codex_bad.write_text(json.dumps({"OPENAI_API_KEY": "sk-test"}), encoding="utf-8")
        with pytest.raises(ValueError, match="No access_token"):
            mgr.import_codex_auth(codex_bad)


def test_responses_translation_and_sse_parser():
    tools = _convert_tools_to_responses_api([
        {
            "type": "function",
            "function": {
                "name": "post_board",
                "description": "Post a message.",
                "parameters": {"type": "object", "properties": {"message": {"type": "string"}}},
            },
        }
    ])
    assert tools == [{
        "type": "function",
        "name": "post_board",
        "description": "Post a message.",
        "parameters": {"type": "object", "properties": {"message": {"type": "string"}}},
        "strict": False,
    }]

    inp = _convert_messages_to_responses_input([
        {"role": "system", "content": "Extra rule"},
        {"role": "user", "content": [
            {"type": "text", "text": "Inspect this"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA", "detail": "high"}},
        ]},
        {"role": "assistant", "content": "Checking.", "tool_calls": [
            {"id": "call_1", "type": "function", "function": {"name": "read_file", "arguments": '{"path":"a.py"}'}},
        ]},
        {"role": "tool", "tool_call_id": "call_1", "content": "print(1)"},
        {"role": "tool", "tool_call_id": "orphan_9", "content": "stale"},
    ])
    assert inp[0]["role"] == "developer"
    assert inp[1]["content"][1]["type"] == "input_image"
    assert inp[1]["content"][1]["detail"] == "high"
    assert inp[3]["type"] == "function_call" and inp[3]["call_id"] == "call_1"
    assert inp[4]["type"] == "function_call_output" and inp[4]["call_id"] == "call_1"
    assert inp[5]["role"] == "user"  # orphan tool output converted safely

    sse_lines = [
        "event: response.reasoning_summary_text.delta",
        'data: {"type":"response.reasoning_summary_text.delta","delta":"Step A. "}',
        "",
        "event: response.output_text.delta",
        'data: {"type":"response.output_text.delta","delta":"Hello "}',
        "",
        "event: response.output_text.delta",
        'data: {"type":"response.output_text.delta","delta":"council!"}',
        "",
        "event: response.output_item.done",
        'data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","call_id":"call_42","name":"post_board","arguments":"{\\"message\\":\\"Ready\\"}"}}',
        "",
        "event: response.completed",
        'data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":1200,"output_tokens":85,"input_tokens_details":{"cached_tokens":600}}}}',
        "",
    ]
    parsed = parse_codex_sse_lines(sse_lines)
    assert parsed.content == "Hello council!"
    assert parsed.thought == "Step A."
    assert len(parsed.tool_calls) == 1
    assert parsed.tool_calls[0].id == "call_42"
    assert parsed.tool_calls[0].name == "post_board"
    assert parsed.tool_calls[0].arguments == {"message": "Ready"}
    assert parsed.input_tokens == 1200
    assert parsed.cached_tokens == 600
    assert parsed.output_tokens == 85
    assert parsed.cost_usd == 0.0
    assert parsed.finish_reason == "tool_calls"

    with pytest.raises(RuntimeError, match="quota exceeded"):
        parse_codex_sse_lines([
            'data: {"type":"response.failed","response":{"error":{"message":"quota exceeded"}}}'
        ])


@pytest.mark.anyio
async def test_codex_adapter_401_refresh_and_400_reasoning_downgrade():
    with tempfile.TemporaryDirectory() as tmp:
        tok_path = Path(tmp) / "oauth.json"
        tok_1 = _make_fake_jwt({
            "exp": int(time.time()) + 3600,
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct_x"},
        })
        tok_2 = _make_fake_jwt({
            "exp": int(time.time()) + 7200,
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct_x"},
        })
        tok_path.write_text(json.dumps({
            "access_token": tok_1,
            "refresh_token": "rt_x",
            "account_id": "acct_x",
            "expires_at": time.time() + 3600,
        }), encoding="utf-8")

        calls: List[Dict[str, Any]] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "/oauth/token" in url:
                return httpx.Response(200, json={"access_token": tok_2, "expires_in": 7200})
            body = json.loads(request.content.decode("utf-8"))
            calls.append({
                "auth": request.headers.get("Authorization"),
                "acct": request.headers.get("ChatGPT-Account-ID"),
                "reasoning": body.get("reasoning"),
            })
            if len(calls) == 1:
                return httpx.Response(401, json={"error": "expired"})
            if len(calls) == 2:
                return httpx.Response(400, json={"error": "unsupported reasoning effort xhigh"})
            sse = (
                'data: {"type":"response.output_text.delta","delta":"Verified!"}\n\n'
                'data: {"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":50,"output_tokens":10}}}\n\n'
            )
            return httpx.Response(200, text=sse, headers={"Content-Type": "text/event-stream"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
            mgr = OpenAIOAuthManager(
                token_path=tok_path,
                http_client_factory=lambda: httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
            )
            adapter = OpenAICodexOAuthAdapter(oauth_manager=mgr, client=client)
            resp = await adapter.generate(
                model_id="gpt-6.2-sol",
                system_prompt="You are a tester.",
                messages=[{"role": "user", "content": "Say verified."}],
                tools=[],
                config={"thinking_level": "xhigh"},
            )
            assert resp.content == "Verified!"
            assert resp.cost_usd == 0.0
            assert len(calls) == 3
            assert calls[0]["auth"] == f"Bearer {tok_1}"
            assert calls[1]["auth"] == f"Bearer {tok_2}"
            assert calls[1]["acct"] == "acct_x"
            assert calls[1]["reasoning"]["effort"] == "xhigh"
            assert calls[2]["reasoning"]["effort"] == "high"


def test_models_parser_and_factory_aliases():
    parsed = _parse_codex_models_payload({
        "models": [
            {"slug": "gpt-6.2-sol", "visibility": "list", "input_modalities": ["text", "image"]},
            {"slug": "internal-hidden", "visibility": "hide"},
        ]
    })
    assert len(parsed) == 1
    assert parsed[0]["model_id"] == "gpt-6.2-sol"
    assert "vision" in parsed[0]["capabilities"]

    for alias in ("openai_oauth", "openai-oauth", "chatgpt_oauth", "chatgpt", "codex_oauth", "codex"):
        ad = get_provider_adapter(alias)
        assert isinstance(ad, OpenAICodexOAuthAdapter)
    assert "openai_oauth" in get_configured_providers()


@pytest.mark.anyio
async def test_openai_oauth_rest_endpoints(monkeypatch):
    from orchestrator.main import app

    with tempfile.TemporaryDirectory() as tmp:
        monkeypatch.setenv("OPENAI_OAUTH_TOKEN_PATH", str(Path(tmp) / "openai_oauth.json"))
        import orchestrator.openai_oauth as mod
        monkeypatch.setattr(mod, "_GLOBAL_MANAGER", OpenAIOAuthManager(token_path=Path(tmp) / "openai_oauth.json"))

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8090") as client:
            r_status = await client.get("/api/auth/openai/status")
            assert r_status.status_code == 200
            assert r_status.json()["connected"] is False

            r_bad_complete = await client.post("/api/auth/openai/complete", json={"callback_url_or_code": "abc"})
            assert r_bad_complete.status_code == 400

            r_disc = await client.post("/api/auth/openai/disconnect")
            assert r_disc.status_code == 200
            assert r_disc.json()["connected"] is False
