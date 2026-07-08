"""Smoke tests for storedge-mcp - no live API calls required.

Built with ``respx`` (industry-standard httpx mocking) + ``pytest-asyncio``.
The pattern: each test sets up respx routes that intercept the actual
``httpx.AsyncClient``, then calls client methods and asserts on the request
shape (URL, headers, params) and the parsed response.
"""
from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import respx
from hypothesis import given, settings
from hypothesis import strategies as st
from mcp.server.fastmcp.exceptions import ToolError

from storedge_mcp import (
    StoredgeAPIError,
    StoredgeAuthError,
    StoredgeClient,
    StoredgeConnectionError,
    StoredgeNotFoundError,
    StoredgeRateLimitError,
)
from storedge_mcp import server as _storedge_mcp_server
from storedge_mcp.audit import audit_tool_call
from storedge_mcp.server import _format_error, _json

# --- Fixtures --------------------------------------------------------------


def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STOREDGE_CONSUMER_KEY", "ck-test")
    monkeypatch.setenv("STOREDGE_CONSUMER_SECRET", "cs-test")


@pytest.fixture
async def client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[StoredgeClient]:
    _env(monkeypatch)
    c = StoredgeClient()
    try:
        yield c
    finally:
        await c.aclose()


# --- Client construction --------------------------------------------------


def test_client_missing_credentials_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STOREDGE_CONSUMER_KEY", raising=False)
    monkeypatch.delenv("STOREDGE_CONSUMER_SECRET", raising=False)
    with pytest.raises(StoredgeAuthError) as exc_info:
        StoredgeClient()
    assert "credentials missing" in str(exc_info.value).lower()


def test_client_missing_secret_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STOREDGE_CONSUMER_KEY", raising=False)
    monkeypatch.delenv("STOREDGE_CONSUMER_SECRET", raising=False)
    with pytest.raises(StoredgeAuthError):
        StoredgeClient(consumer_key="only-key")


def test_client_uses_env_when_no_args(monkeypatch: pytest.MonkeyPatch) -> None:
    _env(monkeypatch)
    c = StoredgeClient()
    assert c._consumer_key == "ck-test"
    assert c._consumer_secret == "cs-test"


@pytest.mark.asyncio
async def test_client_aclose_closes_underlying_httpx_client(
    client: StoredgeClient,
) -> None:
    assert not client._client.is_closed
    await client.aclose()
    assert client._client.is_closed


# --- HTTP status code mapping ---------------------------------------------


def _meta_err(status_code: int, error_code: int, message: str) -> dict[str, Any]:
    return {
        "meta": {
            "status_code": status_code,
            "status_message": message,
            "request_id": "req-err-1",
            "error_code": error_code,
            "request_method": "GET",
        }
    }


@pytest.mark.asyncio
@respx.mock
async def test_404_raises_not_found(client: StoredgeClient) -> None:
    respx.get("https://api.storedgefms.com/v1/fac/things/9999").mock(
        return_value=httpx.Response(404, json=_meta_err(404, 9, "Not Found"))
    )
    with pytest.raises(StoredgeNotFoundError) as exc_info:
        await client._request("GET", "/fac/things/9999")
    assert exc_info.value.http_status == 404
    assert exc_info.value.error_code == "9"


@pytest.mark.asyncio
@respx.mock
async def test_429_includes_retry_after(client: StoredgeClient) -> None:
    respx.get("https://api.storedgefms.com/v1/fac/ping").mock(
        return_value=httpx.Response(
            429,
            headers={"retry-after": "2.5"},
            json=_meta_err(429, 0, "Too Many Requests"),
        )
    )
    with pytest.raises(StoredgeRateLimitError) as exc_info:
        await client._request("GET", "/fac/ping")
    assert exc_info.value.retry_after == 2.5


@pytest.mark.asyncio
@respx.mock
async def test_500_captures_request_id(client: StoredgeClient) -> None:
    respx.get("https://api.storedgefms.com/v1/fac/x").mock(
        return_value=httpx.Response(500, json=_meta_err(500, 1, "API Error"))
    )
    with pytest.raises(StoredgeAPIError) as exc_info:
        await client._request("GET", "/fac/x")
    assert exc_info.value.request_id == "req-err-1"


@pytest.mark.asyncio
@respx.mock
async def test_connection_error_wrapped(client: StoredgeClient) -> None:
    respx.get("https://api.storedgefms.com/v1/fac/x").mock(
        side_effect=httpx.ConnectError("DNS failure")
    )
    with pytest.raises(StoredgeConnectionError):
        await client._request("GET", "/fac/x")


# --- Retry with exponential backoff ---------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_429_is_retried_then_raises(client: StoredgeClient) -> None:
    route = respx.get("https://api.storedgefms.com/v1/fac/x").mock(
        return_value=httpx.Response(429, json=_meta_err(429, 0, "Too Many"))
    )
    client._max_retries = 2
    with pytest.raises(StoredgeRateLimitError):
        await client._request("GET", "/fac/x")
    assert route.call_count == 3  # initial + 2 retries


@pytest.mark.asyncio
@respx.mock
async def test_5xx_eventually_succeeds_after_retry(client: StoredgeClient) -> None:
    route = respx.get("https://api.storedgefms.com/v1/fac/x").mock(
        side_effect=[
            httpx.Response(502, json=_meta_err(502, 1, "bad gateway")),
            httpx.Response(503, json=_meta_err(503, 1, "unavailable")),
            httpx.Response(200, json={"ok": True}),
        ]
    )
    client._max_retries = 3
    result = await client._request("GET", "/fac/x")
    assert result == {"ok": True}
    assert route.call_count == 3


# --- OAuth 1.0 signing ----------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_get_request_carries_oauth_auth_header(client: StoredgeClient) -> None:
    route = respx.get("https://api.storedgefms.com/v1/fac/x").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    await client._request("GET", "/fac/x")
    auth = route.calls[0].request.headers.get("authorization", "")
    assert auth.startswith("OAuth ")
    assert "oauth_consumer_key=" in auth
    assert "oauth_signature=" in auth
    assert 'oauth_signature_method="HMAC-SHA1"' in auth


@pytest.mark.asyncio
@respx.mock
async def test_post_request_signs_body_via_oauth_body_hash(
    client: StoredgeClient,
) -> None:
    route = respx.post("https://api.storedgefms.com/v1/fac/x").mock(
        return_value=httpx.Response(201, json={"id": "new"})
    )
    await client._request("POST", "/fac/x", json={"foo": "bar"})
    auth = route.calls[0].request.headers.get("authorization", "")
    assert "oauth_body_hash=" in auth
    body = route.calls[0].request.content
    # httpx serializes JSON without spaces by default
    assert b'"foo":"bar"' in body


# --- Property-based test for JSON serialization ---------------------------


@given(st.dictionaries(st.text(min_size=1), st.integers() | st.text() | st.booleans(), max_size=10))
@settings(max_examples=50, deadline=None)
def test_json_serialization_round_trip(d: dict[str, Any]) -> None:
    try:
        json.loads(_json(d))
    except (TypeError, ValueError):
        pytest.skip("non-JSON value")
    assert json.loads(_json(d)) == d


# --- Server error helpers -------------------------------------------------


def test_format_error_auth_suggests_env_vars() -> None:
    msg = _format_error(StoredgeAuthError("bad"))
    assert "STOREDGE_CONSUMER_KEY" in msg
    assert "STOREDGE_CONSUMER_SECRET" in msg


def test_format_error_404_says_not_found() -> None:
    msg = _format_error(StoredgeNotFoundError("missing"))
    assert "not found" in msg.lower()


def test_format_error_429_includes_retry_after() -> None:
    msg = _format_error(StoredgeRateLimitError("slow", retry_after=5.0))
    assert "Retry in 5.0s" in msg or "Retry in 5s" in msg


def test_format_error_connection_says_network() -> None:
    msg = _format_error(StoredgeConnectionError("dns"))
    assert "network" in msg.lower()


def test_format_error_generic() -> None:
    msg = _format_error(ValueError("nope"))
    assert "Unexpected" in msg


def test_error_repr_includes_structured_fields() -> None:
    err = StoredgeAPIError("boom", http_status=500, error_code="1", request_id="req-1")
    r = repr(err)
    assert "http_status=500" in r
    assert "error_code='1'" in r
    assert "request_id='req-1'" in r


# --- Security regression: tools must raise (not return string) so FastMCP ---
# sets isError=true on the response. The Blackwell Systems audit (54 MCPs /
# 20 bugs, 9/25 default-input crashes) flagged the pattern of returning
# error messages as plain string content - agents can't distinguish a
# successful tool call returning an error-shaped string from a real failure,
# so they may retry indefinitely. FastMCP only sets ``isError: true`` when
# a tool raises. We verify our tools do NOT regress to that pattern.


@pytest.mark.asyncio
@respx.mock
async def test_tool_error_sets_iserror_true() -> None:
    """FastMCP must wrap the raised exception → sets isError=true over the wire."""
    os.environ["STOREDGE_CONSUMER_KEY"] = "ck-test"
    os.environ["STOREDGE_CONSUMER_SECRET"] = "cs-test"
    os.environ["STOREDGE_FACILITY_ID"] = "fac"

    respx.get("https://api.storedgefms.com/v1/fac/tenants").mock(
        return_value=httpx.Response(401, json=_meta_err(401, 2, "Invalid OAuth"))
    )

    with pytest.raises(ToolError) as exc_info:
        await _storedge_mcp_server.mcp.call_tool("health_check", {})
    assert str(exc_info.value)


# --- Audit logger --------------------------------------------------------
# Each tool call writes a JSONL record to stderr (or a file via env var).
# We verify the context manager emits a valid record on success and on error.


def test_audit_emits_jsonl_on_success(capsys: pytest.CaptureFixture[str]) -> None:
    with audit_tool_call("noop", {"x": 1}) as audit:
        audit.set_result("done")
    err = capsys.readouterr().err
    line = err.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["tool"] == "noop"
    assert record["args"] == {"x": 1}
    assert record["result_size"] == len(b"done")
    assert record["is_error"] is False
    assert record["error_type"] is None
    assert isinstance(record["duration_ms"], int)
    assert record["duration_ms"] >= 0


def test_audit_records_error_type(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(RuntimeError), audit_tool_call("boom", {}):
        raise RuntimeError("kapow")
    err = capsys.readouterr().err
    line = err.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["tool"] == "boom"
    assert record["is_error"] is True
    assert record["error_type"] == "RuntimeError"


def test_audit_redacts_secret_fields(capsys: pytest.CaptureFixture[str]) -> None:
    with audit_tool_call("login", {"username": "alice", "password": "s3cret"}) as audit:
        audit.set_result("ok")
    err = capsys.readouterr().err
    line = err.strip().splitlines()[-1]
    record = json.loads(line)
    assert record["args"]["username"] == "alice"
    assert record["args"]["password"] == "***REDACTED***"
