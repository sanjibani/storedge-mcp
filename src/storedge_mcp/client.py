"""Async HTTP client for Storedge (Storable Edge).

Built on industry-leading patterns (encode/httpx, stripe-python, authlib,
boto3):

- **Shared ``httpx.AsyncClient``** with connection pooling and transport-level
  retries for transient network failures.
- **Typed exception hierarchy** with structured fields (``error_code``,
  ``request_id``, ``retry_after``). See ``exceptions.py``.
- **Application-level retry** with exponential backoff + full jitter on 429
  and 5xx responses, honoring the ``Retry-After`` header.
- **OAuth 1.0 one-legged auth** via authlib (consumer key/secret pair).
- **Facility-scoped URLs** - every API call carries the facility id in the
  path (``/v1/{facility_id}/{resource}``) per Storable Edge's URL spec.

Storedge API quirks worth knowing:

- All endpoints use the form ``GET/POST/PATCH/PUT/DELETE /v1/{facility_id}/{resource}``
  (NOT a global base).  Helpers below take ``facility_id`` as the first arg.
- Successful responses wrap data in a JSON envelope: ``{meta, <resource_key>: [...]}``
  for lists, ``{meta, <resource_key>: {...}}`` for shows.  ``meta`` carries
  pagination, status, and the upstream ``request_id``.
- The ``suppress_response_codes=true`` query param exists for clients that
  don't gracefully handle non-200; we don't use it - we map HTTP status to
  typed exceptions.
- Errors carry a numeric ``error_code`` (1-13) inside ``meta.error_code``; we
  surface that as ``error_code`` on the typed exception for diagnostics.
- Sideloading + sparse fields + creation-time filtering are supported via
  ``?sideload=true``, ``?fields[<key>]=a,b,c``, and ``?created_after=...``.
  Helpers accept an optional ``params`` dict so callers can pass these.
- Some endpoints (e.g. ``DELETE /leads/:id``) return HTTP 200 but no body;
  ``_request`` returns ``None`` for empty bodies.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import os
import random
import secrets
import time
import typing
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urlparse, urlunparse

import httpx
import structlog

from . import __version__
from .exceptions import (
    StoredgeAPIError,
    StoredgeAuthError,
    StoredgeConnectionError,
    StoredgeError,
    StoredgeNotFoundError,
    StoredgeRateLimitError,
)

log = structlog.get_logger(__name__)


# --- Configuration constants -----------------------------------------------

DEFAULT_BASE_URL = "https://api.storedgefms.com"
DEFAULT_TIMEOUT = 30.0
API_VERSION = "v1"

# Connection pool sizing - httpx best practice
DEFAULT_MAX_CONNECTIONS = 100
DEFAULT_MAX_KEEPALIVE_CONNECTIONS = 20
DEFAULT_KEEPALIVE_EXPIRY = 30.0

# Application-level retry (orthogonal to transport-level retries)
DEFAULT_MAX_RETRIES = 3
DEFAULT_BASE_RETRY_DELAY = 0.5
DEFAULT_MAX_RETRY_DELAY = 30.0

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


# --- HTTP status -> exception dispatch ---------------------------------------
#
# Single source of truth for "given an HTTP status code, which typed exception
# do we raise?". Each entry is (matcher, ExceptionClass, message_builder).
# Adding a new status code = one row, no new if/elif branches.
#
# Storedge error envelope (from docs/v1):
#   200/201/204   -> success (200 even for many POSTs; suppress_response_codes
#                    not needed for typed MCP usage)
#   401 (Code 2)  -> Authentication Failed / Invalid OAuth Request
#   403 (Code 13) -> Unauthorized Access (scope/role insufficient)
#   404 (Code 9)  -> Resource Not Found
#   400 (Codes 3-12) -> Action Failed / Missing Param / Tenant Already Signed Up / etc.
#   429           -> not formally documented; treat as rate limit
#   5xx (Code 1)  -> Unknown API error

from collections.abc import Callable  # noqa: E402  (placed here for top-down readability)


def _extract_request_id(response: httpx.Response) -> str | None:
    """Pull the upstream request id from common header locations.

    Storedge returns the request id inside the JSON body's ``meta.request_id``
    rather than a header; we still check headers for forward-compat.
    """
    rid = (
        response.headers.get("x-request-id")
        or response.headers.get("x-amzn-requestid")
        or response.headers.get("request-id")
    )
    return str(rid) if rid is not None else None


def _safe_json_or_text(response: httpx.Response) -> Any:
    """Parse response body as JSON; fall back to plain text on parse failure."""
    try:
        return response.json()
    except ValueError:
        return response.text


def _parse_meta_error_code(body: Any) -> int | None:
    """Extract numeric ``meta.error_code`` from a parsed body, if present."""
    if isinstance(body, dict):
        meta = body.get("meta")
        if isinstance(meta, dict):
            err_code = meta.get("error_code")
            if isinstance(err_code, int):
                return err_code
            if isinstance(err_code, str):
                with contextlib.suppress(ValueError):
                    return int(err_code)
    return None


def _parse_retry_after(response: httpx.Response) -> float | None:
    """Parse the ``Retry-After`` header (RFC 7231 §7.1.3) as a float seconds value."""
    with contextlib.suppress(ValueError, TypeError):
        ra_header = response.headers.get("retry-after")
        if ra_header:
            return float(ra_header)
    return None


def _msg_not_found(r: httpx.Response) -> str:
    return f"Storedge resource not found: {r.url}"


def _msg_auth(r: httpx.Response) -> str:
    return (
        f"Storedge rejected the request (HTTP {r.status_code}). "
        "Check STOREDGE_CONSUMER_KEY, STOREDGE_CONSUMER_SECRET, "
        "STOREDGE_COMPANY_ID, and STOREDGE_FACILITY_ID."
    )


def _msg_rate_limit(_: httpx.Response) -> str:
    return "Storedge rate limit hit (HTTP 429). Slow down."


def _msg_server_error(r: httpx.Response) -> str:
    return f"Storedge server error (HTTP {r.status_code})"


_STATUS_DISPATCH: list[
    tuple[
        Callable[[int], bool],
        type[StoredgeError],
        Callable[[httpx.Response], str],
    ]
] = [
    (lambda c: c == 404, StoredgeNotFoundError, _msg_not_found),
    (lambda c: c in (401, 403), StoredgeAuthError, _msg_auth),
    (lambda c: c == 429, StoredgeRateLimitError, _msg_rate_limit),
    (lambda c: 500 <= c < 600, StoredgeAPIError, _msg_server_error),
]


# --- Internal helpers ------------------------------------------------------


def _retry_delay(attempt: int, retry_after: float | None = None) -> float:
    """Exponential backoff with full jitter, clamped to [0.5, 30] seconds."""
    if retry_after is not None:
        return min(float(retry_after), DEFAULT_MAX_RETRY_DELAY)
    delay = min(DEFAULT_BASE_RETRY_DELAY * (2**attempt), DEFAULT_MAX_RETRY_DELAY)
    return float(delay * random.uniform(0.5, 1.0))  # full jitter


class StoredgeOAuth1Auth(httpx.Auth):
    """OAuth 1.0 one-legged auth (RFC 5849) - properly signs bodies.

    authlib's stock ``OAuth1Auth`` strips JSON request bodies during signing,
    which silently breaks ``POST`` / ``PATCH`` / ``PUT`` calls.  This signer
    computes ``oauth_body_hash`` for non-form bodies and includes the body
    hash in the signature, so StorEdge (and any other OAuth 1.0a endpoint)
    sees the actual payload and verifies the signature correctly.
    """

    requires_request_body = True

    def __init__(self, consumer_key: str, consumer_secret: str) -> None:
        self._consumer_key = consumer_key
        self._consumer_secret = consumer_secret

    def auth_flow(
        self, request: httpx.Request
    ) -> typing.Generator[httpx.Request, httpx.Response, None]:
        url = str(request.url)
        method = request.method.upper()
        body: bytes = request.content or b""
        content_type = request.headers.get("content-type", "")

        # OAuth protocol params
        oauth_params: dict[str, str] = {
            "oauth_consumer_key": self._consumer_key,
            "oauth_nonce": secrets.token_urlsafe(16),
            "oauth_signature_method": "HMAC-SHA1",
            "oauth_timestamp": str(int(time.time())),
            "oauth_version": "1.0",
        }

        # Collect everything that goes into the signature base string
        sig_params: dict[str, str] = dict(oauth_params)

        parsed = urlparse(url)
        if parsed.query:
            for k, v in parse_qsl(parsed.query, keep_blank_values=True):
                sig_params[k] = v

        is_form = "application/x-www-form-urlencoded" in content_type
        if is_form and body:
            for k, v in parse_qsl(body.decode("utf-8"), keep_blank_values=True):
                sig_params[k] = v
        elif body:
            body_hash = base64.b64encode(
                hashlib.sha1(body).digest()
            ).decode("ascii")
            oauth_params["oauth_body_hash"] = body_hash

        # Base URL has no query and no fragment
        base_url = urlunparse(parsed._replace(query="", fragment=""))

        sorted_pairs = sorted(
            (quote(k, safe=""), quote(v, safe="")) for k, v in sig_params.items()
        )
        param_string = "&".join(f"{k}={v}" for k, v in sorted_pairs)
        base_string = "&".join(
            [
                quote(method, safe=""),
                quote(base_url, safe=""),
                quote(param_string, safe=""),
            ]
        )

        signing_key = (
            f"{quote(self._consumer_key, safe='')}&"
            f"{quote(self._consumer_secret, safe='')}"
        )
        signature = base64.b64encode(
            hmac.new(
                signing_key.encode("utf-8"),
                base_string.encode("utf-8"),
                hashlib.sha1,
            ).digest()
        ).decode("ascii")
        oauth_params["oauth_signature"] = signature

        header_value = ", ".join(
            f'{quote(k, safe="")}="{quote(v, safe="")}"'
            for k, v in sorted(oauth_params.items())
        )
        request.headers["Authorization"] = f"OAuth {header_value}"
        yield request


class StoredgeClient:
    """Async client for Storedge (Storable Edge)'s REST API.

    Authentication is OAuth 1.0 one-legged (consumer key + secret) per
    https://api.storedgefms.com/.  Every URL is facility-scoped, so helpers
    take ``facility_id`` as the first arg (the company-scope helpers take
    ``company_id`` instead).

    All endpoints share a base URL of ``https://api.storedgefms.com`` and a
    version prefix of ``/v1``.  Resource paths are appended below.
    """

    def __init__(
        self,
        consumer_key: str | None = None,
        consumer_secret: str | None = None,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT,
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        consumer_key = consumer_key or os.environ.get("STOREDGE_CONSUMER_KEY")
        consumer_secret = consumer_secret or os.environ.get("STOREDGE_CONSUMER_SECRET")

        if not consumer_key or not consumer_secret:
            raise StoredgeAuthError(
                "Storedge credentials missing. Set STOREDGE_CONSUMER_KEY and "
                "STOREDGE_CONSUMER_SECRET (get them from your Storable Edge "
                "account, Corporate > Settings > API).",
            )

        assert consumer_key is not None
        assert consumer_secret is not None
        self._consumer_key: str = consumer_key
        self._consumer_secret: str = consumer_secret
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._max_retries = max_retries

        # OAuth 1.0 one-legged: only consumer key + secret.  No access token.
        # We use our own signer (StoredgeOAuth1Auth) - authlib's stock
        # OAuth1Auth drops JSON bodies during signing, which silently
        # breaks POST/PATCH/PUT.  Our signer computes oauth_body_hash and
        # includes it in the base string per RFC 5849 §3.4.1.3.
        self._auth = StoredgeOAuth1Auth(
            consumer_key=self._consumer_key,
            consumer_secret=self._consumer_secret,
        )

        # Build shared httpx.AsyncClient with pooling + transport retries.
        transport = httpx.AsyncHTTPTransport(retries=3)
        limits = httpx.Limits(
            max_connections=DEFAULT_MAX_CONNECTIONS,
            max_keepalive_connections=DEFAULT_MAX_KEEPALIVE_CONNECTIONS,
            keepalive_expiry=DEFAULT_KEEPALIVE_EXPIRY,
        )
        timeout_obj = httpx.Timeout(
            timeout,
            connect=10.0,
            read=timeout,
            write=10.0,
            pool=5.0,
        )
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=timeout_obj,
            limits=limits,
            transport=transport,
            auth=self._auth,
            headers={
                "User-Agent": f"storedge-mcp/{__version__}",
                "Accept": "application/json",
            },
            follow_redirects=False,
        )

    # --- Context manager ------------------------------------------------------

    async def __aenter__(self) -> StoredgeClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Flush keepalive connections and release the httpx client."""
        await self._client.aclose()

    # --- Request execution ----------------------------------------------------

    def _build_url(self, path: str, params: dict[str, Any] | None) -> str:
        """Compose full URL with optional query string.

        ``path`` is appended after ``/v1`` - caller supplies the facility id
        and resource (e.g. ``/facility-uuid/tenants``).
        """
        if not params:
            return f"/{API_VERSION}{path}"
        clean = {k: str(v) for k, v in params.items() if v is not None}
        query = urlencode(clean, doseq=True)
        return (
            f"/{API_VERSION}{path}?{query}" if query else f"/{API_VERSION}{path}"
        )

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json: Any = None,
    ) -> Any:
        """Issue an authenticated OAuth 1.0-signed request with retry on transient errors.

        Returns the parsed JSON body (or ``None`` for empty success bodies).
        Raises a typed ``StoredgeError`` subclass on non-2xx.
        """
        url_path = self._build_url(path, params)
        full_url = f"{self._base_url}{url_path}"

        last_exc: StoredgeError | None = None
        for attempt in range(self._max_retries + 1):
            headers = {"Accept": "application/json"}
            if json is not None:
                headers["Content-Type"] = "application/json"

            log.info(
                "request.start",
                method=method,
                path=url_path,
                attempt=attempt,
            )
            t0 = time.monotonic()
            try:
                response = await self._client.request(
                    method,
                    full_url,
                    json=json,
                    headers=headers,
                )
            except httpx.HTTPError as exc:
                duration_ms = (time.monotonic() - t0) * 1000
                log.warning(
                    "request.connection_error",
                    method=method,
                    path=url_path,
                    error=str(exc),
                    duration_ms=round(duration_ms, 1),
                )
                if attempt < self._max_retries:
                    await asyncio.sleep(_retry_delay(attempt))
                    continue
                raise StoredgeConnectionError(
                    f"Network failure calling Storedge {method} {url_path}: {exc}",
                ) from exc

            duration_ms = (time.monotonic() - t0) * 1000
            log.info(
                "request.end",
                method=method,
                path=url_path,
                status=response.status_code,
                duration_ms=round(duration_ms, 1),
            )

            if (
                response.status_code in RETRYABLE_STATUS_CODES
                and attempt < self._max_retries
            ):
                delay = _retry_delay(attempt, _parse_retry_after(response))
                log.warning(
                    "request.retry",
                    method=method,
                    path=url_path,
                    status=response.status_code,
                    attempt=attempt,
                    delay=round(delay, 2),
                )
                await asyncio.sleep(delay)
                continue

            if 200 <= response.status_code < 300:
                text = response.text
                if not text:
                    return None
                try:
                    return response.json()
                except ValueError:
                    return text

            try:
                self._raise_for_status(response)
            except StoredgeRateLimitError as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    delay = _retry_delay(attempt, exc.retry_after)
                    log.warning("request.retry_after_429", delay=round(delay, 2))
                    await asyncio.sleep(delay)
                    continue
                raise
            except (StoredgeAPIError, StoredgeAuthError, StoredgeNotFoundError):
                raise
            except StoredgeError as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    await asyncio.sleep(_retry_delay(attempt))
                    continue
                raise

        assert last_exc is not None
        raise last_exc

    def _raise_for_status(self, response: httpx.Response) -> None:
        """Map a non-2xx response to the most specific typed exception.

        Uses the ``_STATUS_DISPATCH`` table (defined at module level). Adding
        a new status code = one row, no new branches.

        Storedge puts its numeric ``error_code`` and the per-request
        ``request_id`` inside the JSON ``meta`` block.  We extract both and
        surface them as structured fields on the exception.
        """
        body = _safe_json_or_text(response)
        request_id = _extract_request_id(response)

        # If the body has a meta.request_id, prefer it (Storedge always sends
        # one inside the body even when no header is present).
        if isinstance(body, dict):
            meta = body.get("meta")
            if isinstance(meta, dict):
                rid_in_body = meta.get("request_id")
                if isinstance(rid_in_body, str) and rid_in_body:
                    request_id = rid_in_body

        err_code_int = _parse_meta_error_code(body)
        error_code = str(err_code_int) if err_code_int is not None else None
        retry_after = _parse_retry_after(response)

        for matcher, exc_cls, msg_fn in _STATUS_DISPATCH:
            if matcher(response.status_code):
                if exc_cls is StoredgeRateLimitError:
                    raise exc_cls(
                        msg_fn(response),
                        http_status=response.status_code,
                        error_code=error_code,
                        request_id=request_id,
                        body=body,
                        retry_after=retry_after,
                    )
                raise exc_cls(
                    msg_fn(response),
                    http_status=response.status_code,
                    error_code=error_code,
                    request_id=request_id,
                    body=body,
                )

        # Fallback for any 3xx or other non-2xx we haven't classified.
        raise StoredgeAPIError(
            f"Storedge returned HTTP {response.status_code}",
            http_status=response.status_code,
            error_code=error_code,
            request_id=request_id,
            body=body,
        )

    # ----- Health-check helper ------------------------------------------------

    async def ping(self, facility_id: str) -> Any:
        """Hit ``GET /v1/{facility_id}/tenants?per_page=1`` as a credential check.

        Cheap endpoint that requires auth - if OAuth signing is broken or
        credentials are wrong, this fails fast with 401.
        """
        return await self._request(
            "GET",
            f"/{facility_id}/tenants",
            params={"per_page": 1},
        )

    # ----- Tenant resource ----------------------------------------------------
    #
    # GET    /v1/{facility_id}/tenants             -> list tenants
    # GET    /v1/{facility_id}/tenants/current     -> current tenants only
    # GET    /v1/{facility_id}/tenants/previous    -> moved-out tenants
    # GET    /v1/{facility_id}/tenants/search      -> search by phone/account
    # GET    /v1/{facility_id}/tenants/{id}        -> single tenant
    # PATCH  /v1/{facility_id}/tenants/{id}        -> update tenant
    # GET    /v1/{facility_id}/tenants/{id}/ledgers -> tenant ledgers
    # GET    /v1/{facility_id}/tenants/{id}/notes  -> tenant notes
    # GET    /v1/{facility_id}/tenants/{id}/payment_methods -> payment methods
    # GET    /v1/{facility_id}/tenants/payments    -> all payments + tenant ids
    # POST   /v1/{facility_id}/tenants/sign_in     -> tenant portal sign-in
    # POST   /v1/{facility_id}/tenants/{id}/notes  -> add a tenant note

    async def list_tenants(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
        created_after: str | None = None,
        created_before: str | None = None,
        updated_since: str | None = None,
        only_ids: str | None = None,
        sideload: bool | None = None,
        include_as_object: str | None = None,
        include_as_id: str | None = None,
    ) -> Any:
        """List all tenants for a facility (paginated, filterable).

        Args:
            facility_id: Storable Edge facility UUID.
            per_page: Page size (max 100 per docs).
            page: Page number (1-indexed).
            created_after: ISO 8601 timestamp; only tenants created after.
            created_before: ISO 8601 timestamp; only tenants created before.
            updated_since: ISO 8601 timestamp; only tenants updated since.
            only_ids: Comma-separated list of tenant IDs to fetch.
            sideload: If true, restructure response so associations are
                extracted into separate keys (smaller payload).
            include_as_object: Comma-separated associations to embed fully.
            include_as_id: Comma-separated associations to include as ID only.
        """
        params: dict[str, Any] = {
            "per_page": per_page,
            "page": page,
            "created_after": created_after,
            "created_before": created_before,
            "updated_since": updated_since,
            "only_ids": only_ids,
            "sideload": "true" if sideload else None,
            "include_as_object": include_as_object,
            "include_as_id": include_as_id,
        }
        return await self._request("GET", f"/{facility_id}/tenants", params=params)

    async def list_current_tenants(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List current (not moved-out) tenants. Convenience for support/ops."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/tenants/current", params=params
        )

    async def list_previous_tenants(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List moved-out tenants. Useful for re-marketing or accounting audits."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/tenants/previous", params=params
        )

    async def search_tenants(
        self,
        facility_id: str,
        *,
        account_code: str | None = None,
        phone_number: str | None = None,
    ) -> Any:
        """Search tenants by account code or phone number (mutually exclusive).

        Provide exactly one of ``account_code`` or ``phone_number``. Both
        come from the Storable Edge dashboard (account code is assigned at
        move-in; phone numbers are tenant-supplied).
        """
        if bool(account_code) == bool(phone_number):
            raise StoredgeAPIError(
                "search_tenants requires exactly one of account_code or phone_number"
            )
        params: dict[str, Any] = {
            "account_code": account_code,
            "phone_number": phone_number,
        }
        return await self._request(
            "GET", f"/{facility_id}/tenants/search", params=params
        )

    async def get_tenant(self, facility_id: str, tenant_id: str) -> Any:
        """Fetch a single tenant by id."""
        if not tenant_id:
            raise StoredgeAPIError("tenant_id is required for get_tenant")
        return await self._request("GET", f"/{facility_id}/tenants/{tenant_id}")

    async def get_tenant_ledgers(self, facility_id: str, tenant_id: str) -> Any:
        """List a tenant's current ledgers (rental agreements)."""
        if not tenant_id:
            raise StoredgeAPIError("tenant_id is required for get_tenant_ledgers")
        return await self._request(
            "GET", f"/{facility_id}/tenants/{tenant_id}/ledgers"
        )

    async def get_tenant_notes(self, facility_id: str, tenant_id: str) -> Any:
        """List notes attached to a tenant."""
        if not tenant_id:
            raise StoredgeAPIError("tenant_id is required for get_tenant_notes")
        return await self._request(
            "GET", f"/{facility_id}/tenants/{tenant_id}/notes"
        )

    async def update_tenant(
        self,
        facility_id: str,
        tenant_id: str,
        *,
        body: dict[str, Any],
    ) -> Any:
        """Update a tenant record.

        ``body`` is the PATCH payload. The minimum useful field set is
        ``{"tenant": {...}}`` matching the dashboard's PATCH shape.
        """
        if not tenant_id:
            raise StoredgeAPIError("tenant_id is required for update_tenant")
        return await self._request(
            "PATCH", f"/{facility_id}/tenants/{tenant_id}", json=body
        )

    # ----- Unit resource ------------------------------------------------------
    #
    # GET    /v1/{facility_id}/units             -> list units
    # GET    /v1/{facility_id}/units/available   -> only rentable units
    # GET    /v1/{facility_id}/units/{id}        -> single unit
    # GET    /v1/{facility_id}/unit_groups       -> unit groups (sizes/types)
    # GET    /v1/{facility_id}/unit_types        -> unit types
    # GET    /v1/{facility_id}/maps              -> facility map layout

    async def list_units(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
        updated_since: str | None = None,
        only_ids: str | None = None,
        sideload: bool | None = None,
    ) -> Any:
        """List all units (rented + vacant + offline) for a facility.

        Use ``list_available_units`` if you only want rentable inventory for
        a customer-facing search experience.
        """
        params: dict[str, Any] = {
            "per_page": per_page,
            "page": page,
            "updated_since": updated_since,
            "only_ids": only_ids,
            "sideload": "true" if sideload else None,
        }
        return await self._request("GET", f"/{facility_id}/units", params=params)

    async def list_available_units(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List only units currently available for move-in.

        This is the endpoint to power "show me what's available" agent
        conversations - the response excludes rented, offline, and reserved
        units.
        """
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/units/available", params=params
        )

    async def get_unit(self, facility_id: str, unit_id: str) -> Any:
        """Fetch a single unit (with sideloaded amenities + unit_type by default)."""
        if not unit_id:
            raise StoredgeAPIError("unit_id is required for get_unit")
        return await self._request("GET", f"/{facility_id}/units/{unit_id}")

    async def list_unit_groups(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List unit groups (size-class buckets: 5x5, 10x10 climate, etc.)."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/unit_groups", params=params
        )

    async def list_unit_types(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List unit types (Parking, Climate Controlled, Drive-Up, etc.)."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/unit_types", params=params
        )

    # ----- Lead resource ------------------------------------------------------
    #
    # GET    /v1/{facility_id}/leads             -> all leads (incl closed)
    # GET    /v1/{facility_id}/leads/current     -> open leads
    # GET    /v1/{facility_id}/leads/reservations -> reservations only
    # GET    /v1/{facility_id}/leads/inquiries   -> non-reservation leads
    # GET    /v1/{facility_id}/leads/follow_up   -> follow-up status leads
    # GET    /v1/{facility_id}/leads/waitlist    -> waitlisted leads
    # GET    /v1/{facility_id}/leads/missed_move_ins -> missed move-ins
    # GET    /v1/{facility_id}/leads/counts      -> open-lead counts by status
    # GET    /v1/{facility_id}/leads/{id}        -> single lead
    # POST   /v1/{facility_id}/leads             -> create lead
    # PATCH  /v1/{facility_id}/leads/{id}        -> update lead
    # DELETE /v1/{facility_id}/leads/{id}        -> destroy lead

    async def list_leads(
        self,
        facility_id: str,
        *,
        view: str = "current",
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List leads, defaulting to current/open leads.

        Args:
            view: One of ``"current"``, ``"reservations"``, ``"inquiries"``,
                ``"follow_up"``, ``"waitlist"``, ``"missed_move_ins"``.
                Maps to the corresponding ``/leads/{view}`` endpoint.
        """
        valid_views = {
            "current",
            "reservations",
            "inquiries",
            "follow_up",
            "waitlist",
            "missed_move_ins",
        }
        if view not in valid_views:
            raise StoredgeAPIError(
                f"list_leads view must be one of {sorted(valid_views)}, got {view!r}"
            )
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/leads/{view}", params=params
        )

    async def get_lead_counts(self, facility_id: str) -> Any:
        """Open lead counts broken down by status (lead vs reservation).

        Cheap endpoint - perfect for a dashboard-style "how is the funnel
        looking this week?" question.
        """
        return await self._request("GET", f"/{facility_id}/leads/counts")

    async def get_lead(self, facility_id: str, lead_id: str) -> Any:
        """Fetch a single lead by id."""
        if not lead_id:
            raise StoredgeAPIError("lead_id is required for get_lead")
        return await self._request("GET", f"/{facility_id}/leads/{lead_id}")

    async def create_lead(self, facility_id: str, *, lead: dict[str, Any]) -> Any:
        """Create a new lead (reservation or inquiry).

        ``lead`` is the JSON shape documented at
        https://api.storedgefms.com/  - usually ``{"lead": {...}}`` at the
        outer level.  Useful for "send me a quote for a 10x10 unit"
        conversational flows that complete inside Storable Edge.
        """
        return await self._request("POST", f"/{facility_id}/leads", json={"lead": lead})

    async def update_lead(
        self,
        facility_id: str,
        lead_id: str,
        *,
        lead: dict[str, Any],
    ) -> Any:
        """Update an existing lead (PATCH)."""
        if not lead_id:
            raise StoredgeAPIError("lead_id is required for update_lead")
        return await self._request(
            "PATCH", f"/{facility_id}/leads/{lead_id}", json={"lead": lead}
        )

    # ----- Ledger resource (rental agreements) ---------------------------------
    #
    # GET    /v1/{facility_id}/ledgers                          -> all ledgers
    # GET    /v1/{facility_id}/ledgers/current                  -> current
    # GET    /v1/{facility_id}/ledgers/previous                 -> moved-out
    # GET    /v1/{facility_id}/ledgers/{id}                     -> single ledger
    # GET    /v1/{facility_id}/ledgers/{id}/delinquency         -> delinquency
    # GET    /v1/{facility_id}/ledgers/{id}/invoices            -> invoices
    # GET    /v1/{facility_id}/ledgers/{id}/insurance_enrollment_history -> ins

    async def list_ledgers(
        self,
        facility_id: str,
        *,
        view: str = "current",
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List ledgers (rental agreements).

        Args:
            view: ``"current"`` (default) or ``"previous"`` (moved-out).
        """
        if view not in {"current", "previous"}:
            raise StoredgeAPIError(
                f"list_ledgers view must be 'current' or 'previous', got {view!r}"
            )
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/ledgers/{view}", params=params
        )

    async def get_ledger(self, facility_id: str, ledger_id: str) -> Any:
        """Fetch a single ledger by id."""
        if not ledger_id:
            raise StoredgeAPIError("ledger_id is required for get_ledger")
        return await self._request("GET", f"/{facility_id}/ledgers/{ledger_id}")

    async def get_ledger_delinquency(
        self, facility_id: str, ledger_id: str
    ) -> Any:
        """Show a ledger's delinquency status (overdue balance + days)."""
        if not ledger_id:
            raise StoredgeAPIError("ledger_id is required for get_ledger_delinquency")
        return await self._request(
            "GET", f"/{facility_id}/ledgers/{ledger_id}/delinquency"
        )

    async def get_ledger_invoices(
        self, facility_id: str, ledger_id: str
    ) -> Any:
        """List invoices attached to a specific ledger."""
        if not ledger_id:
            raise StoredgeAPIError("ledger_id is required for get_ledger_invoices")
        return await self._request(
            "GET", f"/{facility_id}/ledgers/{ledger_id}/invoices"
        )

    # ----- Insurance ---------------------------------------------------------
    #
    # GET    /v1/{facility_id}/insurance/summary  -> counts + revenue rollup
    # GET    /v1/{facility_id}/insurance/activity -> detailed enrollments/cancels

    async def get_insurance_summary(self, facility_id: str) -> Any:
        """Insurance coverage summary for the facility (counts + revenue)."""
        return await self._request("GET", f"/{facility_id}/insurance/summary")

    async def get_insurance_activity(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """Detailed insurance enrollment / cancellation activity."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET", f"/{facility_id}/insurance/activity", params=params
        )

    # ----- Tasks -------------------------------------------------------------
    #
    # GET    /v1/{facility_id}/tasks            -> facility tasks by category
    # GET    /v1/{facility_id}/tasks/categories -> category list
    # POST   /v1/{facility_id}/tasks            -> create a task
    # PUT    /v1/{facility_id}/tasks/{id}/complete   -> mark complete
    # PUT    /v1/{facility_id}/tasks/{id}/incomplete -> mark incomplete

    async def list_tasks(
        self,
        facility_id: str,
        *,
        category_id: str | None = None,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List tasks for the facility, optionally filtered by category."""
        params: dict[str, Any] = {
            "category_id": category_id,
            "per_page": per_page,
            "page": page,
        }
        return await self._request("GET", f"/{facility_id}/tasks", params=params)

    async def list_task_categories(self, facility_id: str) -> Any:
        """List the facility's task categories (and their subcategories)."""
        return await self._request("GET", f"/{facility_id}/tasks/categories")

    async def create_task(
        self, facility_id: str, *, task: dict[str, Any]
    ) -> Any:
        """Create a new task on the facility task list."""
        return await self._request(
            "POST", f"/{facility_id}/tasks", json={"task": task}
        )

    async def complete_task(self, facility_id: str, task_id: str) -> Any:
        """Mark a task complete. Returns the updated task."""
        if not task_id:
            raise StoredgeAPIError("task_id is required for complete_task")
        return await self._request(
            "PUT", f"/{facility_id}/tasks/{task_id}/complete"
        )

    # ----- Move-in / move-out pipeline ----------------------------------------
    #
    # GET    /v1/{facility_id}/move_ins                  -> in-progress move-ins
    # GET    /v1/{facility_id}/move_outs                 -> scheduled move-outs
    # POST   /v1/{facility_id}/move_ins/review_cost      -> quote move-in cost
    # POST   /v1/{facility_id}/move_outs/review_cost     -> quote move-out cost
    # POST   /v1/{facility_id}/move_ins/process_move_in  -> actually move in

    async def list_move_ins(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List current (not-yet-completed) move-ins for the facility."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request("GET", f"/{facility_id}/move_ins", params=params)

    async def list_move_outs(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List scheduled (not-yet-completed) move-outs for the facility."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request("GET", f"/{facility_id}/move_outs", params=params)

    # ----- Surcharge + Invoices -----------------------------------------------
    #
    # GET    /v1/{facility_id}/calculate_surcharge       -> calculate surcharge
    # GET    /v1/{facility_id}/invoices/invoices_and_ledgers -> all invoices

    async def calculate_surcharge(
        self,
        facility_id: str,
        *,
        amount_cents: int,
        card_type: str | None = None,
    ) -> Any:
        """Calculate the surcharge (credit-card convenience fee) for an amount.

        Args:
            amount_cents: Payment amount in cents (the API expects an
                integer-cent value).
            card_type: Optional card type slug (e.g. ``"visa"``); some
                facilities surcharge differently per brand.
        """
        params: dict[str, Any] = {
            "amount": amount_cents,
            "card_type": card_type,
        }
        return await self._request(
            "GET", f"/{facility_id}/calculate_surcharge", params=params
        )

    async def list_invoices_and_ledgers(
        self,
        facility_id: str,
        *,
        per_page: int | None = None,
        page: int | None = None,
    ) -> Any:
        """List all invoices and their associated ledgers for the facility."""
        params: dict[str, Any] = {"per_page": per_page, "page": page}
        return await self._request(
            "GET",
            f"/{facility_id}/invoices/invoices_and_ledgers",
            params=params,
        )

    # ----- Async iterator helper for auto-pagination -------------------------
    #
    # For large facilities, a single page is not enough.  ``iter_tenants``
    # walks the pages until exhausted.  Pass any ``list_*`` endpoint via the
    # ``fetcher`` callable.

    async def iter_pages(
        self,
        fetcher: AsyncIterator[Any],
    ) -> AsyncIterator[Any]:
        """Yield each result envelope from ``fetcher`` until it stops returning data.

        Generic auto-pagination helper - caller supplies an async iterator
        that yields parsed responses.  Most list endpoints above don't
        currently use this; we expose it so future tools can add paginated
        scans without re-implementing the loop.
        """
        async for page in fetcher:
            yield page
