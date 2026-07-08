"""storedge-mcp MCP server.

Exposes the Storable Edge (StorEdge) self-storage management API as MCP
tools so Claude / Cursor / any MCP client can read and write a self-storage
facility's data directly: tenants, units, leads, ledgers, insurance, tasks,
move-in/out pipeline, surcharge calculations.

Quick start:

    pip install -e .
    export STOREDGE_CONSUMER_KEY=...
    export STOREDGE_CONSUMER_SECRET=...
    export STOREDGE_FACILITY_ID=<your facility uuid>
    storedge-mcp
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any

import structlog
from mcp.server.fastmcp import FastMCP

from .client import StoredgeClient
from .exceptions import (
    StoredgeAPIError,
    StoredgeAuthError,
    StoredgeConnectionError,
    StoredgeError,
    StoredgeNotFoundError,
    StoredgeRateLimitError,
)

log = structlog.get_logger(__name__)


def _format_error(e: Exception) -> str:
    """Render any StorEdge error as a human-readable MCP tool response.

    Note: tools below ``raise`` instead of returning this - see
    ``health_check`` for the rationale (Blackwell audit / MCPTox).
    Kept for callers who genuinely want a string fallback (CLI use).
    """
    if isinstance(e, StoredgeAuthError):
        return (
            "Authentication failed against StorEdge. "
            "Check STOREDGE_CONSUMER_KEY, STOREDGE_CONSUMER_SECRET, "
            "and STOREDGE_FACILITY_ID. "
            f"Details: {e}"
        )
    if isinstance(e, StoredgeNotFoundError):
        return f"Resource not found: {e}"
    if isinstance(e, StoredgeRateLimitError):
        wait = f" Retry in {e.retry_after}s." if e.retry_after else ""
        return f"StorEdge rate limit hit.{wait} Slow down."
    if isinstance(e, StoredgeConnectionError):
        return f"Network failure talking to StorEdge: {e}"
    if isinstance(e, StoredgeAPIError):
        request_id = f" (request_id: {e.request_id})" if e.request_id else ""
        err_code = f" [error_code: {e.error_code}]" if e.error_code else ""
        return f"StorEdge API error (HTTP {e.http_status}){err_code}{request_id}: {e}"
    if isinstance(e, StoredgeError):
        return f"StorEdge error: {e}"
    return f"Unexpected error: {e!r}"


def _json(data: Any) -> str:
    return json.dumps(data, indent=2, default=str, ensure_ascii=False)


def _facility_id(arg: str | None = None) -> str:
    """Resolve facility id from explicit arg or STOREDGE_FACILITY_ID env."""
    facility_id = arg or os.environ.get("STOREDGE_FACILITY_ID")
    if not facility_id:
        raise StoredgeAuthError(
            "Facility id required. Pass facility_id argument or set "
            "STOREDGE_FACILITY_ID.",
        )
    return facility_id


mcp = FastMCP(
    "storedge-mcp",
    instructions=(
        "Tools for StorEdge (Storable Edge) self-storage management. "
        "Read and write tenants, units, leads, ledgers, move-ins/outs, "
        "insurance, tasks, and surcharge calculations for a self-storage "
        "facility. "
        "Auth: OAuth 1.0 one-legged. Set STOREDGE_CONSUMER_KEY, "
        "STOREDGE_CONSUMER_SECRET, and STOREDGE_FACILITY_ID before "
        "starting the server. Most tools take facility_id explicitly so "
        "the same server can drive multiple facilities."
    ),
)


def _client() -> StoredgeClient:
    return StoredgeClient()


# --- Diagnostic ------------------------------------------------------------


@mcp.tool()
async def health_check(facility_id: str | None = None) -> str:
    """Verify credentials work by listing one tenant.

    If this fails with 401, the OAuth 1.0 signature is wrong (consumer key
    or secret bad).  If it fails with 403, the consumer is not authorized
    for this facility.  Use this whenever other tools start returning
    auth errors - confirms whether the problem is creds or scoping.
    """
    fid = _facility_id(facility_id)
    try:
        await _client().ping(fid)
        return _json({"status": "ok", "facility_id": fid})
    except StoredgeError:
        # Re-raise so FastMCP sets isError=true on the wire response.
        # Returning the error string (OLD pattern) makes the agent
        # retry indefinitely because it can't tell the tool failed.
        raise


# --- Tenants ---------------------------------------------------------------


@mcp.tool()
async def list_tenants(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
    created_after: str | None = None,
    created_before: str | None = None,
    updated_since: str | None = None,
    only_ids: str | None = None,
) -> str:
    """List tenants for a facility.

    Use when: "show me all tenants", "list tenants moved in this month".
    Pagination: ``per_page`` up to 100, ``page`` is 1-indexed.
    Time filters accept ISO 8601 timestamps (``2026-07-01T00:00:00Z``).
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_tenants(
                fid,
                per_page=per_page,
                page=page,
                created_after=created_after,
                created_before=created_before,
                updated_since=updated_since,
                only_ids=only_ids,
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_current_tenants(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List only currently-active tenants (not moved-out).

    Use when: "show me everyone who has a unit rented right now".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_current_tenants(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def search_tenants(
    account_code: str | None = None,
    phone_number: str | None = None,
    facility_id: str | None = None,
) -> str:
    """Search tenants by account code or phone number.

    Provide exactly ONE of ``account_code`` or ``phone_number``.  Phone
    matches digits - drop any non-numeric characters first.
    Use when: "find the tenant on account 12345", "who has phone 555-1212?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().search_tenants(
                fid,
                account_code=account_code,
                phone_number=phone_number,
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def get_tenant(tenant_id: str, facility_id: str | None = None) -> str:
    """Fetch a single tenant by id.

    Use when: "show me the record for tenant <uuid>".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_tenant(fid, tenant_id))
    except StoredgeError:
        raise


@mcp.tool()
async def get_tenant_ledgers(
    tenant_id: str, facility_id: str | None = None
) -> str:
    """List a tenant's current ledgers (rental agreements).

    Use when: "what units is tenant <id> renting?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_tenant_ledgers(fid, tenant_id))
    except StoredgeError:
        raise


@mcp.tool()
async def get_tenant_notes(
    tenant_id: str, facility_id: str | None = None
) -> str:
    """List notes attached to a tenant.

    Use when: "what has the manager said about this tenant?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_tenant_notes(fid, tenant_id))
    except StoredgeError:
        raise


# --- Units -----------------------------------------------------------------


@mcp.tool()
async def list_units(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
    only_ids: str | None = None,
) -> str:
    """List every unit for a facility (rented + vacant + offline).

    For "what's available right now" use ``list_available_units``.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_units(
                fid, per_page=per_page, page=page, only_ids=only_ids
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_available_units(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List only units available for move-in.

    Use when: "what 10x10 units do I have open?", "show rentable inventory".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_available_units(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def get_unit(unit_id: str, facility_id: str | None = None) -> str:
    """Fetch a single unit (size, rate, amenities, current tenant)."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_unit(fid, unit_id))
    except StoredgeError:
        raise


@mcp.tool()
async def list_unit_groups(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List unit groups (size buckets: 5x5, 10x10 climate, etc.)."""
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_unit_groups(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_unit_types(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List unit types (Parking, Climate Controlled, Drive-Up, etc.)."""
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_unit_types(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


# --- Leads -----------------------------------------------------------------


@mcp.tool()
async def list_leads(
    view: str = "current",
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List leads for a facility.

    Args:
        view: One of ``current``, ``reservations``, ``inquiries``,
            ``follow_up``, ``waitlist``, ``missed_move_ins``.
            ``current`` = all open leads; ``reservations`` = committed but
            not yet moved in; ``inquiries`` = open questions / not yet
            committed; ``waitlist`` = queued for sold-out sizes;
            ``missed_move_ins`` = never showed up.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_leads(
                fid, view=view, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def get_lead_counts(facility_id: str | None = None) -> str:
    """Open-lead counts by status (lead vs reservation).

    Cheap call - perfect for "how is our funnel looking this week?" or
    a daily ops summary.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_lead_counts(fid))
    except StoredgeError:
        raise


@mcp.tool()
async def get_lead(lead_id: str, facility_id: str | None = None) -> str:
    """Fetch a single lead by id."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_lead(fid, lead_id))
    except StoredgeError:
        raise


@mcp.tool()
async def create_lead(lead: dict[str, Any], facility_id: str | None = None) -> str:
    """Create a new lead (reservation or inquiry) in StorEdge.

    ``lead`` is the documented payload (see
    https://api.storedgefms.com/).  At minimum: ``is_reservation`` (bool)
    and ``unit_id`` or ``unit_group_id`` for the unit of interest, plus
    tenant contact fields (first_name, last_name, email or phone).
    Use when: "send me a quote for a 10x10" → confirmation creates the lead.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().create_lead(fid, lead=lead))
    except StoredgeError:
        raise


@mcp.tool()
async def update_lead(
    lead_id: str,
    lead: dict[str, Any],
    facility_id: str | None = None,
) -> str:
    """Update an existing lead (PATCH)."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().update_lead(fid, lead_id, lead=lead))
    except StoredgeError:
        raise


# --- Ledgers / rental agreements -------------------------------------------


@mcp.tool()
async def list_current_ledgers(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List current ledgers (active rental agreements) for the facility."""
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_ledgers(
                fid, view="current", per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def get_ledger(ledger_id: str, facility_id: str | None = None) -> str:
    """Fetch a single ledger by id (rent rate, balance, unit, tenant)."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_ledger(fid, ledger_id))
    except StoredgeError:
        raise


@mcp.tool()
async def get_ledger_delinquency(
    ledger_id: str, facility_id: str | None = None
) -> str:
    """Show a ledger's delinquency status (overdue balance, days late).

    Use when: "who's behind on rent?", "is tenant <id> past due?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_ledger_delinquency(fid, ledger_id))
    except StoredgeError:
        raise


@mcp.tool()
async def get_ledger_invoices(
    ledger_id: str, facility_id: str | None = None
) -> str:
    """List invoices attached to a specific ledger."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_ledger_invoices(fid, ledger_id))
    except StoredgeError:
        raise


# --- Insurance -------------------------------------------------------------


@mcp.tool()
async def get_insurance_summary(facility_id: str | None = None) -> str:
    """Insurance coverage summary for the facility.

    Returns counts (enrolled, declined, etc.) and revenue rollup.
    Use when: "how many tenants have insurance?", "insurance revenue MTD".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().get_insurance_summary(fid))
    except StoredgeError:
        raise


@mcp.tool()
async def get_insurance_activity(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """Detailed insurance enrollment / cancellation activity."""
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().get_insurance_activity(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


# --- Tasks -----------------------------------------------------------------


@mcp.tool()
async def list_tasks(
    category_id: str | None = None,
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List tasks for the facility, optionally filtered by category.

    Use when: "show me the open maintenance tasks", "list overdue tasks".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_tasks(
                fid,
                category_id=category_id,
                per_page=per_page,
                page=page,
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_task_categories(facility_id: str | None = None) -> str:
    """List the facility's task categories and subcategories.

    Use when: "what task types can I create?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().list_task_categories(fid))
    except StoredgeError:
        raise


@mcp.tool()
async def create_task(
    task: dict[str, Any], facility_id: str | None = None
) -> str:
    """Create a new task on the facility task list.

    ``task`` follows the documented shape (see
    https://api.storedgefms.com/): typically ``category_id``, ``due_at``,
    ``description``, optionally ``unit_id`` and assigned-to user id.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().create_task(fid, task=task))
    except StoredgeError:
        raise


@mcp.tool()
async def complete_task(task_id: str, facility_id: str | None = None) -> str:
    """Mark a task complete."""
    fid = _facility_id(facility_id)
    try:
        return _json(await _client().complete_task(fid, task_id))
    except StoredgeError:
        raise


# --- Move-in / move-out pipeline -------------------------------------------


@mcp.tool()
async def list_move_ins(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List current (in-progress) move-ins for the facility.

    Use when: "what move-ins are scheduled this week?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_move_ins(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_move_outs(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List scheduled (in-progress) move-outs for the facility.

    Use when: "who's moving out this month?", "any move-outs this week?".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_move_outs(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


# --- Surcharge + invoices --------------------------------------------------


@mcp.tool()
async def calculate_surcharge(
    amount_cents: int,
    card_type: str | None = None,
    facility_id: str | None = None,
) -> str:
    """Calculate the surcharge (credit-card convenience fee) for a payment.

    Args:
        amount_cents: Payment amount in cents (e.g. ``12500`` = $125.00).
        card_type: Optional card-type slug (e.g. ``"visa"``). Some
            facilities surcharge differently per brand.
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().calculate_surcharge(
                fid, amount_cents=amount_cents, card_type=card_type
            )
        )
    except StoredgeError:
        raise


@mcp.tool()
async def list_invoices_and_ledgers(
    facility_id: str | None = None,
    per_page: int | None = 50,
    page: int | None = 1,
) -> str:
    """List all invoices and their associated ledgers for the facility.

    Use when: "show me this month's invoices", "reconcile billed vs paid".
    """
    fid = _facility_id(facility_id)
    try:
        return _json(
            await _client().list_invoices_and_ledgers(
                fid, per_page=per_page, page=page
            )
        )
    except StoredgeError:
        raise


def main() -> None:
    try:
        mcp.run()
    except StoredgeAuthError as e:
        log.error("server.auth_failed_on_start", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()
