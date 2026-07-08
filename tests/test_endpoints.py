"""End-to-end tests for storEDGE MCP - exercises every public tool via respx.

Built with ``respx`` (industry-standard httpx mocking) + ``pytest-asyncio``.
The pattern: each test sets up respx routes that intercept the actual
``httpx.AsyncClient`` (OAuth1Auth attached), then calls client methods and
asserts on the request shape (URL, params, body) and the parsed response.

Each endpoint gets one happy-path test (verifies URL + params + response
shape) and, where applicable, a test for the typed-exception mapping when
the upstream returns a non-2xx with a ``meta.error_code`` envelope.
"""
from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
import respx
from mcp.server.fastmcp.exceptions import ToolError

from storedge_mcp import (
    StoredgeAPIError,
    StoredgeAuthError,
    StoredgeClient,
    StoredgeNotFoundError,
    StoredgeRateLimitError,
)
from storedge_mcp import server as _storedge_server

FAC = "fac-uuid-1"
TENANT = "tenant-uuid-1"
LEAD = "lead-uuid-1"
UNIT = "unit-uuid-1"
LEDGER = "ledger-uuid-1"
TASK = "task-uuid-1"


def _setup_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STOREDGE_CONSUMER_KEY", "ck-test")
    monkeypatch.setenv("STOREDGE_CONSUMER_SECRET", "cs-test")
    monkeypatch.setenv("STOREDGE_FACILITY_ID", FAC)


@pytest.fixture
async def client(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[StoredgeClient]:
    _setup_env(monkeypatch)
    c = StoredgeClient()
    try:
        yield c
    finally:
        await c.aclose()


def _meta_ok(extra: dict[str, Any] | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "meta": {
            "status_code": 200,
            "status_message": "OK",
            "request_id": "req-test-1",
            "request_method": "GET",
        }
    }
    if extra:
        payload.update(extra)
    return payload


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


# --- health / ping ---------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_ping_hits_tenants_per_page_1(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants").mock(
        return_value=httpx.Response(200, json=_meta_ok({"tenants": []}))
    )
    out = await client.ping(FAC)
    assert out["tenants"] == []
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_ping_401_surfaces_auth_error(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants").mock(
        return_value=httpx.Response(401, json=_meta_err(401, 2, "Invalid OAuth Request"))
    )
    with pytest.raises(StoredgeAuthError) as exc_info:
        await client.ping(FAC)
    assert exc_info.value.error_code == "2"
    assert exc_info.value.request_id == "req-err-1"


# --- Tenants ---------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_list_tenants_passes_pagination(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants").mock(
        return_value=httpx.Response(
            200, json=_meta_ok({"tenants": [{"id": TENANT, "first_name": "Alex"}]})
        )
    )
    out = await client.list_tenants(FAC, per_page=25, page=2)
    assert out["tenants"][0]["id"] == TENANT
    req = route.calls[0].request
    assert "per_page=25" in str(req.url)
    assert "page=2" in str(req.url)


@pytest.mark.asyncio
@respx.mock
async def test_list_current_tenants(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants/current").mock(
        return_value=httpx.Response(200, json=_meta_ok({"tenants": [{"id": TENANT}]}))
    )
    out = await client.list_current_tenants(FAC)
    assert out["tenants"][0]["id"] == TENANT
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_search_tenants_by_account_code(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants/search").mock(
        return_value=httpx.Response(200, json=_meta_ok({"tenants": [{"id": TENANT}]}))
    )
    out = await client.search_tenants(FAC, account_code="ACC-001")
    assert out["tenants"][0]["id"] == TENANT
    assert "account_code=ACC-001" in str(route.calls[0].request.url)


@pytest.mark.asyncio
async def test_search_tenants_rejects_both_args(client: StoredgeClient) -> None:
    with pytest.raises(StoredgeAPIError) as exc_info:
        await client.search_tenants(
            FAC, account_code="X", phone_number="5551212"
        )
    assert "exactly one" in str(exc_info.value)


@pytest.mark.asyncio
@respx.mock
async def test_get_tenant(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants/{TENANT}").mock(
        return_value=httpx.Response(
            200, json=_meta_ok({"tenant": {"id": TENANT, "first_name": "Alex"}})
        )
    )
    out = await client.get_tenant(FAC, TENANT)
    assert out["tenant"]["id"] == TENANT
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_get_tenant_404_raises_not_found(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants/{TENANT}").mock(
        return_value=httpx.Response(404, json=_meta_err(404, 9, "Not Found"))
    )
    with pytest.raises(StoredgeNotFoundError) as exc_info:
        await client.get_tenant(FAC, TENANT)
    assert exc_info.value.error_code == "9"


@pytest.mark.asyncio
@respx.mock
async def test_get_tenant_ledgers(client: StoredgeClient) -> None:
    respx.get(
        f"https://api.storedgefms.com/v1/{FAC}/tenants/{TENANT}/ledgers"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"ledgers": []})))
    out = await client.get_tenant_ledgers(FAC, TENANT)
    assert out["ledgers"] == []


@pytest.mark.asyncio
@respx.mock
async def test_get_tenant_notes(client: StoredgeClient) -> None:
    respx.get(
        f"https://api.storedgefms.com/v1/{FAC}/tenants/{TENANT}/notes"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"notes": []})))
    out = await client.get_tenant_notes(FAC, TENANT)
    assert out["notes"] == []


@pytest.mark.asyncio
@respx.mock
async def test_update_tenant_uses_patch(client: StoredgeClient) -> None:
    route = respx.patch(
        f"https://api.storedgefms.com/v1/{FAC}/tenants/{TENANT}"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"tenant": {"id": TENANT}})))
    await client.update_tenant(FAC, TENANT, body={"tenant": {"first_name": "New"}})
    assert route.call_count == 1
    body = route.calls[0].request.content
    assert b'"first_name"' in body
    assert b'"New"' in body
    # Authorization header should be OAuth 1.0 with oauth_body_hash
    auth = route.calls[0].request.headers.get("authorization", "")
    assert auth.startswith("OAuth ")
    assert "oauth_body_hash=" in auth
    assert "oauth_signature=" in auth


# --- Units -----------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_list_units(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/units").mock(
        return_value=httpx.Response(200, json=_meta_ok({"units": [{"id": UNIT}]}))
    )
    out = await client.list_units(FAC)
    assert out["units"][0]["id"] == UNIT


@pytest.mark.asyncio
@respx.mock
async def test_list_available_units(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/units/available").mock(
        return_value=httpx.Response(200, json=_meta_ok({"units": []}))
    )
    out = await client.list_available_units(FAC)
    assert out["units"] == []
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_get_unit(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/units/{UNIT}").mock(
        return_value=httpx.Response(200, json=_meta_ok({"unit": {"id": UNIT}}))
    )
    out = await client.get_unit(FAC, UNIT)
    assert out["unit"]["id"] == UNIT


@pytest.mark.asyncio
@respx.mock
async def test_list_unit_groups(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/unit_groups").mock(
        return_value=httpx.Response(200, json=_meta_ok({"unit_groups": []}))
    )
    out = await client.list_unit_groups(FAC)
    assert out["unit_groups"] == []


@pytest.mark.asyncio
@respx.mock
async def test_list_unit_types(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/unit_types").mock(
        return_value=httpx.Response(200, json=_meta_ok({"unit_types": []}))
    )
    out = await client.list_unit_types(FAC)
    assert out["unit_types"] == []


# --- Leads -----------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_leads_rejects_unknown_view(client: StoredgeClient) -> None:
    with pytest.raises(StoredgeAPIError) as exc_info:
        await client.list_leads(FAC, view="bogus")
    assert "bogus" in str(exc_info.value)


@pytest.mark.asyncio
@respx.mock
async def test_list_leads_current(client: StoredgeClient) -> None:
    route = respx.get(f"https://api.storedgefms.com/v1/{FAC}/leads/current").mock(
        return_value=httpx.Response(200, json=_meta_ok({"leads": [{"id": LEAD}]}))
    )
    out = await client.list_leads(FAC, view="current")
    assert out["leads"][0]["id"] == LEAD
    assert route.call_count == 1


@pytest.mark.asyncio
@respx.mock
async def test_list_leads_reservations(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/leads/reservations").mock(
        return_value=httpx.Response(200, json=_meta_ok({"leads": []}))
    )
    out = await client.list_leads(FAC, view="reservations")
    assert out["leads"] == []


@pytest.mark.asyncio
@respx.mock
async def test_get_lead_counts(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/leads/counts").mock(
        return_value=httpx.Response(
            200, json=_meta_ok({"counts": {"lead": 12, "reservation": 5}})
        )
    )
    out = await client.get_lead_counts(FAC)
    assert out["counts"]["lead"] == 12
    assert out["counts"]["reservation"] == 5


@pytest.mark.asyncio
@respx.mock
async def test_get_lead(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/leads/{LEAD}").mock(
        return_value=httpx.Response(200, json=_meta_ok({"lead": {"id": LEAD}}))
    )
    out = await client.get_lead(FAC, LEAD)
    assert out["lead"]["id"] == LEAD


@pytest.mark.asyncio
@respx.mock
async def test_create_lead_uses_post(client: StoredgeClient) -> None:
    route = respx.post(f"https://api.storedgefms.com/v1/{FAC}/leads").mock(
        return_value=httpx.Response(
            201, json=_meta_ok({"lead": {"id": "new-lead", "is_reservation": True}})
        )
    )
    out = await client.create_lead(
        FAC, lead={"is_reservation": True, "first_name": "Pat"}
    )
    assert out["lead"]["is_reservation"] is True
    assert route.call_count == 1
    body = route.calls[0].request.content
    # httpx serializes JSON without spaces
    assert b'"is_reservation":true' in body
    assert b'"first_name":"Pat"' in body


@pytest.mark.asyncio
@respx.mock
async def test_update_lead(client: StoredgeClient) -> None:
    respx.patch(f"https://api.storedgefms.com/v1/{FAC}/leads/{LEAD}").mock(
        return_value=httpx.Response(200, json=_meta_ok({"lead": {"id": LEAD}}))
    )
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/leads/{LEAD}").mock(
        return_value=httpx.Response(200, json=_meta_ok({"lead": {"id": LEAD}}))
    )
    await client.update_lead(FAC, LEAD, lead={"follow_up": True})
    out = await client.get_lead(FAC, LEAD)
    assert out["lead"]["id"] == LEAD


# --- Ledgers ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_ledgers_rejects_unknown_view(client: StoredgeClient) -> None:
    with pytest.raises(StoredgeAPIError):
        await client.list_ledgers(FAC, view="bogus")


@pytest.mark.asyncio
@respx.mock
async def test_list_ledgers_current(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/ledgers/current").mock(
        return_value=httpx.Response(200, json=_meta_ok({"ledgers": [{"id": LEDGER}]}))
    )
    out = await client.list_ledgers(FAC, view="current")
    assert out["ledgers"][0]["id"] == LEDGER


@pytest.mark.asyncio
@respx.mock
async def test_get_ledger(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/ledgers/{LEDGER}").mock(
        return_value=httpx.Response(200, json=_meta_ok({"ledger": {"id": LEDGER}}))
    )
    out = await client.get_ledger(FAC, LEDGER)
    assert out["ledger"]["id"] == LEDGER


@pytest.mark.asyncio
@respx.mock
async def test_get_ledger_delinquency(client: StoredgeClient) -> None:
    respx.get(
        f"https://api.storedgefms.com/v1/{FAC}/ledgers/{LEDGER}/delinquency"
    ).mock(
        return_value=httpx.Response(
            200,
            json=_meta_ok(
                {"delinquency": {"overdue_balance_cents": 12500, "days_late": 7}}
            ),
        )
    )
    out = await client.get_ledger_delinquency(FAC, LEDGER)
    assert out["delinquency"]["days_late"] == 7


@pytest.mark.asyncio
@respx.mock
async def test_get_ledger_invoices(client: StoredgeClient) -> None:
    respx.get(
        f"https://api.storedgefms.com/v1/{FAC}/ledgers/{LEDGER}/invoices"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"invoices": []})))
    out = await client.get_ledger_invoices(FAC, LEDGER)
    assert out["invoices"] == []


# --- Insurance -------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_get_insurance_summary(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/insurance/summary").mock(
        return_value=httpx.Response(
            200, json=_meta_ok({"summary": {"enrolled": 95, "declined": 30}})
        )
    )
    out = await client.get_insurance_summary(FAC)
    assert out["summary"]["enrolled"] == 95


@pytest.mark.asyncio
@respx.mock
async def test_get_insurance_activity(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/insurance/activity").mock(
        return_value=httpx.Response(200, json=_meta_ok({"activity": []}))
    )
    out = await client.get_insurance_activity(FAC)
    assert out["activity"] == []


# --- Tasks -----------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_list_tasks(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tasks").mock(
        return_value=httpx.Response(200, json=_meta_ok({"tasks": [{"id": TASK}]}))
    )
    out = await client.list_tasks(FAC)
    assert out["tasks"][0]["id"] == TASK


@pytest.mark.asyncio
@respx.mock
async def test_list_task_categories(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tasks/categories").mock(
        return_value=httpx.Response(200, json=_meta_ok({"categories": []}))
    )
    out = await client.list_task_categories(FAC)
    assert out["categories"] == []


@pytest.mark.asyncio
@respx.mock
async def test_create_task(client: StoredgeClient) -> None:
    respx.post(f"https://api.storedgefms.com/v1/{FAC}/tasks").mock(
        return_value=httpx.Response(201, json=_meta_ok({"task": {"id": "new-task"}}))
    )
    out = await client.create_task(FAC, task={"description": "Sweep A-12"})
    assert out["task"]["id"] == "new-task"


@pytest.mark.asyncio
@respx.mock
async def test_complete_task(client: StoredgeClient) -> None:
    route = respx.put(
        f"https://api.storedgefms.com/v1/{FAC}/tasks/{TASK}/complete"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"task": {"id": TASK}})))
    await client.complete_task(FAC, TASK)
    assert route.call_count == 1


# --- Move-ins / move-outs --------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_list_move_ins(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/move_ins").mock(
        return_value=httpx.Response(200, json=_meta_ok({"move_ins": []}))
    )
    out = await client.list_move_ins(FAC)
    assert out["move_ins"] == []


@pytest.mark.asyncio
@respx.mock
async def test_list_move_outs(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/move_outs").mock(
        return_value=httpx.Response(200, json=_meta_ok({"move_outs": []}))
    )
    out = await client.list_move_outs(FAC)
    assert out["move_outs"] == []


# --- Surcharge + invoices --------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_calculate_surcharge(client: StoredgeClient) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/calculate_surcharge").mock(
        return_value=httpx.Response(
            200, json=_meta_ok({"surcharge_cents": 350})
        )
    )
    out = await client.calculate_surcharge(FAC, amount_cents=12500, card_type="visa")
    assert out["surcharge_cents"] == 350


@pytest.mark.asyncio
@respx.mock
async def test_list_invoices_and_ledgers(client: StoredgeClient) -> None:
    respx.get(
        f"https://api.storedgefms.com/v1/{FAC}/invoices/invoices_and_ledgers"
    ).mock(return_value=httpx.Response(200, json=_meta_ok({"invoices": []})))
    out = await client.list_invoices_and_ledgers(FAC)
    assert out["invoices"] == []


# --- Retry +429 ------------------------------------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_429_with_retry_after_surfaces_rate_limit(
    client: StoredgeClient,
) -> None:
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants").mock(
        return_value=httpx.Response(
            429,
            headers={"retry-after": "1.5"},
            json=_meta_err(429, 0, "Too Many Requests"),
        )
    )
    with pytest.raises(StoredgeRateLimitError) as exc_info:
        await client.list_tenants(FAC)
    assert exc_info.value.retry_after == 1.5


# --- Server: health_check surfaces ToolError -------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_health_check_raises_so_iserror_true() -> None:
    """FastMCP must wrap the raised exception → isError=true on the wire."""
    os.environ["STOREDGE_CONSUMER_KEY"] = "ck-test"
    os.environ["STOREDGE_CONSUMER_SECRET"] = "cs-test"
    os.environ["STOREDGE_FACILITY_ID"] = FAC
    respx.get(f"https://api.storedgefms.com/v1/{FAC}/tenants").mock(
        return_value=httpx.Response(401, json=_meta_err(401, 2, "Invalid OAuth Request"))
    )
    with pytest.raises(ToolError) as exc_info:
        await _storedge_server.mcp.call_tool("health_check", {})
    assert str(exc_info.value)  # proves we raised (not returned a string)


# --- Server: every tool accepts facility_id --------------------------------


@pytest.mark.asyncio
@respx.mock
async def test_server_tools_accept_facility_id_override() -> None:
    """server.py passes the facility_id arg (or env fallback) to the client."""
    os.environ["STOREDGE_CONSUMER_KEY"] = "ck-test"
    os.environ["STOREDGE_CONSUMER_SECRET"] = "cs-test"
    # Deliberately do NOT set STOREDGE_FACILITY_ID to prove the arg wins.

    other_fac = "other-fac-uuid"
    respx.get(f"https://api.storedgefms.com/v1/{other_fac}/units/available").mock(
        return_value=httpx.Response(200, json=_meta_ok({"units": []}))
    )
    out = await _storedge_server.mcp.call_tool(
        "list_available_units", {"facility_id": other_fac}
    )
    # FastMCP returns Sequence[ContentBlock] on success, dict on error.
    if isinstance(out, dict):
        text = json.dumps(out)
    else:
        first = out[0]
        text = first.text if hasattr(first, "text") else str(first)
    assert '"units": []' in text or '"units":[]' in text
