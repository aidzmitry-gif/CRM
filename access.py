"""Server-side deal visibility for CRM employees.

The setting is deliberately independent of a Keycloak role: a role grants a
capability, while ``deal_visibility`` decides whether that capability applies
to the whole CRM department or only the employee's own deals.
"""
from __future__ import annotations

from fastapi import Depends, HTTPException, Request
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from config.settings import get_settings
from core.domain.models import Counterparty
from core.services.auth import has_permission
from core.services.crm_access import CrmAccess as DealAccess
from core.services.crm_access import get_crm_access as get_deal_access
from core.services.crm_access import (
    get_crm_access_for_user as get_deal_access_for_user,
)
from core.services.crm_owners import resolve_crm_owner
from modules.sales.models import CallLog, Deal, DealTask, DealTaskCrmLink


async def lock_current_deal_writer(session, core, claimed_user, deal):
    """Recheck a persisted CRM writer after the caller has locked the deal."""
    from modules.sales.catalog_price_access import (
        CatalogPriceAuthorizationError,
        _current_sales_identity,
    )

    try:
        account, user = await _current_sales_identity(
            session, claimed_user, auth_mode=get_settings().auth_mode, user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
    if not has_permission(core, user, "sales.deal.write"):
        raise HTTPException(403, "Недостаточно прав: sales.deal.write")
    access = await get_deal_access_for_user(session, user)
    if access.own_only and deal.owner_id != access.employee_id:
        raise HTTPException(404, "Сделка не найдена")
    return account, user, access


def scope_deals(stmt, access: DealAccess):
    """Append the server-side owner predicate for a list/aggregate query."""
    return stmt.where(Deal.owner_id == access.employee_id) if access.own_only else stmt


def unique_counterparty_names():
    """Keep the same fail-closed name resolution as deal contact endpoints."""
    return select(Counterparty.name).group_by(Counterparty.name).having(
        func.count(Counterparty.id) == 1,
    ).correlate(None)


def scope_counterparties(stmt, access: DealAccess):
    if not access.own_only:
        return stmt
    owned_legacy = scope_deals(select(Deal.id).where(Deal.crm_client_id.is_(None)), access)
    return stmt.where(owned_legacy.where(counterparty_matches_legacy_deal()).exists())


def counterparty_matches_legacy_deal():
    return or_(
        Deal.counterparty_id == Counterparty.id,
        and_(
            Deal.counterparty_id.is_(None), Deal.counterparty == Counterparty.name,
            Counterparty.name.in_(unique_counterparty_names()),
        ),
    )


def scope_calls(stmt, access: DealAccess):
    """Linked calls follow deal scope; unlinked calls require a confirmed owner."""
    if not access.own_only:
        return stmt
    own_deals = scope_deals(select(Deal.id), access)
    return stmt.where(or_(
        CallLog.deal_id.in_(own_deals),
        and_(CallLog.deal_id.is_(None), CallLog.owner_id == access.employee_id),
    ))


def scope_tasks(stmt, access: DealAccess):
    """Only own deals or truly unbound self-assigned tasks are visible."""
    if not access.own_only:
        return stmt
    own_deals = scope_deals(select(Deal.id), access)
    any_link = select(DealTaskCrmLink.task_id)
    own_link = select(DealTaskCrmLink.task_id).where(
        DealTaskCrmLink.deal_id.in_(own_deals)
    )
    return stmt.where(or_(
        DealTask.deal_id.in_(own_deals),
        DealTask.id.in_(own_link),
        and_(
            DealTask.deal_id.is_(None),
            DealTask.assignee_id == access.employee_id,
            ~DealTask.id.in_(any_link),
        ),
    ))


async def visible_call_or_404(session: AsyncSession, call_id: int, access: DealAccess) -> CallLog:
    call = (await session.execute(scope_calls(select(CallLog).where(CallLog.id == call_id), access))).scalar_one_or_none()
    if call is None:
        raise HTTPException(status_code=404, detail="Звонок не найден")
    return call


async def locked_call_for_write(
    session: AsyncSession, call_id: int, access: DealAccess, target_deal_id: int | None = None,
) -> CallLog:
    """Keep call assignment and both deal owners stable until the caller commits."""
    call = (await session.execute(
        select(CallLog).where(CallLog.id == call_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalar_one_or_none()
    if call is None:
        raise HTTPException(status_code=404, detail="Звонок не найден")
    deal_ids = {value for value in (call.deal_id, target_deal_id) if value is not None}
    if deal_ids:
        await session.execute(
            select(Deal).where(Deal.id.in_(deal_ids)).order_by(Deal.id).with_for_update()
            .execution_options(populate_existing=True)
        )
    if call.deal_id is not None:
        await visible_deal_or_404(session, call.deal_id, access)
    elif access.own_only and call.owner_id != access.employee_id:
        raise HTTPException(status_code=404, detail="Звонок не найден")
    if target_deal_id is not None:
        await visible_deal_or_404(session, target_deal_id, access)
    return call


async def visible_deal_or_404(
    session: AsyncSession, deal_id: int, access: DealAccess, *, lock: bool = False
) -> Deal:
    stmt = select(Deal).where(Deal.id == deal_id)
    if lock:
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
    deal = (await session.execute(scope_deals(stmt, access))).scalar_one_or_none()
    if deal is None:
        # 404 deliberately does not reveal that another department member owns it.
        raise HTTPException(status_code=404, detail="Сделка не найдена")
    return deal


async def visible_deal_or_none(
    session: AsyncSession, deal_id: int, access: DealAccess
) -> Deal | None:
    """Return a visible deal without changing legacy empty-list contracts.

    Read-only collection endpoints historically return an empty list when the
    requested deal does not exist. Callers may use this helper for that
    compatibility case; an ``own`` caller still receives no foreign row.
    Mutating and direct-object endpoints must keep using ``visible_deal_or_404``.
    """

    stmt = select(Deal).where(Deal.id == deal_id)
    return (await session.execute(scope_deals(stmt, access))).scalar_one_or_none()


def require_owner_assignment(access: DealAccess, owner_id: int | None) -> int | None:
    """Prevent an own-scope employee from assigning a deal to another person."""
    if access.own_only:
        if owner_id not in (None, access.employee_id):
            raise HTTPException(status_code=403, detail="Нельзя назначить чужого владельца сделки")
        return access.employee_id
    return owner_id


async def resolve_owner_assignment(
    session: AsyncSession, access: DealAccess, owner_id: int | None, *, repair: bool = False,
) -> tuple[int | None, str | None]:
    """Return a real active CRM employee identity for a new assignment.

    ``owner`` remains a legacy display field only.  It is derived from the
    authoritative local account and never used for visibility predicates.
    """
    assigned_id = require_owner_assignment(access, owner_id)
    if assigned_id is None:
        return None, None
    assigned = await resolve_crm_owner(session, employee_id=assigned_id, lock=repair)
    if repair:
        from modules.hr.models import Employee

        active = await session.scalar(select(Employee.id).where(
            Employee.id == assigned_id, Employee.status == "active",
        ).with_for_update(read=True))
        if active is None:
            raise HTTPException(422, detail={
                "code": "crm_deal_identity_required", "message": "Выберите действующего сотрудника CRM",
            })
    return assigned.employee_id, assigned.full_name


# An own-scope request reaches only endpoints that explicitly call
# ``visible_deal_or_404`` or apply ``scope_deals``. New Sales endpoints are denied
# automatically. Shared references can opt in if they contain no deal data.
_OWN_ROUTE_NAMES = frozenset(
    {
        "board",
        "pipeline_stage_observations",
        "shipping_association_preview", "shipping_association_confirm", "shipping_envelope_prepare",
        "pipeline_analytics",
        "pipeline_stage_metrics",
        "list_deals",
        "list_funnels",
        "list_stages",
        "loss_reasons",
        "get_deal",
        "deal_handoff",
        "preview_deal_funnel_transition",
        "update_funnel_transition_task_deadline",
        "deal_catalog_price_context",
        "update_deal_catalog_price_context_v2",
        "update_deal",
        "create_deal",
        "list_skus",
        "catalog_availability",
        "price_info",
        "deal_margin",
        "deal_margin_reconcile",
        "pipeline_margin_forecast",
        "lose_deal",
        "win_deal", "win_deal_in_stage",
        "get_win_command_context", "post_win_command", "get_win_command_receipt",
        "post_deal_next_step_task_command", "get_deal_next_step_task_receipt",
        "post_deal_task_create_command", "get_deal_task_create_command_receipt",
        "get_deal_task_create_context",
        "get_deal_task_participants",
        "resolve_next_step_wall_time",
        "get_win_intent_read_context", "discover_win_intents",
        "deal_history",
        "deal_field_history",
        "get_deal_stage_undo_context",
        "undo_deal_stage",
        "deal_timeline_comments",
        "list_deal_timeline_comment_attachments",
        "download_deal_timeline_comment_attachment",
        "list_lead_tasks",
        "list_tasks",
        "list_all_tasks",
        "create_task",
        "update_task",
        "list_deal_items",
        "get_deal_item_request",
        "get_saved_call_item_request",
        "repeat_last_order",
        "repeat_order_context",
        "create_repeat_order",
        "add_deal_item",
        "add_catalog_deal_item_v2",
        "add_saved_call_deal_item",
        "reselect_deal_item_catalog_price",
        "reselect_deal_item_origin_selection",
        "update_deal_item",
        "delete_deal_item",
        "list_contacts",
        "list_crm_clients",
        "create_crm_client", "get_crm_client", "crm_client_owners",
        "get_counterparty_responsible",
        "counterparty_relationships",
        "list_crm_client_contacts", "add_crm_client_contact", "primary_crm_client_contact", "list_crm_client_deals", "list_crm_client_documents",
        "list_crm_contacts",
        "get_sales_work_queue",
        "preview_sales_work_continuation",
        "get_sales_work_history",
        "get_sales_work_drafts",
        "put_sales_work_draft",
        "undo_work_contact",
        "undo_work_refusal",
        "add_contact",
        "set_primary_contact",
        "list_chats",
        "search_chats",
        "list_documents",
        "list_contract_templates",
        "list_contract_invoice_options",
        "create_document",
        "preview_invoice",
        "preview_invoice_v2",
        "issue_invoice_v2",
        "reconcile_invoice_issuance_v2",
        "issue_invoice_v3",
        "reconcile_invoice_issuance_v3",
        "reconcile_invoice_issuance",
        "preview_issued_invoice_reservation",
        "reserve_issued_invoice",
        "reconcile_late_reservation",
        "prepare_contract", "revise_document", "update_document_draft", "document_field_history", "issue_document",
        "decide_document", "render_document", "document_snapshot", "render_package",
        "render_saved_package", "send_package", "preview_document",
        "list_messages",
        "list_calls", "get_call", "call_comment", "call_result", "call_link_deal", "call_deal_creation_context",
        "calls_stream",
        "create_message",
        "mark_messages_read",
        "ai_draft_reply",
        "ai_assist",
    }
)


async def deny_unscoped_own_routes(
    request: Request, access: DealAccess = Depends(get_deal_access)
) -> None:
    if not access.own_only:
        return
    route = request.scope.get("route")
    if getattr(route, "name", "") not in _OWN_ROUTE_NAMES:
        raise HTTPException(status_code=403, detail="Этот раздел недоступен при личной видимости сделок")
