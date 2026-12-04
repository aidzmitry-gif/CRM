"""HTTP-API модуля Sales. Монтируется ядром под префиксом ``/sales``."""
from __future__ import annotations

import asyncio
import calendar
import hashlib
import html
import json
import math
import os
import re
from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Literal
from urllib.parse import quote
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, Header, HTTPException, Path, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    ValidationError,
    model_validator,
)
from sqlalchemy import String, and_, cast, delete, func, literal, or_, select, text, tuple_
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from config.access import is_super
from core.db.errors import TRANSACTION_RETRY_DETAIL, is_retryable_transaction_error
from core.domain.bitrix_card_contact import BitrixCardContactLink
from core.domain.installation import (
    CrmDirectDealIntake,
    CrmRepeatOrderSource,
    CrmWorkIntake,
    PlatformInstallation,
)
from core.domain.models import (
    Approval,
    AuditLog,
    Contact,
    Counterparty,
    CounterpartyAlias,
    OutboxEvent,
    Sku,
    User,
)
from core.domain.reference import NomenclatureCategory
from core.runtime.core import Core
from core.runtime.deps import get_core, get_session
from core.services import sku_master
from core.services.approvals import ApprovalOut, ApprovalRequest
from core.services.auth import (
    CurrentUser,
    EffectiveIdentityLookupError,
    can_edit_global_sales_stages,
    get_current_user,
    get_settings,
    has_permission,
    require_permission,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from core.services.installation_settings import current_instance
from core.services.price_cost import ItemPriceCost
from modules.sales import call_deal_creation, timeline_storage
from modules.sales import calls as call_notes
from modules.sales import client_contacts as crm_contacts
from modules.sales import clients as crm_clients
from modules.sales import documents as originals
from modules.sales import invoice_issuance as erp_issuance
from modules.sales._money_words import money_words
from modules.sales.access import (
    DealAccess,
    counterparty_matches_legacy_deal,
    deny_unscoped_own_routes,
    get_deal_access,
    get_deal_access_for_user,
    lock_current_deal_writer,
    locked_call_for_write,
    require_owner_assignment,
    resolve_owner_assignment,
    scope_calls,
    scope_counterparties,
    scope_deals,
    scope_tasks,
    visible_call_or_404,
    visible_deal_or_404,
    visible_deal_or_none,
)
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.ai import (
    call_script_hint,
    classify_objection,
    draft_reply,
    next_step,
    objection_hint,
    static_call_script,
    summarize,
)
from modules.sales.catalog_price_context import (
    authorize_deal_price_identity,
    deal_edit_token,
    read_deal_catalog_price_context,
    validate_deal_price_currency,
)
from modules.sales.catalog_price_models import CatalogPriceVersionRow
from modules.sales.catalog_price_routes import PrivateNoStoreRoute, _ascii_integer
from modules.sales.catalog_price_store import current_price
from modules.sales.catalog_price_store import snapshot as snapshot_catalog_price
from modules.sales.catalog_pricing import (
    CatalogPriceVersion,
    PriceContractError,
    bind_price_version,
    calculate_gross_line,
)
from modules.sales.chat_search import ChatSearchPage, scope_chat_deals, search_chat_archive
from modules.sales.crm_deal_rules import (
    read_deal_card_rules,
    renew_funnel_step_deadline,
    renewable_funnel_step_task,
    require_deal_rules,
)
from modules.sales.current_step import current_step_task_id, step_sources_available
from modules.sales.deal_field_events import emit_ship_deadline
from modules.sales.events import (
    _WIN_COST_SELECTION,
    _WIN_GROSS_BASIS,
    _WIN_GROSS_FORMULA,
    DEAL_REOPENED_EVENT,
    _handoff_deal_id,
    _win_snapshot_gross_result,
)
from modules.sales.invoice_late_reservation import (
    LateReservationInput,
    LateReservationPreviewInput,
    LateReservationReconcileOut,
    preview_later,
    reconcile_later,
    reserve_later,
)
from modules.sales.kpi_facts import (
    BOARD_EXTRA_TARGETS,
    OPERATIONAL_KPI_KEYS,
    compute_operational_kpi_facts,
)
from modules.sales.meeting_step import (
    MEETING_STAGE,
    MEETING_STEP_CHANGED,
    adopt_new_meeting,
    apply_meeting_step,
    bind_meeting_step,
    current_meeting_binding,
    next_meeting,
    step_from_meeting,
    update_bound_meeting_step,
)
from modules.sales.models import (
    Activity,
    CompanyBranding,
    ContractTemplate,
    CrmTimelineAttachment,
    CrmTimelineComment,
    Deal,
    DealDocument,
    DealItem,
    DealNextStepTaskReceipt,
    DealStageEvent,
    DealTask,
    DealTaskCreateReceipt,
    DealTaskCrmLink,
    DealWinIntent,
    DealWinReceipt,
    DocumentPackage,
    KpiTarget,
    LossReason,
    Message,
    PlanItem,
    PlanTarget,
    PriceQuote,
    Stage,
)
from modules.sales.next_step_wall_time import (
    WallTimeResolutionError,
    resolve_minsk_wall_time,
)
from modules.sales.origin_read_access import (
    OriginHistoryNoStoreRoute,
    authorize_origin_command_actor,
    authorize_origin_command_warehouses,
    authorize_origin_read_context,
    authorize_origin_read_warehouses,
    capture_warehouse_name_plan,
    lock_origin_command_organizations,
    lock_warehouse_name_plan,
    require_warehouse_names,
    verify_warehouse_name_plan,
)
from modules.sales.party_identity import (
    confirmed_document_buyer_id,
    party_for_contract,
    party_for_deal,
    prepare_missing_card_party,
    prepare_party_change,
)
from modules.sales.repository import DealRepository, record_stage
from modules.sales.schemas import (
    ActivityCreate,
    AiAssistRequest,
    AiDraftOut,
    AiTextOut,
    BoardDealCreate,
    BoardDealRead,
    BoardDeferredContact,
    BoardInvoiceAmount,
    BoardOrganizationScope,
    BoardOut,
    BrandingIn,
    BrandingOut,
    CalcDefaultsOut,
    CallCommentIn,
    CallDealCreationContextOut,
    CallDealCreationContextV2Out,
    CallLinkDealIn,
    CallOut,
    CallResultIn,
    CallScriptOut,
    CatalogDealItemCreateV2,
    ChatOut,
    CommittedRowOut,
    ContactCreate,
    ContactOut,
    ContractInvoiceOptions,
    ContractPrepareIn,
    ContractTemplateCreate,
    ContractTemplateOut,
    CounterpartyRef,
    CrmContactOut,
    CurrentStepTaskOut,
    DealBoardCreationScope,
    DealCardStepCommand,
    DealCardStepContextOut,
    DealCardStepReceiptOut,
    DealCatalogPriceContextOut,
    DealCatalogPriceCurrencyPatchV2,
    DealCatalogPriceCurrencyPatchV2Out,
    DealCreate,
    DealCrmContactOut,
    DealDetailOut,
    DealDocumentListOut,
    DealEditResult,
    DealExpectedTransition,
    DealFunnelTaskDeadlineUpdate,
    DealFunnelTransitionPreview,
    DealHandoffOut,
    DealItemCatalogContext,
    DealItemCatalogPriceOut,
    DealItemCatalogReselect,
    DealItemCreate,
    DealItemHistoricalOriginal,
    DealItemOriginMetadataRow,
    DealItemOriginReselect,
    DealItemOriginSelectionIn,
    DealItemOriginSelectionOut,
    DealItemOriginSelectionSnapshot,
    DealItemOriginWarehouseSnapshot,
    DealItemOut,
    DealItemRepeatRequestReceiptOut,
    DealItemRequestReceiptOut,
    DealItemUpdate,
    DealMarginOut,
    DealNextStepTaskCommandIn,
    DealNextStepTaskCommandV2,
    DealNextStepTaskCommandV3,
    DealNextStepTaskContextV2Out,
    DealNextStepTaskContextV3Out,
    DealNextStepTaskReceiptOut,
    DealNextStepTaskReceiptV2Out,
    DealNextStepTaskReceiptV3Out,
    DealNextStepTaskReconcileOut,
    DealRead,
    DealStageUndoCandidateOut,
    DealStageUndoContextOut,
    DealStageUndoIn,
    DealStageUndoOut,
    DealTaskCreateCommandV1,
    DealTaskCreateContextV1Out,
    DealTaskCreateReconcileOutV1,
    DealTaskCreateResultV1,
    DealUpdate,
    DealWinCommandIn,
    DealWinContextOut,
    DealWinIntentDiscoverOut,
    DealWinIntentOwnOut,
    DealWinIntentReadContextOut,
    DealWinReceiptOut,
    DealWinReconcileOut,
    DealWinStageIn,
    DocumentCreate,
    DocumentDecision,
    DocumentDraftUpdate,
    DocumentOut,
    DocumentRevision,
    FunnelOut,
    HandoffItem,
    InvoiceCreate,
    InvoiceIssuanceReconcileIn,
    InvoiceIssuanceReconcileOut,
    InvoiceIssuanceV2In,
    InvoiceIssuanceV3In,
    InvoiceIssuanceV3Out,
    InvoiceIssuanceV3ReconcileOut,
    InvoiceIssueInput,
    InvoicePreviewInput,
    InvoicePreviewV2In,
    JournalRowOut,
    KpiOut,
    LeadTaskOut,
    LoseRequest,
    LossReasonOut,
    MarginForecastOut,
    MarginLine,
    MarginReconcileOut,
    MessageCreate,
    MessageHistoryOut,
    MessageOut,
    ObjectionReplyIn,
    ObjectionReplyOut,
    PackagePrepare,
    PackageSentOut,
    PipelineAnalyticsOut,
    PlanDecisionIn,
    PlanItemIn,
    PlanItemOut,
    PlanReopenIn,
    PlanSourcesOut,
    PlanTargetIn,
    PlanTargetOut,
    PriceInfo,
    PriceQuoteCreate,
    RegularRowOut,
    RepeatCatalogContextOut,
    RepeatDealIdentity,
    RepeatSourceItem,
    SalesWorkContactCommand,
    SalesWorkContactContextOut,
    SalesWorkContactReceiptOut,
    SavedCallDealItemCreate,
    SavedCallItemRequestReceiptOut,
    SkuOut,
    StageAnalytics,
    StageBoard,
    StageCreate,
    StageEventOut,
    StageMetric,
    StageMetricsOut,
    StageOut,
    StageUpdate,
    StrictCallCommentIn,
    TaskCreate,
    TaskCrmLinkOut,
    TaskListOut,
    TaskOut,
    TaskParticipantPage,
    TaskPlan,
    TaskUpdate,
    TelephonyEventIn,
    TimelineAttachmentOut,
    TimelineCommentOut,
    deal_item_edit_token,
    deal_item_origin_selection_digest,
)
from modules.sales.shipping_producer import router as shipping_router
from modules.sales.stages import (
    DEFAULT_FUNNEL,
    FUNNELS,
    INCOMING_DEAL_STAGE,
    ORGANIZATION_STAGE_PREFIX,
    PROBABILITY_BY_STAGE,
    active_stage_catalog,
    canonical_stages,
    global_stage_filter,
    lock_stage_catalog,
    require_incoming_deal_stage,
    seed_empty_sqlite_stage_catalog,
    stage_scope_filter,
)
from modules.sales.stages import (
    active_board_stages as _board_stages,
)
from modules.sales.tender_submission import (
    PROTECTED_STAGES,
    guard_tender_stage,
    tender_submission_required,
)
from modules.sales.work_drafts import (
    SalesWorkDraftContext,
    SalesWorkDraftVersion,
    get_sales_work_drafts,
    put_sales_work_draft,
)
from modules.sales.work_intake import (
    card_intake_organization,
    deal_stage_organization,
    require_transition_stage_organization,
    resolve_card_step_scope,
)
from modules.sales.work_intake import (
    require_crm_board_member as _require_crm_board_member,
)
from modules.sales.work_intake import (
    stage_organization_for_actor as _stage_organization_for_actor,
)
from modules.sales.work_queue import (
    SalesWorkHistoryPage,
    SalesWorkQueuePage,
    get_sales_work_history,
    get_sales_work_queue,
    preview_sales_work_continuation,
)
from modules.sales.work_refusal import undo_work_refusal
from modules.sales.work_undo import WorkContactUndoResult, undo_work_contact

router = APIRouter(tags=["sales"], dependencies=[Depends(deny_unscoped_own_routes)])
router.include_router(shipping_router)
router.include_router(crm_clients.router)
router.include_router(crm_contacts.router)


class _TimelineAttachmentStreamingResponse(StreamingResponse):
    """Stream one already-verified private snapshot and always close its handle."""

    def __init__(self, snapshot, **kwargs):
        self._snapshot = snapshot
        super().__init__(self._chunks(snapshot), **kwargs)

    @staticmethod
    def _chunks(snapshot):
        while chunk := snapshot.read(timeline_storage.STREAM_CHUNK_BYTES):
            yield chunk

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._snapshot.close()


# Лиды (вход воронки) — отдельный роутер. Монтируется и на /leads (фронт бьёт туда), и на
# /sales/leads (back-compat). Полный вынос в modules/leads — Шаг 2 ТЗ принятия выноса лидов.
leads_router = APIRouter(tags=["leads"])

# Префикс номера и человекочитаемое название документа по типу.
DOC_NUMBER_PREFIX = {"invoice": "СЧ", "contract": "ДГ", "order": "ЗК"}
DOC_TITLES = {"invoice": "Счёт", "contract": "Договор", "order": "Заказ"}
# Типы документов, требующие согласования до выпуска в ERP (договор → юрист, ч.4).
REQUIRES_APPROVAL = {"contract"}
# Типы документов, резервирующие складские остатки при проведении (счёт и заказ, SALES-51).
RESERVES_STOCK = {"invoice", "order"}
# План/факт по периодам (sales-34): окно факта (дней) и множитель плана (рабочих дней).
PERIOD_DAYS = {"day": 1, "week": 7, "month": 30, "quarter": 90, "year": 365}
PERIOD_MULT = {"day": 1, "week": 5, "month": 22, "quarter": 65, "year": 250}
# Конструктор месячного плана продавца: месяц — строго "YYYY-MM" (plan-sources/plan-items).
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def _deal_weight(deal: Deal, prob_by_stage: dict[str, int] | None = None) -> float:
    """Взвешенная сумма сделки: amount × вероятность (своя или дефолт стадии).

    ``prob_by_stage`` — карта стадия→вероятность из редактируемой таблицы стадий; нет →
    канон ``PROBABILITY_BY_STAGE`` (фолбэк до материализации таблицы).
    """
    defaults = prob_by_stage if prob_by_stage is not None else PROBABILITY_BY_STAGE
    p = deal.probability if deal.probability is not None else defaults.get(deal.stage, 0)
    return float(deal.amount) * p / 100


def _utcnow() -> datetime:
    # наивный UTC — единообразно для SQLite и PostgreSQL
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _task_naive_utc(value: datetime | None) -> datetime | None:
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _month_bounds(month: str) -> tuple[date, date]:
    """Валидировать ``month`` ("YYYY-MM") и вернуть (первый, последний день месяца).

    422 на кривом формате — используется и ``GET /plan-sources``, и ``PUT /plan-items``
    (конструктор месячного плана продавца).
    """
    if not MONTH_RE.match(month):
        raise HTTPException(status_code=422, detail="month должен быть в формате YYYY-MM")
    year, mon = (int(p) for p in month.split("-"))
    return date(year, mon, 1), date(year, mon, calendar.monthrange(year, mon)[1])


def _parse_ddmmyyyy(value: str | None) -> date | None:
    """Безопасный парсинг даты сделки ("dd.mm.yyyy") — None на пустом/мусорном значении."""
    if not value:
        return None
    try:
        return datetime.strptime(value, "%d.%m.%Y").date()
    except ValueError:
        return None


_OPEN_TASK_STATUSES = ("open", "in_progress", "awaiting_control", "postponed")


def _task_overdue(status: str, due_at: datetime | None) -> bool:
    return status in _OPEN_TASK_STATUSES and due_at is not None and _task_naive_utc(due_at) < _utcnow()


def _task_out(
    task: DealTask,
    links: list[DealTaskCrmLink] | None = None,
    visible_deal_ids: set[int] | None = None,
    plan: dict | None = None,
) -> TaskOut:
    """Представление задачи с вычисляемым флагом просрочки (SALES-41)."""
    all_links = links or []
    safe_links = [
        link for link in all_links
        if visible_deal_ids is None or link.deal_id in visible_deal_ids
    ]
    return TaskOut(
        id=task.id,
        deal_id=(task.deal_id if visible_deal_ids is None or task.deal_id in visible_deal_ids else None),
        title=task.title,
        kind=task.kind,
        description=task.description,
        description_in_bbcode=task.description_in_bbcode,
        source_responsible_id=task.source_responsible_id,
        source_status_code=task.source_status_code,
        assignee_id=task.assignee_id,
        due_at=task.due_at,
        status=task.status,
        result=task.result,
        plan=plan,
        overdue=_task_overdue(task.status, task.due_at),
        imported=task.source_ref is not None,
        crm_links=[TaskCrmLinkOut.model_validate({
            "ordinal": link.ordinal,
            "raw_binding": link.raw_binding,
            "entity_type": link.entity_type,
            "source_id": link.source_id,
            "deal_id": link.deal_id,
        }) for link in safe_links],
        hidden_link_count=len(all_links) - len(safe_links),
    )


async def _task_out_many(
    session: AsyncSession, tasks: list[DealTask], access: DealAccess
) -> list[TaskOut]:
    if not tasks:
        return []
    from modules.sales.task_plan import read_task_plans

    links = (
        await session.execute(
            select(DealTaskCrmLink)
            .where(DealTaskCrmLink.task_id.in_([task.id for task in tasks]))
            .order_by(DealTaskCrmLink.task_id, DealTaskCrmLink.ordinal)
        )
    ).scalars().all()
    by_task: dict[int, list[DealTaskCrmLink]] = defaultdict(list)
    for link in links:
        by_task[link.task_id].append(link)
    visible_deal_ids = None
    if access.own_only:
        candidate_ids = (
            {task.deal_id for task in tasks if task.deal_id is not None}
            | {link.deal_id for link in links if link.deal_id is not None}
        )
        visible_deal_ids = set((await session.execute(
            scope_deals(select(Deal.id).where(Deal.id.in_(candidate_ids)), access)
        )).scalars()) if candidate_ids else set()
    plans = await read_task_plans(session, {
        task.id for task in tasks if task.source_ref is None
        and (visible_deal_ids is None or task.deal_id in visible_deal_ids)
    }, access)
    return [
        _task_out(task, by_task.get(task.id, []), visible_deal_ids, plans.get(task.id))
        for task in tasks
    ]


async def _task_list_out(session: AsyncSession, stmt, access: DealAccess, *, current_step_id=None) -> list[TaskListOut]:
    from modules.hr.models import Employee
    from modules.sales.next_step_command import SALES_TASK_EDITED
    from modules.sales.task_plan import read_task_participant_names

    receipt = DealNextStepTaskReceipt
    ordinary_created = _ordinary_task_created()
    is_current_step = DealTask.id == current_step_id if current_step_id is not None else literal(False)
    rows = (await session.execute(
        stmt.add_columns(Employee.full_name, receipt.original_result["task"]["due_at"].as_string(),
                         receipt.task_id, ordinary_created, is_current_step)
        .outerjoin(Employee, Employee.id == DealTask.assignee_id)
        .outerjoin(receipt, and_(receipt.task_id == DealTask.id, receipt.deal_id == DealTask.deal_id))
    )).all()
    tasks = await _task_out_many(session, [row[0] for row in rows], access)
    participant_names = await read_task_participant_names(session, tasks, access)
    standalone = {
        task.id for task, (_, _, _, next_step_id, created, _) in zip(tasks, rows)
        if task.kind != "meeting" and not task.imported and next_step_id is None and (task.plan is not None or created)
    }
    step_dates = {
        f"task:{task.id}": (task, recorded_due)
        for task, (_, _, recorded_due, next_step_id, _, _) in zip(tasks, rows)
        if task.deal_id is not None and not task.imported and next_step_id is not None
    }
    latest_due_edits = {}
    if step_dates:
        for ref, confirmed_due in await session.execute(select(
            AuditLog.entity_ref, AuditLog.detail["confirmed_due_at"].as_string(),
        ).where(
            AuditLog.entity_ref.in_(list(step_dates)), AuditLog.action == SALES_TASK_EDITED,
            AuditLog.detail["changed_fields"].as_string().contains('"due_at"'),
        ).order_by(AuditLog.id.desc())):
            latest_due_edits.setdefault(ref, confirmed_due)
    confirmed = set()
    for ref, (task, recorded_due) in step_dates.items():
        # A legacy edit has no time-zone evidence, even if it restores an earlier value.
        value = latest_due_edits.get(ref, recorded_due)
        if not isinstance(value, str):
            continue
        try:
            due = datetime.fromisoformat(value)
            if due.utcoffset() is not None and _task_naive_utc(task.due_at) == _task_naive_utc(due):
                confirmed.add(task.id)
        except (ValueError, OverflowError):
            continue
    canceled_refs = [
        f"task:{task.id}" for task in tasks
        if task.id in standalone and task.status == "canceled"
    ]
    cancellations = {}
    if canceled_refs:
        for ref, actor, at, name in await session.execute(select(
            AuditLog.entity_ref, AuditLog.actor, AuditLog.ts, AuditLog.detail["actor_name"].as_string(),
        ).where(
            AuditLog.entity_ref.in_(canceled_refs), AuditLog.action == SALES_TASK_EDITED,
            AuditLog.detail["status_after"].as_string() == "canceled",
        ).order_by(AuditLog.id.desc())):
            cancellations.setdefault(ref, {"canceled_by": name or actor, "canceled_at": at})
    return [
        TaskListOut(**task.model_dump(), assignee_name=(name or "").strip() or None,
                    next_step_due_confirmed=task.id in confirmed,
                    is_current_next_step=current is True,
                    standalone_task=task.id in standalone,
                    participant_names=participant_names.get(task.id, {}),
                    **cancellations.get(f"task:{task.id}", {}))
        for task, (_, name, _, _, _, current) in zip(tasks, rows)
    ]


def _ordinary_task_created():
    return select(DealTaskCreateReceipt.task_id).where(
        DealTaskCreateReceipt.task_id == DealTask.id, DealTaskCreateReceipt.deal_id == DealTask.deal_id,
    ).correlate(DealTask).exists()


async def _deal_stock_items(session: AsyncSession, deal_id: int) -> list[dict]:
    """Позиции сделки как ``[{sku_code, qty}]`` для резервирования через складской фасад."""
    rows = (
        await session.execute(select(DealItem).where(DealItem.deal_id == deal_id))
    ).scalars().all()
    if not rows:
        return []
    skus = {
        s.id: s
        for s in (
            await session.execute(select(Sku).where(Sku.id.in_([r.sku_id for r in rows])))
        ).scalars().all()
    }
    return [{"sku_code": skus[r.sku_id].code, "qty": float(r.qty)} for r in rows if r.sku_id in skus]


async def _price_summary(session: AsyncSession, sku_code: str, counterparty: str = "") -> PriceInfo:
    """Сводка цен по SKU (для клиента, если задан): последняя и минимальная цена."""
    query = select(PriceQuote.price).where(PriceQuote.sku_code == sku_code)
    if counterparty:
        query = query.where(PriceQuote.counterparty == counterparty)
    prices = [
        float(p) for p in (await session.execute(query.order_by(PriceQuote.id))).scalars().all()
    ]
    if not prices:
        return PriceInfo(sku_code=sku_code)
    return PriceInfo(sku_code=sku_code, last_price=prices[-1], min_price=min(prices), count=len(prices))


def _catalog_price_projection(
    version: CatalogPriceVersion, *, organization_id: int, sku_id: int,
    selected_on: date, qty: Decimal,
) -> DealItemCatalogPriceOut:
    if (type(version) is not CatalogPriceVersion or version.state != "active"
            or version.organization_id != organization_id or version.sku_id != sku_id
            or type(selected_on) is not date or version.effective_from > selected_on
            or version.gross_unit is None or version.vat_rate is None or version.vat_basis is None):
        raise PriceContractError("Saved catalog selection does not match its immutable price facts")
    gross = calculate_gross_line(
        quantity=format(qty, ".2f"), gross_unit=version.gross_unit, vat_rate=version.vat_rate,
    )
    return DealItemCatalogPriceOut(
        version_id=version.id, content_digest=version.content_digest, revision=version.revision,
        organization_id=version.organization_id, sku_id=version.sku_id, currency=version.currency,
        effective_from=version.effective_from, selected_on=selected_on, state=version.state,
        gross_unit=version.gross_unit, vat_rate=version.vat_rate, vat_basis=version.vat_basis,
        source_evidence=version.source_evidence, algorithm=gross.algorithm,
        net=gross.net_line, tax=gross.tax_line, total=gross.gross_line,
    )


async def _saved_catalog_price_map(
    session: AsyncSession, items: list[DealItem],
) -> dict[int, DealItemCatalogPriceOut]:
    for item in items:
        if (item.catalog_price_version_id is None) != (item.catalog_price_selected_on is None):
            raise HTTPException(409, "Saved catalog selection requires reconciliation")
    bound = [item for item in items if item.catalog_price_version_id is not None]
    if not bound:
        return {}
    # Capture the same already-authorized item values used by the DTO/token.
    # A second item SELECT could mix a newer quantity/binding with that older DTO.
    captured = [(item.id, item.catalog_price_version_id, item.catalog_price_selected_on,
                 item.sku_id, item.qty, item.unit_price) for item in bound]
    rows = (await session.scalars(
        select(CatalogPriceVersionRow)
        .where(CatalogPriceVersionRow.id.in_({item[1] for item in captured}))
        .execution_options(populate_existing=True)
    )).all()
    versions = {row.id: row for row in rows}
    result: dict[int, DealItemCatalogPriceOut] = {}
    for item_id, version_id, selected_on, sku_id, qty, unit_price in captured:
        row = versions.get(version_id)
        if (type(version_id) is not int or type(selected_on) is not date
                or unit_price is not None or row is None or row.id != version_id):
            raise HTTPException(409, "Saved catalog selection requires reconciliation")
        try:
            version = snapshot_catalog_price(row)
            result[item_id] = _catalog_price_projection(
                version, organization_id=version.organization_id, sku_id=sku_id,
                selected_on=selected_on, qty=qty,
            )
        except (PriceContractError, ValueError, TypeError, InvalidOperation) as exc:
            raise HTTPException(409, "Saved catalog selection requires reconciliation") from exc
    if len(result) != len(captured):
        raise HTTPException(409, "Saved catalog selection requires reconciliation")
    return result


def _origin_selection_view(item: DealItem) -> DealItemOriginSelectionOut | None:
    raw = item.origin_selection
    if raw is None:
        return None
    try:
        if not isinstance(raw, dict) or set(raw) != {"snapshot", "selection_digest", "state"}:
            raise ValueError("Saved origin selection shape is invalid")
        snapshot = DealItemOriginSelectionSnapshot.model_validate(raw["snapshot"])
        digest = deal_item_origin_selection_digest(snapshot.model_dump(mode="json"))
        if digest != raw["selection_digest"]:
            raise ValueError("Saved origin selection digest differs")
        state = raw["state"]
        if state not in {"selected", "stale_quantity"} or snapshot.sku_id != item.sku_id:
            raise ValueError("Saved origin selection identity requires reconciliation")
        if Decimal(snapshot.qty) != Decimal(item.qty):
            state = "stale_quantity"
        return DealItemOriginSelectionOut(
            snapshot=snapshot, selection_digest=digest, state=state,
        )
    except (KeyError, TypeError, ValueError, ValidationError, InvalidOperation) as exc:
        raise HTTPException(409, "Сохранённый выбор источника требует сверки") from exc


async def _origin_read_facts(session: AsyncSession, items: list[DealItem]) -> dict | None:
    """Validate and capture only persisted origin facts disclosed by these rows."""
    item_ids = tuple(sorted(item.id for item in items))
    none_ids = tuple(item.id for item in items if item.origin_selection is None)
    if none_ids:
        # JSON literal null also deserializes to Python None, but only SQL NULL is
        # the established legacy/cleared state. Never mistake malformed JSON null
        # for an absent historical selection.
        with session.no_autoflush:
            sql_null_ids = set((await session.scalars(
                select(DealItem.id).where(
                    DealItem.id.in_(none_ids), DealItem.origin_selection.is_(None),
                )
            )).all())
        if sql_null_ids != set(none_ids):
            raise HTTPException(409, "Сохранённый выбор источника требует сверки")
    disclosed: dict[int, tuple[dict, int, str]] = {}
    organizations: set[int] = set()
    warehouses: set[tuple[int, int]] = set()
    for item in items:
        origin = _origin_selection_view(item)
        if origin is None:
            continue
        try:
            quantity = Decimal(str(item.qty))
            valid_quantity = (
                quantity.is_finite() and Decimal("0") < quantity < Decimal("1000000000000")
                and quantity == quantity.quantize(Decimal(".01"))
            )
        except (InvalidOperation, TypeError, ValueError):
            valid_quantity = False
            quantity = Decimal("0")
        if not valid_quantity:
            raise HTTPException(409, "Сохранённый выбор источника требует сверки")
        snapshot = origin.snapshot
        disclosed[item.id] = (
            origin.model_dump(mode="json"), item.sku_id, format(quantity, ".2f"),
        )
        organizations.add(snapshot.organization_id)
        warehouses.update(
            (snapshot.organization_id, group.warehouse_id)
            for group in snapshot.warehouses
        )
    if not disclosed:
        return None
    return {
        "item_ids": item_ids,
        "items": disclosed,
        "organization_ids": tuple(sorted(organizations)),
        "warehouse_pairs": tuple(sorted(warehouses)),
    }


def _historical_origin_read_facts(item: DealItemHistoricalOriginal) -> dict | None:
    origin = item.origin_selection
    if origin is None:
        return None
    snapshot = origin.snapshot
    return {
        "item_ids": (item.id,),
        "items": {item.id: (
            origin.model_dump(mode="json"), item.sku_id,
            format(Decimal(str(item.qty)), ".2f"),
        )},
        "organization_ids": (snapshot.organization_id,),
        "warehouse_pairs": tuple(sorted({
            (snapshot.organization_id, group.warehouse_id)
            for group in snapshot.warehouses
        })),
    }


def _historical_item_result(result) -> DealItemHistoricalOriginal | None:
    if not isinstance(result, dict):
        return None
    try:
        optional_original_fields = {"catalog_price", "origin_selection"}
        original_fields = tuple(
            field for field in DealItemHistoricalOriginal.model_fields
            if field not in optional_original_fields
        )
        historical = {field: result[field] for field in original_fields}
        for field in optional_original_fields:
            if field in result:
                if not isinstance(result[field], dict):
                    raise TypeError(f"stored {field} projection must be an object")
                historical[field] = result[field]
        return DealItemHistoricalOriginal.model_validate(historical)
    except (KeyError, TypeError, ValidationError):
        return None


async def _require_same_origin_read_facts(
    session: AsyncSession, before: dict, items: list[DealItem],
) -> None:
    """Fail closed if a protected line, quantity, snapshot, or state changed while locking."""
    after = await _origin_read_facts(session, items)
    if after is None or after["item_ids"] != before["item_ids"] or after["items"] != before["items"]:
        raise HTTPException(409, "Сохранённый выбор источника изменился; требуется сверка")


async def _lock_origin_read_context(session, request, user, deal_ids: list[int], facts: dict):
    effective_user, employee_id, access, locked_deals = await authorize_origin_read_context(
        session,
        request.app.state.core,
        user,
        facts["organization_ids"],
        deal_ids,
    )
    return effective_user, employee_id, access, locked_deals


async def _require_origin_read_warehouses(session, employee_id: int, facts: dict) -> None:
    await authorize_origin_read_warehouses(
        session, employee_id, facts["warehouse_pairs"],
    )


async def _capture_origin_selection(
    session: AsyncSession, core: Core, organization_id: int, installation_revision: int,
    sku: Sku, quantity: Decimal, selection: DealItemOriginSelectionIn,
    selected_scopes: dict[int, object], *, name_plan,
) -> dict:
    require_warehouse_names(name_plan, (row.warehouse for row in selection.warehouses))
    await verify_warehouse_name_plan(session, name_plan, lock=True)
    accounting = core.services.accounting
    gateway = core.services.wms_reservations
    if accounting is None or gateway is None:
        raise HTTPException(503, "Проверка складского источника недоступна")
    if sum((Decimal(group.qty) for group in selection.warehouses), Decimal("0.00")) != quantity:
        raise HTTPException(409, "Количество выбора источников не совпадает с количеством позиции")
    saved_warehouses = []
    # catalog_origin_choices takes the existing warehouse-name transaction lock.
    # The DTO validator canonicalizes this order to avoid cross-warehouse deadlocks.
    for group in selection.warehouses:
        selected_scope = selected_scopes.get(group.warehouse_id)
        if (selected_scope is None or selected_scope.organization_id != organization_id
                or selected_scope.warehouse_ids != (group.warehouse_id,)
                or selected_scope.warehouse_names != (group.warehouse,)):
            raise HTTPException(403, "Нет доступа к выбранному складу")
        projection = await gateway.catalog_origin_choices(
            session, organization_id, group.warehouse_id, group.warehouse, sku.id, sku.code,
            include_origin_metadata=True, selected_scope=selected_scope,
        )
        if (not isinstance(projection, dict) or set(projection) != {"origin_choices", "origin_metadata"}
                or not isinstance(projection["origin_choices"], dict)
                or not isinstance(projection["origin_metadata"], dict)):
            raise HTTPException(409, "Метаданные источника требуют сверки")
        choices = projection["origin_choices"]
        metadata = projection["origin_metadata"]
        if (set(choices) != {"schema_version", "organization_id", "warehouse_id", "warehouse", "sku_id",
                             "sku_code", "policy", "certified", "choices", "digest"}
                or choices["schema_version"] != 1 or choices["organization_id"] != organization_id
                or choices["warehouse_id"] != group.warehouse_id or choices["warehouse"] != group.warehouse
                or choices["sku_id"] != sku.id or choices["sku_code"] != sku.code
                or choices["policy"] != "receipt_bound_v1" or choices["certified"] is not True
                or not isinstance(choices["digest"], str) or choices["digest"] != group.origin_choices_digest
                or not isinstance(choices["choices"], list)):
            raise HTTPException(409, "Выбор источников изменился. Обновите подбор")
        if (set(metadata) != {"schema_version", "origin_choices_digest", "rows"}
                or metadata["schema_version"] != 1 or metadata["origin_choices_digest"] != choices["digest"]
                or not isinstance(metadata["rows"], list)):
            raise HTTPException(409, "Метаданные приёмки требуют сверки")
        verified = await accounting.verify_warehouse_snapshot(session, organization_id, {
            "warehouse_id": group.warehouse_id,
            "warehouse": group.warehouse,
            "warehouse_title": group.warehouse_title,
        })
        if (verified.id != group.warehouse_id or verified.name != group.warehouse
                or verified.title != group.warehouse_title):
            raise HTTPException(409, "Выбранный склад изменился. Обновите подбор")

        available: dict[int, tuple[int, Decimal]] = {}
        for row in choices["choices"]:
            if (not isinstance(row, dict) or set(row) != {"source_movement_id", "receipt_line_id", "free"}
                    or type(row["source_movement_id"]) is not int
                    or not 0 < row["source_movement_id"] <= 2147483647
                    or type(row["receipt_line_id"]) is not int
                    or not 0 < row["receipt_line_id"] <= 2147483647
                    or not isinstance(row["free"], str)):
                raise HTTPException(409, "Свободные источники требуют сверки")
            try:
                free = Decimal(row["free"])
            except (InvalidOperation, ValueError) as exc:
                raise HTTPException(409, "Свободные источники требуют сверки") from exc
            if (not free.is_finite() or free < 0 or free >= Decimal("1000000000000")
                    or free != free.quantize(Decimal("0.01"))):
                raise HTTPException(409, "Свободные источники требуют сверки")
            source_id = row["source_movement_id"]
            if source_id in available:
                raise HTTPException(409, "Свободные источники неоднозначны")
            available[source_id] = (row["receipt_line_id"], free)

        metadata_by_pair: dict[tuple[int, int], DealItemOriginMetadataRow] = {}
        for row in metadata["rows"]:
            try:
                fact = DealItemOriginMetadataRow.model_validate(row)
            except ValidationError as exc:
                raise HTTPException(409, "Метаданные приёмки требуют сверки") from exc
            pair = (fact.source_movement_id, fact.receipt_line_id)
            if pair in metadata_by_pair:
                raise HTTPException(409, "Метаданные приёмки неоднозначны")
            metadata_by_pair[pair] = fact
        if ({(source_id, line_id) for source_id, (line_id, _free) in available.items()}
                != set(metadata_by_pair)):
            raise HTTPException(409, "Связь источника и приёмки требует сверки")

        total = Decimal("0.00")
        selected_facts = []
        for source_slice in group.origin_slices:
            current = available.get(source_slice.source_movement_id)
            pair = (source_slice.source_movement_id, source_slice.receipt_line_id)
            if current is None or current[0] != source_slice.receipt_line_id:
                raise HTTPException(409, "Выбранная пара источника требует повторной сверки")
            amount = Decimal(source_slice.qty)
            if amount > current[1]:
                raise HTTPException(409, "Свободное количество выбранного источника изменилось")
            fact = metadata_by_pair.get(pair)
            if fact is None:
                raise HTTPException(409, "Метаданные выбранного источника отсутствуют")
            total += amount
            selected_facts.append(fact)
        if total != Decimal(group.qty):
            raise HTTPException(409, "Источники склада не покрывают выбранное количество")
        saved_warehouses.append(DealItemOriginWarehouseSnapshot(
            warehouse_id=verified.id,
            warehouse=verified.name,
            warehouse_title=verified.title,
            qty=group.qty,
            origin_choices_digest=choices["digest"],
            origin_slices=[row.model_dump(mode="json") for row in group.origin_slices],
            metadata_rows=[row.model_dump(mode="json") for row in selected_facts],
        ))

    snapshot = DealItemOriginSelectionSnapshot(
        schema_version=1,
        organization_id=organization_id,
        installation_revision=installation_revision,
        sku_id=sku.id,
        sku_code=sku.code,
        qty=format(quantity, ".2f"),
        warehouses=[row.model_dump(mode="json") for row in saved_warehouses],
    )
    normalized = snapshot.model_dump(mode="json")
    return {
        "snapshot": normalized,
        "selection_digest": deal_item_origin_selection_digest(normalized),
        "state": "selected",
    }


async def _build_item_out(
    session: AsyncSession, item: DealItem, counterparty: str,
    catalog_price: DealItemCatalogPriceOut | None = None,
) -> DealItemOut:
    """Представление позиции с данными SKU и ценами клиенту (Price Engine)."""
    sku = await session.get(Sku, item.sku_id)
    price = await _price_summary(session, sku.code if sku else "", counterparty)
    return DealItemOut(
        id=item.id,
        sku_id=item.sku_id,
        code=sku.code if sku else "",
        title=sku.title if sku else "",
        unit=sku.unit if sku else "",
        qty=float(item.qty),
        unit_price=float(item.unit_price) if item.unit_price is not None else None,
        last_price=price.last_price,
        min_price=price.min_price,
        catalog_price=catalog_price,
        origin_selection=_origin_selection_view(item),
    )


def _item_values(item: DealItem) -> dict[str, str | int | None]:
    origin_selection = _origin_selection_view(item)
    return {"sku_id": item.sku_id, "qty": format(item.qty, ".2f"),
            "unit_price": format(item.unit_price, ".2f") if item.unit_price is not None else None,
            "catalog_price_version_id": item.catalog_price_version_id,
            "catalog_price_selected_on": (item.catalog_price_selected_on.isoformat()
                                           if item.catalog_price_selected_on else None),
            "origin_selection_digest": (origin_selection.selection_digest if origin_selection else None),
            "origin_selection_state": (origin_selection.state if origin_selection else None)}


def _current_item_edit_token(item: DealItem) -> str:
    if (item.catalog_price_version_id is None) != (item.catalog_price_selected_on is None):
        raise HTTPException(409, "Позиция требует сверки каталожной привязки")
    origin_selection = _origin_selection_view(item)
    return deal_item_edit_token(
        item.id, item.sku_id, item.qty, item.unit_price,
        catalog_price_version_id=item.catalog_price_version_id,
        catalog_price_selected_on=item.catalog_price_selected_on,
        origin_selection_digest=(origin_selection.selection_digest if origin_selection else None),
        origin_selection_state=origin_selection.state if origin_selection else None,
    )


async def _record_item_change(session: AsyncSession, deal: Deal, item: DealItem,
                              actor: str, action: str, before: dict | None,
                              after: dict | None, sku: Sku | None) -> None:
    fields = ("sku_id", "qty", "unit_price", "catalog_price_version_id", "catalog_price_selected_on",
              "origin_selection_digest", "origin_selection_state")
    changes = {field: {"before": before.get(field) if before else None,
                       "after": after.get(field) if after else None}
               for field in fields if (before.get(field) if before else None) !=
               (after.get(field) if after else None)}
    if not changes:
        return
    ownership = await session.get(DealOwnership, deal.id)
    session.add(AuditLog(actor=actor, action="sales.deal.item_changed",
                         entity_ref=f"deal:{deal.id}", detail={
                             "schema_version": 1, "deal_number": deal.number,
                             "organization_id": ownership.organization_id if ownership else None,
                             "item_id": item.id, "sku_code": sku.code if sku else None,
                             "sku_title": sku.title if sku else None, "item_action": action,
                             "changes": changes,
                         }))


async def _counterparty_for_deal(
    session: AsyncSession, deal: Deal, create: bool = False
) -> Counterparty | None:
    """Resolve explicit numeric bindings without falling back to client names."""
    if deal.crm_client_id is not None:
        client = await session.get(crm_clients.CrmClient, deal.crm_client_id)
        if client is None or client.counterparty_id is None:
            if create:
                raise HTTPException(409, "CRM-клиент не связан с общим справочником контрагентов")
            return None
        if deal.counterparty_id is not None and deal.counterparty_id != client.counterparty_id:
            raise HTTPException(409, "Связи CRM-клиента и покупателя сделки расходятся")
        cp = await session.get(Counterparty, client.counterparty_id)
        if cp is None or (create and (not cp.is_active or cp.merged_into_id is not None)):
            raise HTTPException(409, "Связанный контрагент недоступен")
        return cp
    return await party_for_deal(session, deal, create=create)


async def _counterparty_ref(session: AsyncSession, deal: Deal) -> CounterpartyRef | None:
    """Read the exact party, subject to any confirmed document buyer."""
    from modules.sales.client_document_register import DealClientBinding

    if await session.get(DealClientBinding, deal.id) is not None:
        cp = await session.scalar(select(Counterparty).join(
            Deal, Counterparty.id == confirmed_document_buyer_id(),
        ).where(Deal.id == deal.id))
    else:
        cp = await _counterparty_for_deal(session, deal)
    if cp is None:
        return None
    sources = (
        await session.execute(
            select(CounterpartyAlias.source).where(CounterpartyAlias.counterparty_id == cp.id)
        )
    ).scalars().all()
    return CounterpartyRef(
        id=cp.id,
        name=cp.name,
        unp=cp.unp,
        sources=sorted(set(sources)),
        is_active=cp.is_active,
        merged_into_id=cp.merged_into_id,
    )


async def _clear_primary(session: AsyncSession, counterparty_id: int) -> None:
    """Снять признак основного со всех контактов контрагента."""
    rows = (
        await session.execute(
            select(Contact).where(Contact.counterparty_id == counterparty_id, Contact.branch_id.is_(None), Contact.is_primary)
        )
    ).scalars().all()
    for contact in rows:
        contact.is_primary = False


async def _post_document_to_1c(
    core: Core, session: AsyncSession, doc: DealDocument, counterparty: str
) -> None:
    """Выпустить документ в ERP и при наличии подтвердить исходящую связь с 1С.

    ``posted`` означает завершённый локальный lifecycle ERP, а не успех 1С.
    Событие ``sales.document.posted`` уходит в шину (→ audit, finance, logistics).
    Внешняя ссылка попадает в него только от gateway, который явно объявил
    проверенную исходящую возможность.
    """
    gateway = getattr(core.services, "onec", None)
    sync_state = "unavailable"
    sync_reason = "Интеграция 1С не подключена"
    doc.onec_ref = None
    if gateway is not None:
        declared_reason = getattr(
            gateway,
            "outbound_document_source_reason",
            "Исходящий адаптер 1С не подтверждён",
        )
        sync_reason = declared_reason.strip() if isinstance(declared_reason, str) and declared_reason.strip() else (
            "Исходящий адаптер 1С не подтверждён"
        )
        if bool(getattr(gateway, "outbound_document_source_available", False)):
            try:
                result = await gateway.post_document(
                    doc.kind,
                    {"number": doc.number, "counterparty": counterparty, "amount": str(doc.amount)},
                )
            except Exception as exc:  # noqa: BLE001 -- fail closed at an external boundary
                raise HTTPException(502, "Внешний адаптер 1С не подтвердил выпуск документа") from exc
            external_ref = result.get("ref") if isinstance(result, dict) else None
            if not isinstance(result, dict) or not result.get("posted") or not isinstance(external_ref, str) or not external_ref.strip():
                raise HTTPException(502, "Внешний адаптер 1С не подтвердил выпуск документа")
            doc.onec_ref = external_ref.strip()
            sync_state = "synced"
            sync_reason = None
    doc.status = "posted"
    doc.posted_at = _utcnow()
    core.event_bus.emit(
        session,
        "sales.document.posted",
        {
            "document_id": doc.id,
            "deal_id": doc.deal_id,
            "kind": doc.kind,
            "number": doc.number,
            "onec_ref": doc.onec_ref,
            "onec_sync_state": sync_state,
            "onec_sync_reason": sync_reason,
            "counterparty": counterparty,
            "amount": str(doc.amount),
            "currency": "BYN",
            "reserve_mode": doc.reserve_mode,
            "reserve_status": doc.reserve_status,
            "valid_until": doc.valid_until.isoformat() if doc.valid_until else None,
            "due_date": None,
            "document_version": doc.version,
            "content_sha256": doc.content_sha256,
            "issued_at": doc.issued_at.isoformat(),
            "organization_unp": doc.snapshot_json["seller"].get("unp"),
            "recipient_account": doc.snapshot_json["seller"].get("account"),
            "payer_unp": doc.snapshot_json["buyer"].get("unp"),
            "counterparty_ref": doc.snapshot_json["buyer"].get("unp"),
            "supersedes_id": doc.supersedes_id,
            "entity_ref": f"deal:{doc.deal_id}",
        },
    )


@router.get("/ping")
async def ping() -> dict:
    """Проверка, что модуль смонтирован."""
    return {"module": "sales", "status": "ok"}


async def resolve_next_step_wall_time(
    request: Request,
    _: object = Depends(require_permission("sales.deal.write")),
):
    """Resolve one private Minsk wall time without reading or writing CRM data."""
    query = request.query_params
    values = query.getlist("wall_time")
    if set(query.keys()) != {"wall_time"} or len(values) != 1:
        raise HTTPException(422, detail={"code": "invalid_query"})

    try:
        result = resolve_minsk_wall_time(values[0])
    except WallTimeResolutionError as exc:
        if exc.code in {"tzdata_unavailable", "tzif_invalid"}:
            raise HTTPException(503, detail={"code": "wall_time_resolver_unavailable"}) from exc
        raise HTTPException(422, detail={"code": exc.code}) from exc

    return jsonable_encoder(result)


router.add_api_route(
    "/next-step-wall-time/resolve",
    resolve_next_step_wall_time,
    methods=["GET"],
    response_model=None,
    name="resolve_next_step_wall_time",
    route_class_override=PrivateNoStoreRoute,
)


async def _supply_arrivals(
    session: AsyncSession, deal_ids: list[int], window_days: int = 7
) -> dict[int, dict]:
    """Бейдж «🚚 под приход» (П6 UI ТЗ) — читаем живьём из аудита событий
    ``sales.supply.arrived`` (эмитит ``on_procurement_received``, БЕЗ новой колонки/миграции —
    паттерн как в ``_audit_landed_unit_by_sku``). Берём события за последние ``window_days``
    (иначе бейдж висел бы вечно); на сделку — самое свежее.
    """
    if not deal_ids:
        return {}
    idset = set(deal_ids)
    cutoff = _utcnow() - timedelta(days=window_days)
    events = (
        await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.event_type == "sales.supply.arrived")
            .where(OutboxEvent.created_at >= cutoff)
            .order_by(OutboxEvent.id)
        )
    ).scalars().all()
    out: dict[int, dict] = {}
    for ev in events:  # id по возрастанию → самое свежее для сделки побеждает
        payload = ev.payload or {}
        sku = payload.get("sku_code")
        for deal_id in payload.get("deal_ids") or []:
            if deal_id in idset:
                out[deal_id] = {"supply_arrived_at": ev.created_at, "supply_arrived_sku": sku}
    return out


async def _board_invoice_amounts(session, core, user, deals, currency):
    from modules.sales.reservation_source import SalesReservationSource

    accounting = getattr(core.services, "accounting", None)
    try:
        fallback = core.config.seller_unp if "seller_unp" in core.config.model_fields_set else None
        current = await current_instance(session, user, accounting, fallback)
        org_id = current["organization"]["id"]
        await accounting.source_member(session, org_id, user)
    except HTTPException as exc:
        if exc.status_code not in {403, 404, 409, 503}:
            raise
        return None

    receipt = erp_issuance.InvoiceIssuanceReceipt
    rows = (await session.execute(
        select(DealDocument, receipt)
        .join(receipt, receipt.document_id == DealDocument.id)
        .join(DealOwnership, DealOwnership.deal_id == DealDocument.deal_id)
        .where(
            DealDocument.deal_id.in_(deals.with_only_columns(Deal.id)),
            DealOwnership.organization_id == org_id,
            receipt.organization_id == org_id,
            DealDocument.kind == "invoice",
            DealDocument.status.in_(("issued", "posted", "paid")),
            DealDocument.cancelled_at.is_(None),
            DealDocument.superseded_by_id.is_(None),
            DealDocument.snapshot_json["currency"].as_string() == currency,
        ).order_by(DealDocument.id)
    )).all()
    amounts: dict[int, list[BoardInvoiceAmount]] = defaultdict(list)
    for doc, proof in rows:
        try:
            source = SalesReservationSource.financial_source_values(doc, org_id, proof)
        except (ValueError, KeyError, TypeError, ArithmeticError):
            continue
        if source["currency"] == currency:
            amounts[doc.deal_id].append(BoardInvoiceAmount(
                id=doc.id, number=source["number"], currency=currency, amount=source["amount"],
            ))
    return amounts


async def _scoped_board_installation(session, core, user, access):
    from core.services.crm_work_intake import deal_intake_sources
    from modules.sales.work_intake import in_work_scope

    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Настройки колонок юрлица требуют PostgreSQL")
    installation = await session.get(PlatformInstallation, 1)
    if installation is None:
        raise HTTPException(409, "Сначала выберите юрлицо установки")
    observed = (installation.organization_id, installation.revision, installation.organization_unp)
    await _require_crm_board_member(session, core, user, access, observed[0])
    locked = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if locked is None or (locked.organization_id, locked.revision, locked.organization_unp) != observed:
        raise HTTPException(409, "Юрлицо изменилось. Обновите доску")
    intake = await deal_intake_sources(session)
    scope = in_work_scope(locked.organization_id, access.employee_id, intake, team_board=not access.own_only)
    identity = BoardOrganizationScope(organization_id=locked.organization_id, installation_revision=locked.revision)
    can_create = intake.direct and user.local_status == "active" and has_permission(core, user, "sales.deal.write")
    return identity, scope, can_create


async def _deferred_contact_rows(session: AsyncSession, deal_ids: list[int], visible_deals):
    if not deal_ids:
        return []
    from core.services.crm_work_intake import deal_intake_sources

    atomic, _ = await step_sources_available(session)
    latest_stage_event = select(DealStageEvent.id).where(DealStageEvent.deal_id == Deal.id).order_by(
        DealStageEvent.changed_at.desc(), DealStageEvent.id.desc(),
    ).limit(1).correlate(Deal).scalar_subquery()
    organization_id = select(PlatformInstallation.organization_id).where(PlatformInstallation.id == 1).scalar_subquery()
    recorded = select(AuditLog.id).where(
        AuditLog.action == "sales.deal.deferred",
        AuditLog.entity_ref == literal("deal:") + cast(Deal.id, String),
        AuditLog.detail["stage_event_id"].as_integer() == latest_stage_event,
        AuditLog.detail["organization_id"].as_integer() == organization_id,
    ).correlate(Deal).exists()
    active_step = current_step_task_id(atomic, False, intake_enabled=await deal_intake_sources(session))
    rows = await session.execute(select(
        Deal.id, Deal.stage, DealTask.due_at, recorded.label("recorded"),
        DealTask.id.label("task_id"), DealTask.assignee_id,
    ).outerjoin(
        DealTask, and_(DealTask.id == active_step, DealTask.assignee_id == Deal.owner_id, recorded),
    ).where(
        Deal.id.in_(deal_ids), Deal.id.in_(visible_deals.with_only_columns(Deal.id).correlate(None)),
        or_(Deal.closed_date.is_(None), Deal.closed_date == ""),
    ).order_by(Deal.id))
    return rows.all()


async def _board_deferred_contacts(
    session: AsyncSession, deal_ids: list[int], visible_deals,
) -> dict[int, BoardDeferredContact]:
    return {
        row.id: BoardDeferredContact(recorded=row.recorded, due_at=row.due_at)
        for row in await _deferred_contact_rows(session, deal_ids, visible_deals)
    }


@router.get("/board", response_model=BoardOut)
async def board(
    response: Response,
    owner: str = "",
    funnel: str = DEFAULT_FUNNEL,
    invoice_currency: Literal["BYN", "USD", "EUR"] | None = None,
    organization_columns: bool = False,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
) -> BoardOut:
    """Доска сделок воронки ``funnel``: сделки по стадиям с агрегатами. ``owner`` —
    фильтр по ответственному (видимость «по менеджеру», SALES-42). Сделки фильтруются
    по ``Deal.funnel == funnel`` (дефолт ``new_clients``); колонки — стадии этой воронки.
    """
    selected = scope_deals(select(Deal).where(Deal.funnel == funnel), access)
    if organization_columns or invoice_currency:
        response.headers["Cache-Control"] = "private, no-store"
    if owner:
        selected = selected.where(Deal.owner == owner)
    local_columns = None
    organization_identity = None
    direct_creation_available = None
    if organization_columns:
        from modules.sales import crm_board_columns

        organization_identity, organization_scope, direct_creation_available = await _scoped_board_installation(
            session, core, user, access,
        )
        selected = selected.where(organization_scope)
        local_columns = await crm_board_columns.read_columns(session, organization_identity.organization_id, funnel)
    invoice_amounts = await _board_invoice_amounts(session, core, user, selected, invoice_currency) if invoice_currency else None
    deals = (await session.execute(selected)).scalars().all()
    stage_entries = await _restored_stage_entries(session, selected, deals)
    by_stage: dict[str, list[Deal]] = defaultdict(list)
    for deal in deals:
        by_stage[deal.stage].append(deal)

    board_stages = await _board_stages(
        session, funnel, organization_id=organization_identity.organization_id if organization_identity else None,
    )
    if local_columns is not None:
        presentation = {column.code: (position, column) for position, column in enumerate(local_columns.columns)}
        for stage in board_stages:
            if stage["id"] in presentation:
                position, column = presentation[stage["id"]]
                stage.update(display_order=position, title=column.title, description=column.description, color=column.color)
    prob_by_stage = {s["id"]: s["probability"] for s in board_stages}
    deferred_contacts = await _board_deferred_contacts(session, [
        d.id for s in board_stages if s["kind"] == "cond_lost" for d in by_stage.get(s["id"], []) if not d.closed_date
    ], selected)
    arrivals = await _supply_arrivals(session, [d.id for d in deals])
    stages = [
        StageBoard(
            id=s["id"],
            title=s["title"],
            description=s.get("description", ""),
            display_order=s.get("display_order"),
            color=s["color"],
            kind=s["kind"],
            probability=s["probability"],
            count=len(by_stage.get(s["id"], [])),
            sum=float(sum(d.amount for d in by_stage.get(s["id"], []))),
            weighted=float(sum(_deal_weight(d, prob_by_stage) for d in by_stage.get(s["id"], []))),
            deals=[
                BoardDealRead.model_validate(d).model_copy(update={
                    **arrivals.get(d.id, {}),
                    "invoice_amounts": invoice_amounts.get(d.id, []) if invoice_amounts is not None else [],
                    "deferred_contact": deferred_contacts.get(d.id),
                    "stage_entered_at": _stage_entry_utc(stage_entries.get(d.id, d.stage_changed_at)),
                })
                for d in by_stage.get(s["id"], [])
            ],
        )
        for s in board_stages
    ]
    return BoardOut(
        stages=stages, invoice_amounts_available=invoice_amounts is not None if invoice_currency else None,
        organization_columns_version=local_columns.version if local_columns is not None else None,
        organization_scope=organization_identity,
        direct_creation_available=direct_creation_available,
    )


async def _stage_histories(session, selected, *, before=None):
    query = select(DealStageEvent).where(DealStageEvent.deal_id.in_(selected.with_only_columns(Deal.id).order_by(None)))
    if before is not None:
        query = query.where(DealStageEvent.changed_at < before)
    histories = defaultdict(list)
    for event in await session.scalars(query.order_by(DealStageEvent.deal_id, DealStageEvent.changed_at, DealStageEvent.id)):
        histories[event.deal_id].append(event)
    return histories


async def _stage_reversals(session, selected):
    reversals = defaultdict(dict)
    notes = await session.execute(select(AuditLog.entity_ref, AuditLog.detail).where(
        AuditLog.action == _STAGE_UNDO_AUDIT,
        AuditLog.entity_ref.in_(selected.with_only_columns(literal("deal:") + cast(Deal.id, String)).order_by(None)),
    ))
    for entity, detail in notes:
        if not isinstance(detail, dict):
            continue
        undo_id, original_id = detail.get("stage_event_id"), detail.get("reverts_stage_event_id")
        if type(undo_id) is int and type(original_id) is int:
            reversals[int(entity.removeprefix("deal:"))][undo_id] = original_id
    return reversals


async def _restored_stage_entries(session, selected, deals, *, reversals=None):
    from modules.sales.stage_observation import effective_entry_time, effective_history

    if not deals:
        return {}
    if reversals is None:
        reversals = await _stage_reversals(session, selected)
    if not reversals:
        return {}
    histories = await _stage_histories(session, selected.where(Deal.id.in_(reversals)))
    restored = {}
    for deal in deals:
        raw = histories.get(deal.id, ())
        history = effective_history(raw, reversals.get(deal.id, {}))
        if history is not raw:
            restored[deal.id] = effective_entry_time(deal, history)
    return restored


def _stage_entry_utc(entered):
    return entered.replace(tzinfo=timezone.utc) if entered is not None else None


@router.get("/pipeline/analytics", response_model=PipelineAnalyticsOut)
async def pipeline_analytics(
    funnel: str = DEFAULT_FUNNEL,
    owner: str = "",
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Pipeline-аналитика воронки (П6 ТЗ): по каждой стадии — count/sum/weighted/avg_age/
    conv→следующая; по воронке — взвеш.прогноз + средняя длина цикла won-сделок.

    Конверсия стадия→next: доля сделок, чья история имеет переход (from=stage, to=next_stage)
    среди тех, кто хотя бы был в этой стадии. honest-empty: пусто, если истории нет.
    """
    from modules.sales.stage_observation import effective_entry_time, effective_history

    stage_rows = await _board_stages(session, funnel)
    selected = scope_deals(select(Deal).where(Deal.funnel == funnel), access)
    if owner:
        selected = selected.where(Deal.owner == owner)
    deals = (await session.scalars(selected)).all()
    prob_by_stage = {s["id"]: s["probability"] for s in stage_rows}
    by_stage: dict[str, list[Deal]] = defaultdict(list)
    for d in deals:
        by_stage[d.stage].append(d)

    histories = await _stage_histories(session, selected) if deals else {}
    reversals = await _stage_reversals(session, selected) if deals else {}
    # Кто вообще был в стадии (был as `to_stage` хоть раз) и кто ушёл из неё (был as
    # `from_stage` хоть раз, переход в неконечную/следующую стадию).
    been_in: dict[str, set[int]] = defaultdict(set)
    moved_to_next: dict[tuple[str, str], set[int]] = defaultdict(set)
    entered_at = {}
    for d in deals:
        raw = histories.get(d.id, ())
        events = effective_history(raw, reversals.get(d.id, {}))
        for ev in events:
            if ev.to_stage:
                been_in[ev.to_stage].add(d.id)
            if ev.from_stage and ev.to_stage:
                moved_to_next[(ev.from_stage, ev.to_stage)].add(d.id)
        been_in[d.stage].add(d.id)
        entry_time = d.stage_changed_at
        if events is not raw:
            entry_time = effective_entry_time(d, events)
        entered_at[d.id] = entry_time

    stage_codes = [s["id"] for s in stage_rows]
    now = _utcnow()
    out_stages: list[StageAnalytics] = []
    for idx, s in enumerate(stage_rows):
        sid = s["id"]
        bucket = by_stage.get(sid, [])
        # После отмены используем исходный подтверждённый вход в текущую стадию.
        ages = [
            (now - entry_time).total_seconds() / 86400.0
            for d in bucket
            if (entry_time := entered_at[d.id]) is not None and entry_time <= now
        ]
        avg_age = round(sum(ages) / len(ages), 1) if ages else None

        next_sid = stage_codes[idx + 1] if idx + 1 < len(stage_codes) else None
        conv: int | None = None
        if next_sid is not None:
            denom = len(been_in.get(sid, set()))
            if denom > 0:
                gone_next = len(moved_to_next.get((sid, next_sid), set()))
                conv = round(gone_next / denom * 100)

        out_stages.append(
            StageAnalytics(
                id=sid,
                title=s["title"],
                color=s["color"],
                count=len(bucket),
                sum=float(sum(d.amount for d in bucket)),
                weighted=float(sum(_deal_weight(d, prob_by_stage) for d in bucket)),
                avg_age_days=avg_age,
                next_conv_pct=conv,
            )
        )

    # Сводно: взвеш. прогноз = сумма по всем нетерминальным стадиям; средняя длина цикла
    # won-сделок (created_at → closed_date/stage_changed_at).
    stage_kinds = {s["id"]: s["kind"] for s in stage_rows}
    forecast = sum(s.weighted for s in out_stages if stage_kinds[s.id] == "normal")
    won_deals = [d for d in deals if stage_kinds.get(d.stage) == "won"]
    cycles: list[float] = []
    for d in won_deals:
        end = d.stage_changed_at  # переход в won зафиксирован тут
        if d.created_at is not None and end is not None and end >= d.created_at:
            cycles.append((end - d.created_at).total_seconds() / 86400.0)
    avg_cycle = round(sum(cycles) / len(cycles), 1) if cycles else None

    return PipelineAnalyticsOut(
        funnel=funnel,
        stages=out_stages,
        forecast_weighted=float(forecast),
        avg_cycle_days=avg_cycle,
        cycle_sample_count=len(cycles),
        won_count=len(won_deals),
    )


STAGE_METRICS_PERIOD_DAYS = {"week": 7, "month": 30, "quarter": 90}


async def _unverified_observation_deadlines(session, selected, organization_id):
    from core.services.crm_work_intake import deal_intake_sources

    atomic, meeting = await step_sources_available(session)
    if not atomic:
        return set()
    receipt = DealNextStepTaskReceipt
    # A task's deadline can move independently of the deal field. A recorded step needs a current binding.
    recorded_step = select(receipt.task_id).join(DealTask, DealTask.id == receipt.task_id).where(
        receipt.deal_id == Deal.id, receipt.organization_id == organization_id,
        DealTask.deal_id == Deal.id, receipt.command["next_step"].as_string() == Deal.next_step,
    ).correlate(Deal).exists()
    current_task = current_step_task_id(atomic, meeting, intake_enabled=await deal_intake_sources(session))
    return set(await session.scalars(selected.with_only_columns(Deal.id).where(
        or_(Deal.closed_date.is_(None), Deal.closed_date == ""), Deal.next_step_at.is_not(None),
        recorded_step, current_task.is_(None),
    )))


def _observation_deal_ids(observations):
    ids = set(observations["current_unknown"])
    for stage in observations["current"]:
        ids.update(row["deal_id"] for row in stage["deals"])
    for transition in observations["transitions"]:
        for group in ("completed", "observing", "excluded"):
            ids.update(row["deal_id"] for row in transition[group])
    return ids


@router.get("/pipeline/stage-observations")
async def pipeline_stage_observations(
    response: Response,
    date_from: date,
    date_to: date,
    as_of: date,
    funnel: str = DEFAULT_FUNNEL,
    window_days: Literal["7", "14", "30"] = "14",
    owner_id: int | None = Query(None, gt=0),
    comparison_quarter: str | None = Query(None, pattern=r"^[1-9]\d{3}-Q[1-4]$"),
    minimum_sample: int | None = Query(None, ge=5, le=500),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
):
    """Confirmed stage entrances and links for R9.4 under the board's access rules."""
    from modules.sales.crm_config_access import CRMConfigContextConflict
    from modules.sales.crm_stage_rules import read_rules
    from modules.sales.stage_observation import (
        DeferredTask,
        after_business_day,
        business_day,
        compare_quarter,
        observe,
    )

    today = business_day(_utcnow())
    if not date_from <= date_to <= as_of <= today:
        raise HTTPException(422, "Проверьте период наблюдения и дату среза.")
    cutoff = after_business_day(as_of)
    identity, organization_scope, _ = await _scoped_board_installation(session, core, user, access)
    stages = await _board_stages(session, funnel, organization_id=identity.organization_id)
    try:
        settings = await read_rules(session, identity.organization_id, funnel)
    except CRMConfigContextConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    threshold = settings.rules.minimum_sample if settings.rules.minimum_sample is not None else minimum_sample
    visible = scope_deals(select(Deal).where(organization_scope, Deal.created_at < cutoff), access)
    selected = visible if owner_id is None else visible.where(Deal.owner_id == owner_id)
    deals = (await session.scalars(selected.order_by(Deal.id))).all()
    deferred_tasks = {}
    unverified_due_ids = set()
    if as_of == today:
        regular_stages = {stage["id"] for stage in stages if stage["kind"] == "normal"}
        if regular_stages:
            unverified_due_ids = await _unverified_observation_deadlines(
                session, selected.where(Deal.funnel == funnel, Deal.stage.in_(regular_stages)), identity.organization_id,
            )
        deferred_stages = {stage["id"] for stage in stages if stage["kind"] == "cond_lost"}
        deferred_ids = [deal.id for deal in deals if deal.funnel == funnel and deal.stage in deferred_stages]
        if deferred_ids:
            deferred_scope = selected.where(Deal.funnel == funnel, Deal.stage.in_(deferred_stages))
            deferred_tasks = {
                row.id: DeferredTask(row.task_id, row.assignee_id, row.stage, row.due_at)
                for row in await _deferred_contact_rows(session, deferred_ids, deferred_scope)
                if row.task_id is not None and row.due_at is not None
            }
    events_by_deal = await _stage_histories(session, selected, before=cutoff)
    reversals_by_deal = await _stage_reversals(session, selected)
    window = int(window_days)
    observations = observe(stages, deals, events_by_deal, funnel=funnel, start=date_from, end=date_to,
                           as_of=as_of, today=today, window_days=window, stage_days=settings.rules.stage_days,
                           deferred_tasks=deferred_tasks, reversals_by_deal=reversals_by_deal,
                           unverified_due_ids=unverified_due_ids)
    for transition in observations["transitions"]:
        count = transition["eligible_count"]
        transition["small_sample"] = None if threshold is None or not count else count < threshold
    if comparison_quarter is not None:
        observations["comparison"] = compare_quarter(
            stages, deals, events_by_deal, observations, quarter=comparison_quarter, funnel=funnel,
            start=date_from, end=date_to, as_of=as_of, today=today, window_days=window,
            minimum_sample=threshold, reversals_by_deal=reversals_by_deal,
        )
    referenced_ids = _observation_deal_ids(observations)
    referenced_deals = [deal for deal in deals if deal.id in referenced_ids]
    if as_of == today:
        owner_scope = visible.with_only_columns(Deal.owner_id).where(
            Deal.funnel == funnel, Deal.owner_id.is_not(None),
        ).distinct()
        owner_ids = set(await session.scalars(owner_scope))
    else:
        owner_ids = {deal.owner_id for deal in referenced_deals if deal.owner_id is not None}
        if owner_id is not None:
            # Build the same choices with or without the owner filter. Only read
            # other deals that can contribute to the selected historical funnel.
            stage_codes = [stage["id"] for stage in stages]
            has_funnel_history = select(DealStageEvent.id).where(
                DealStageEvent.deal_id == Deal.id,
                DealStageEvent.changed_at < cutoff,
                or_(DealStageEvent.from_stage.in_(stage_codes), DealStageEvent.to_stage.in_(stage_codes)),
            ).correlate(Deal).exists()
            other_scope = visible.where(Deal.owner_id != owner_id, or_(Deal.funnel == funnel, has_funnel_history))
            other_deals = (await session.scalars(other_scope)).all()
            if other_deals:
                other_observations = observe(
                    stages, other_deals, await _stage_histories(session, other_scope, before=cutoff),
                    funnel=funnel, start=date_from, end=date_to, as_of=as_of, today=today, window_days=window,
                    reversals_by_deal=await _stage_reversals(session, other_scope),
                )
                other_ids = _observation_deal_ids(other_observations)
                owner_ids.update(deal.owner_id for deal in other_deals if deal.id in other_ids)
    labels = await crm_clients.manager_labels(session, owner_ids | {deal.owner_id for deal in referenced_deals})
    can_write_steps = as_of == today and has_permission(core, user, "sales.deal.write")
    working_stages = {stage["id"] for stage in stages if stage["kind"] == "normal"}
    response.headers["Cache-Control"] = "private, no-store"
    return {
        "organization_scope": identity, "funnel": funnel, "window_days": window,
        "date_from": date_from, "date_to": date_to, "as_of": as_of, "owner_id": owner_id,
        "rules_version": settings.version, "minimum_sample": threshold,
        "owners": [labels[owner] for owner in sorted(owner_ids) if owner in labels],
        "deal_sources": [{
            "id": deal.id, "number": deal.number, "title": deal.title,
            "owner_id": deal.owner_id, "owner_name": labels.get(deal.owner_id, {}).get("name"),
            "can_edit_step": bool(can_write_steps and not deal.closed_date and deal.funnel == funnel
                                  and deal.stage in working_stages),
            "has_step": bool((deal.next_step or "").strip()),
        } for deal in referenced_deals],
        **observations,
    }


@router.get("/pipeline/stage-metrics", response_model=StageMetricsOut)
async def pipeline_stage_metrics(
    funnel: str = DEFAULT_FUNNEL,
    owner: str = "",
    period: str = "month",
    date_from: date | None = None,
    date_to: date | None = None,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Период-срез конверсии стадия→след.стадия и среднего времени на стадии.

    В отличие от ``/pipeline/analytics`` (снимок текущей доски), тут — ИСТОРИЯ по
    ``DealStageEvent`` внутри окна ``[date_from, date_to]``: для каждой сделки строим
    сегменты пребывания в стадии (первый сегмент — от ``Deal.created_at``, т.к. запись
    смены стадии пишется только на переходах, см. ``record_stage``), затем считаем на
    сколько сегментов начались и сколько завершились внутри окна. Для конверсии
    считаем переходы только среди начавшихся в этом окне сегментов.
    ``date_from``/``date_to`` — явный диапазон (приоритет); иначе ``period`` (week/
    month/quarter) от сегодняшней даты. honest-empty: без истории — ``None``, не 0.
    """
    from modules.sales.stage_observation import effective_history

    today = _utcnow().date()
    if date_from is not None and date_to is not None:
        start, end = date_from, date_to
    else:
        span = STAGE_METRICS_PERIOD_DAYS.get(period, 30)
        start, end = today - timedelta(days=span - 1), today

    stage_rows = await _board_stages(session, funnel)
    stage_codes = [s["id"] for s in stage_rows]
    selected = scope_deals(select(Deal).where(Deal.funnel == funnel), access)
    if owner:
        selected = selected.where(Deal.owner == owner)
    deals = (await session.scalars(selected)).all()
    events_by_deal = await _stage_histories(session, selected) if deals else {}
    reversals = await _stage_reversals(session, selected) if deals else {}

    # Сегмент = (стадия, начало, конец|None-открыт). Начало первого сегмента — created_at
    # (синтетический «вход», т.к. record_stage не пишет событие на создание сделки).
    entered_in_window: dict[str, int] = defaultdict(int)
    moved_to_next_in_window: dict[tuple[str, str], int] = defaultdict(int)
    completed_durations: dict[str, list[float]] = defaultdict(list)
    window_start = datetime.combine(start, datetime.min.time())
    window_end = datetime.combine(end, datetime.max.time())
    for d in deals:
        history = effective_history(events_by_deal.get(d.id, ()), reversals.get(d.id, {}), through=window_end)
        # Повтор кода стадии остаётся в истории, но не начинает новый сегмент.
        events = [event for event in history if event.from_stage != event.to_stage]
        first_stage = events[0].from_stage if events else d.stage
        prev_stage, prev_time = first_stage, d.created_at
        segments: list[tuple[str, datetime, datetime | None]] = []
        for ev in events:
            segments.append((prev_stage, prev_time, ev.changed_at))
            prev_stage, prev_time = ev.to_stage, ev.changed_at
        segments.append((prev_stage, prev_time, None))  # текущий, открытый сегмент

        for idx, (stage, seg_start, seg_end) in enumerate(segments):
            entered_in_period = seg_start is not None and window_start <= seg_start <= window_end
            if entered_in_period:
                entered_in_window[stage] += 1
            if seg_end is not None and window_start <= seg_end <= window_end:
                completed_durations[stage].append((seg_end - seg_start).total_seconds() / 86400.0)
                next_stage = segments[idx + 1][0] if idx + 1 < len(segments) else None
                if entered_in_period and next_stage is not None:
                    moved_to_next_in_window[(stage, next_stage)] += 1

    out_stages: list[StageMetric] = []
    for idx, s in enumerate(stage_rows):
        sid = s["id"]
        next_sid = stage_codes[idx + 1] if idx + 1 < len(stage_codes) else None
        entered = entered_in_window.get(sid, 0)
        conv: int | None = None
        if next_sid is not None and entered > 0:
            conv = round(moved_to_next_in_window.get((sid, next_sid), 0) / entered * 100)
        durations = completed_durations.get(sid, [])
        avg_time = round(sum(durations) / len(durations), 1) if durations else None
        out_stages.append(
            StageMetric(
                id=sid,
                title=s["title"],
                color=s["color"],
                entered_count=entered,
                conv_next_pct=conv,
                avg_time_days=avg_time,
                completed_count=len(durations),
            )
        )

    return StageMetricsOut(funnel=funnel, date_from=start, date_to=end, stages=out_stages)


# ── Редактор стадий воронки (Сделки 2.0): CRUD справочника sales.stage ─────────────
@router.get("/funnels", response_model=list[FunnelOut])
async def list_funnels(
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Воронки sales: код + титул + сколько активных сделок. Имена — из ``FUNNELS``
    (справочник в коде), порядок — как там; неизвестные коды (созданы через редактор
    стадий, но не описаны в справочнике) добавляются в конец с code как title.

    Graceful fallback: если колонки ``Deal.funnel``/``Stage.funnel`` нет (старая dev.db
    создана до миграции 0062), считаем все сделки относящимися к дефолтной воронке
    и возвращаем только ``FUNNELS``-справочник — без падения 500 и без ремонта схемы.
    """
    from sqlalchemy.exc import OperationalError, ProgrammingError

    # Условный отказ остаётся активным для возобновления.
    try:
        catalog = await active_stage_catalog(session)
        active_pairs = [key for key, stage in catalog.items() if stage["kind"] in {"normal", "cond_lost"}]
        stage_counts = (
            await session.execute(
                scope_deals(select(Deal.funnel, func.count()), access)
                .where(tuple_(Deal.funnel, Deal.stage).in_(active_pairs))
                .group_by(Deal.funnel)
            )
        ).all()
    except (OperationalError, ProgrammingError):
        # старый dev.db без колонки funnel — отдаём только справочник, без счётчиков
        await session.rollback()
        return [FunnelOut(code=f["code"], title=f["title"], active_deals=0) for f in FUNNELS]
    counts = {code: n for code, n in stage_counts}
    seen: set[str] = set()
    rows: list[FunnelOut] = []
    for f in FUNNELS:
        rows.append(FunnelOut(code=f["code"], title=f["title"], active_deals=counts.get(f["code"], 0)))
        seen.add(f["code"])
    # Воронки из таблицы stage, не описанные в FUNNELS — показываем как есть.
    try:
        extras = (
            await session.execute(select(Stage.funnel).distinct())
        ).scalars().all()
    except (OperationalError, ProgrammingError):
        await session.rollback()
        extras = []
    for code in extras:
        if code not in seen:
            rows.append(FunnelOut(code=code, title=code, active_deals=counts.get(code, 0)))
    return rows


@router.get("/stages", response_model=list[StageOut])
async def list_stages(
    funnel: str | None = None,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Стадии воронки для доски/редактора. Без ``funnel`` — все стадии всех воронок.
    Первый вызов лениво материализует канон (``stages.py``) в таблицу — дальше источник
    истины редактируемый."""
    stmt = select(Stage).where(global_stage_filter()).order_by(Stage.funnel, Stage.sort_order)
    rows = (await session.execute(stmt)).scalars().all()
    if not rows:
        if session.get_bind().dialect.name == "sqlite":
            # Read and write may use different SQLite snapshots. The write
            # checks global emptiness again inside its own transaction.
            await session.rollback()
            await seed_empty_sqlite_stage_catalog(session)
            await session.commit()
        else:
            session.add_all([Stage(**row) for row in canonical_stages()])
            try:
                await session.commit()
            except IntegrityError:  # гонка параллельного первого GET — сид уже сделан рядом
                await session.rollback()
        rows = (await session.execute(stmt)).scalars().all()
    if funnel is not None:
        rows = [r for r in rows if r.funnel == funnel]
    return rows


def _require_global_stage_editor(user: CurrentUser = Depends(get_current_user)) -> None:
    if not can_edit_global_sales_stages(user):
        raise HTTPException(403, "Общий справочник стадий может изменять только директор")


def _guard_incoming_stage_definition(stage: Stage, changes: dict) -> None:
    if stage.code == INCOMING_DEAL_STAGE and (
        changes.get("funnel", stage.funnel) != DEFAULT_FUNNEL
        or changes.get("kind", stage.kind) != "normal"
        or changes.get("is_active", stage.is_active) is not True
    ):
        raise HTTPException(422, "Начальная стадия новых клиентов должна оставаться активной обычной стадией")


@router.post("/stages", response_model=StageOut, status_code=201,
             dependencies=[Depends(_require_global_stage_editor)])
async def create_stage(
    payload: StageCreate,
    session: AsyncSession = Depends(get_session),
):
    """Добавить стадию воронки (редактор стадий)."""
    if payload.code.startswith(ORGANIZATION_STAGE_PREFIX):
        raise HTTPException(422, "Код зарезервирован для стадий юрлица")
    await lock_stage_catalog(session, editing=True)
    exists = (
        await session.execute(select(Stage).where(Stage.code == payload.code))
    ).scalars().first()
    if exists is not None:
        raise HTTPException(status_code=409, detail="Стадия с таким кодом уже есть")
    stage = Stage(**payload.model_dump())
    _guard_incoming_stage_definition(stage, {})
    if (stage.code != INCOMING_DEAL_STAGE
            and await session.scalar(select(Stage.id).where(global_stage_filter()).limit(1)) is None):
        # Replacing the fallback with the first configured column must keep
        # the intake stage available to conversions waiting for outbox delivery.
        session.add(Stage(**canonical_stages()[0]))
    if stage.kind == "lost" and stage.is_active and await session.scalar(
        select(Deal.id).where(Deal.funnel == stage.funnel, Deal.stage == stage.code).limit(1)
    ):
        raise HTTPException(409, "Cannot reclassify a populated stage as lost")
    session.add(stage)
    await session.commit()
    return stage


@router.patch("/stages/{code}", response_model=StageOut,
              dependencies=[Depends(_require_global_stage_editor)])
async def update_stage(
    code: str,
    payload: StageUpdate,
    session: AsyncSession = Depends(get_session),
):
    """Изменить стадию (имя/порядок/вероятность/тип/цвет/активность)."""
    await lock_stage_catalog(session, editing=True)
    stage = (
        await session.execute(select(Stage).where(Stage.code == code, global_stage_filter()))
    ).scalars().first()
    if stage is None:
        raise HTTPException(status_code=404, detail="Стадия не найдена")
    from modules.sales.deal_loss import guard_stage_definition
    changes = payload.model_dump(exclude_unset=True)
    _guard_incoming_stage_definition(stage, changes)
    await guard_stage_definition(session, stage, changes)
    for field, value in changes.items():
        setattr(stage, field, value)
    await session.commit()
    return stage


@router.delete("/stages/{code}", status_code=204, dependencies=[Depends(_require_global_stage_editor)])
async def delete_stage(
    code: str,
    session: AsyncSession = Depends(get_session),
):
    """Удалить стадию пустой воронки, если на неё не ссылаются сделки."""
    await lock_stage_catalog(session, editing=True)
    stage = (
        await session.execute(select(Stage).where(Stage.code == code, global_stage_filter()))
    ).scalars().first()
    if stage is None:
        raise HTTPException(status_code=404, detail="Стадия не найдена")
    if stage.code == INCOMING_DEAL_STAGE:
        raise HTTPException(409, "Начальную стадию новых клиентов нельзя удалить")
    if await session.scalar(select(Deal.id).where(Deal.funnel == stage.funnel).limit(1)):
        raise HTTPException(409, "В воронке уже есть сделки. Удаление стадии недоступно.")
    in_use = (
        await session.execute(select(func.count()).select_from(Deal).where(Deal.stage == code))
    ).scalar()
    if in_use:
        raise HTTPException(
            status_code=409,
            detail=f"В стадии есть сделки ({in_use}) — перенесите их или деактивируйте стадию",
        )
    await session.delete(stage)
    await session.commit()


MONTH_PERIOD_RE = re.compile(r"^(\d{4})-(\d{2})$")


async def _month_facts(session: AsyncSession, year: int, month: int) -> dict[str, float]:
    """Факт метрик за календарный месяц (Activity-агрегат + операционные факты).

    Зеркалит месячную ветку ``/kpis``: ручные ``Activity`` за месяц, поверх — операционные
    факты (звонки/выручка/сделки) для ключей, где они важнее ручной отметки. Нужен для
    кумулятивного добора: факт прошлых месяцев года.
    """
    _, days_in_month = calendar.monthrange(year, month)
    start, end = date(year, month, 1), date(year, month, days_in_month)
    rows = await session.execute(
        select(Activity.kpi_key, func.coalesce(func.sum(Activity.value), 0))
        .where(Activity.date >= start, Activity.date <= end)
        .group_by(Activity.kpi_key)
    )
    facts = {key: float(total) for key, total in rows.all()}
    ops = await compute_operational_kpi_facts(session, start, end)
    for key, value in ops.items():
        if key in OPERATIONAL_KPI_KEYS or key in BOARD_EXTRA_TARGETS:
            facts[key] = value
    return facts


# gross_profit факт структурно = 0 (compute_operational_kpi_facts) → кумулятивный добор был бы
# = полному плану прошлых месяцев (цель раздувается монотонно). Исключаем из добора, пока нет
# реального факта прибыли. # ponytail: включить, когда появится landed-cost факт.
_NO_CARRYOVER = {"gross_profit"}


async def _owner_plan_overrides(
    session: AsyncSession, owner_id: int, plan_month_key: str
) -> tuple[dict[str, float], dict[str, float]]:
    """Согласованный план продавца как «План» метрик + кумулятивный добор до годовой цели.

    Возвращает ``(current, carryover)``: ``current[metric]`` — target одобренного плана
    (``period_type='month'``) на ``plan_month_key``; ``carryover[metric]`` — Σ(план прошлых
    месяцев года) − Σ(факт тех месяцев). Знак любой: недобор поднимает цель, перевыполнение
    её симметрично снижает (банкуется). Добор применяет вызывающий код ТОЛЬКО к деньги-метрикам.

    # ponytail: помесячный пересчёт факта (по одному агрегату на каждый прошлый месяц с планом);
    # если планов много — материализовать факт периода/кэш.
    """
    year = plan_month_key[:4]
    rows = (
        await session.execute(
            select(PlanTarget).where(
                PlanTarget.owner_id == owner_id,
                PlanTarget.status == "approved",
                PlanTarget.period_type == "month",
                PlanTarget.period_key.like(f"{year}-%"),
            )
        )
    ).scalars().all()
    current: dict[str, float] = {}
    past: dict[str, list[str]] = defaultdict(list)  # metric -> [period_key, …]
    past_target: dict[tuple[str, str], float] = {}   # (metric, period_key) -> target
    for p in rows:
        if p.period_key == plan_month_key:
            current[p.metric] = float(p.target)
        elif p.period_key < plan_month_key:
            past[p.metric].append(p.period_key)
            past_target[(p.metric, p.period_key)] = float(p.target)
    carryover: dict[str, float] = {}
    if past:
        past_keys = {pk for keys in past.values() for pk in keys}
        month_facts = {
            pk: await _month_facts(session, int(pk[:4]), int(pk[5:7])) for pk in past_keys
        }
        for metric, keys in past.items():
            if metric in _NO_CARRYOVER:
                continue
            plan_sum = sum(past_target[(metric, pk)] for pk in keys)
            fact_sum = sum(month_facts[pk].get(metric, 0.0) for pk in keys)
            carryover[metric] = plan_sum - fact_sum
    return current, carryover


@router.get("/kpis", response_model=list[KpiOut])
async def kpis(
    period: str = "day",
    owner_id: int | None = None,
    session: AsyncSession = Depends(get_session),
):
    """Показатели «План/Факт» за период (день/неделя/месяц/квартал/год, sales-34).

    Факт — сумма активностей за окно периода (от последней даты назад); план —
    дневная цель, масштабированная на число рабочих дней периода. Период также
    принимает конкретный месяц вида ``"YYYY-MM"`` (напр. ``"2026-05"``) — тогда
    окно факта фиксировано на этот календарный месяц (а не «от последней даты
    назад»), а план масштабируется на число рабочих дней (пн-пт) этого месяца.

    ``owner_id`` (опц.): если у продавца есть согласованный (``approved``) месячный план
    по метрике, «План» = его target ВМЕСТО дневной цели × mult; для деньги-метрик к нему
    добавляется кумулятивный добор до годовой цели (недобор прошлых месяцев года поднимает
    цель, перевыполнение — снижает). Без ``owner_id`` — прежнее поведение (доска не меняется).
    """
    targets = (
        await session.execute(select(KpiTarget).order_by(KpiTarget.sort_order))
    ).scalars().all()

    month_match = MONTH_PERIOD_RE.match(period)
    if month_match and not (
        1 <= int(month_match.group(1)) and 1 <= int(month_match.group(2)) <= 12
    ):
        month_match = None

    # Обе ветки вычисляют окно факта [start, end] и множитель плана mult; сам агрегат
    # по Activity выполняется ОДИН раз ниже (не дублируем запрос — иначе правки логики
    # факта разъезжаются между «месяцем» и relative-периодом).
    if month_match:
        year, month = int(month_match.group(1)), int(month_match.group(2))
        _, days_in_month = calendar.monthrange(year, month)
        start: date | None = date(year, month, 1)
        end = date(year, month, days_in_month)
        mult = sum(
            1
            for day in range(1, days_in_month + 1)
            if date(year, month, day).weekday() < 5
        )
    else:
        latest = (await session.execute(select(func.max(Activity.date)))).scalar()
        start = None if latest is None else latest - timedelta(days=PERIOD_DAYS.get(period, 1) - 1)
        end = latest
        mult = PERIOD_MULT.get(period, 1)

    actuals: dict[str, float] = {}
    if start is not None:
        rows = await session.execute(
            select(Activity.kpi_key, func.coalesce(func.sum(Activity.value), 0))
            .where(Activity.date >= start, Activity.date <= end)
            .group_by(Activity.kpi_key)
        )
        actuals = {key: float(total) for key, total in rows.all()}
        if month_match and end is not None:
            facts = await compute_operational_kpi_facts(session, start, end)
            for key, value in facts.items():
                if key in OPERATIONAL_KPI_KEYS or key in BOARD_EXTRA_TARGETS:
                    actuals[key] = value

    # Согласованный план продавца как «План» метрики + кумулятивный добор (только деньги).
    plan_current: dict[str, float] = {}
    plan_carry: dict[str, float] = {}
    # Оверрайд согласованным месячным планом — ТОЛЬКО для месячного периода: месячный target
    # когерентен лишь с месячным окном факта (иначе цель месяца против факта дня/недели даёт
    # бессмысленный процент). День/неделя/квартал/год — прежнее поведение доски без оверрайда.
    if owner_id is not None and month_match:
        plan_current, plan_carry = await _owner_plan_overrides(session, owner_id, period)

    def _pct(actual: float, target: float, overridden: bool) -> int:
        if target > 0:
            return round(min(100.0, actual / target * 100))
        # добор ушёл в минус (перевыполнение банкуется) → план перекрыт; иначе цели нет
        return 100 if overridden else 0

    result: list[KpiOut] = []
    seen: set[str] = set()
    for t in targets:
        actual = actuals.get(t.key, 0.0)
        target = float(t.target) * mult
        overridden = owner_id is not None and t.key in plan_current
        if overridden:
            target = plan_current[t.key]
            if t.unit == "money":
                target += plan_carry.get(t.key, 0.0)
        result.append(
            KpiOut(
                key=t.key,
                title=t.title,
                target=target,
                actual=actual,
                percent=_pct(actual, target, overridden),
                unit=t.unit,
                icon=t.icon,
                tone=t.tone,
            )
        )
        seen.add(t.key)
    # Метрики первичного ряда доски, отсутствующие в kpi_target.
    for key, (title, unit, icon, tone, daily) in BOARD_EXTRA_TARGETS.items():
        if key in seen:
            continue
        actual = actuals.get(key, 0.0)
        target = daily * mult
        overridden = owner_id is not None and key in plan_current
        if overridden:
            target = plan_current[key]
            if unit == "money":
                target += plan_carry.get(key, 0.0)
        result.append(
            KpiOut(
                key=key,
                title=title,
                target=target,
                actual=actual,
                percent=_pct(actual, target, overridden),
                unit=unit,
                icon=icon,
                tone=tone,
            )
        )
    return result


@router.post("/activities", status_code=201)
async def create_activity(payload: ActivityCreate, session: AsyncSession = Depends(get_session)):
    """Отметить активность. Без даты — добавляется в текущий отчётный день."""
    day = payload.date
    if day is None:
        day = (await session.execute(select(func.max(Activity.date)))).scalar() or date.today()
    session.add(
        Activity(
            kpi_key=payload.kpi_key,
            owner=payload.owner,
            value=Decimal(str(payload.value)),
            date=day,
        )
    )
    await session.commit()
    return {"ok": True, "date": str(day)}


router.add_api_route(
    "/work/queue", get_sales_work_queue, methods=["GET"], response_model=SalesWorkQueuePage,
    name="get_sales_work_queue", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/queue/continuation", preview_sales_work_continuation, methods=["POST"], response_model=SalesWorkQueuePage,
    name="preview_sales_work_continuation", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/history", get_sales_work_history, methods=["GET"], response_model=SalesWorkHistoryPage,
    name="get_sales_work_history", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/deals/{deal_id}/contacts/{request_key}/undo", undo_work_contact, methods=["POST"],
    response_model=WorkContactUndoResult, name="undo_work_contact", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/deals/{deal_id}/refusals/{request_key}/undo", undo_work_refusal, methods=["POST"],
    response_model=WorkContactUndoResult, name="undo_work_refusal", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/drafts/{deal_id}", get_sales_work_drafts, methods=["GET"], response_model=SalesWorkDraftContext,
    name="get_sales_work_drafts", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/work/drafts/{deal_id}/{outcome}", put_sales_work_draft, methods=["PUT"],
    response_model=SalesWorkDraftVersion, name="put_sales_work_draft", route_class_override=PrivateNoStoreRoute,
)


@router.get("/deals", response_model=list[DealRead])
async def list_deals(
    stuck_days: int = 0,
    has_open_task: bool | None = None,
    funnel: str = "",
    owner: str = "",
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Плоский список сделок. ``stuck_days>0`` — только «висяки» (SALES-43): открытые
    сделки без смены стадии дольше N дней. ``has_open_task=false`` — открытые сделки
    без единой открытой задачи (отчёт «брошенные», SALES-41)."""
    query = scope_deals(select(Deal), access).order_by(Deal.id)
    if funnel:
        query = query.where(Deal.funnel == funnel)
    if owner:
        query = query.where(Deal.owner == owner)
    if stuck_days > 0:
        catalog = await active_stage_catalog(session)
        working_pairs = [key for key, stage in catalog.items() if stage["kind"] == "normal"]
        cutoff = _utcnow() - timedelta(days=stuck_days)
        working = query.where(tuple_(Deal.funnel, Deal.stage).in_(working_pairs))
        reversals = await _stage_reversals(session, working)
        candidates = working.where(or_(Deal.stage_changed_at < cutoff, Deal.id.in_(reversals)))
        deals = (await session.scalars(candidates)).all()
        restored = await _restored_stage_entries(session, candidates, deals, reversals=reversals)
        return [deal for deal in deals
                if (entered := restored.get(deal.id, deal.stage_changed_at)) is not None and entered < cutoff]
    elif has_open_task is False:
        catalog = await active_stage_catalog(session)
        active_pairs = [key for key, stage in catalog.items() if stage["kind"] in {"normal", "cond_lost"}]
        open_deal_ids = (
            select(DealTask.deal_id).where(DealTask.status == "open", DealTask.deal_id.is_not(None)).distinct()
        )
        query = query.where(tuple_(Deal.funnel, Deal.stage).in_(active_pairs), Deal.id.notin_(open_deal_ids))
    return (await session.scalars(query)).all()


async def get_deal(
    deal_id: int,
    request: Request,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Одна сделка по id с позициями номенклатуры (со связью к SKU)."""
    deal = await visible_deal_or_404(session, deal_id, access)

    rows = (
        await session.execute(select(DealItem).where(DealItem.deal_id == deal_id))
    ).scalars().all()
    origin_facts = await _origin_read_facts(session, rows)
    if origin_facts is not None:
        _, employee_id, _, locked_deals = await _lock_origin_read_context(
            session, request, user, [deal_id], origin_facts,
        )
        if deal_id not in locked_deals:
            raise HTTPException(409, "Сделка изменилась; требуется повторная сверка")
        deal = locked_deals[deal_id]
        locked_rows = (await session.scalars(
            select(DealItem).where(DealItem.deal_id == deal_id)
            .order_by(DealItem.id)
            .with_for_update(read=True, of=DealItem)
            .execution_options(populate_existing=True)
        )).all()
        await _require_same_origin_read_facts(session, origin_facts, locked_rows)
        await _require_origin_read_warehouses(session, employee_id, origin_facts)
        rows = locked_rows
    skus: dict[int, Sku] = {}
    if rows:
        sku_ids = [r.sku_id for r in rows]
        skus = {
            s.id: s
            for s in (
                await session.execute(select(Sku).where(Sku.id.in_(sku_ids)))
            ).scalars().all()
        }
    # цены клиенту по позициям (Price Engine): последняя и минимальная
    price_map: dict[str, tuple[float, float]] = {}
    codes = [skus[r.sku_id].code for r in rows if r.sku_id in skus]
    if codes:
        quotes = (
            await session.execute(
                select(PriceQuote)
                .where(
                    PriceQuote.counterparty == deal.counterparty,
                    PriceQuote.sku_code.in_(codes),
                )
                .order_by(PriceQuote.id)
            )
        ).scalars().all()
        grouped: dict[str, list[float]] = defaultdict(list)
        for q in quotes:
            grouped[q.sku_code].append(float(q.price))
        price_map = {c: (v[-1], min(v)) for c, v in grouped.items()}

    catalog_prices = await _saved_catalog_price_map(session, rows)
    items = [
        DealItemOut(
            id=r.id,
            sku_id=r.sku_id,
            code=skus[r.sku_id].code if r.sku_id in skus else "",
            title=skus[r.sku_id].title if r.sku_id in skus else "",
            unit=skus[r.sku_id].unit if r.sku_id in skus else "",
            qty=float(r.qty),
            unit_price=float(r.unit_price) if r.unit_price is not None else None,
            last_price=price_map.get(skus[r.sku_id].code, (None, None))[0]
            if r.sku_id in skus
            else None,
            min_price=price_map.get(skus[r.sku_id].code, (None, None))[1]
            if r.sku_id in skus
            else None,
            catalog_price=catalog_prices.get(r.id),
            origin_selection=_origin_selection_view(r),
        )
        for r in rows
    ]

    docs = (
        await session.execute(
            select(DealDocument).where(DealDocument.deal_id == deal_id).order_by(DealDocument.id)
        )
    ).scalars().all()
    documents = [DocumentOut.model_validate(d) for d in docs]

    stage_org = await _stage_organization_for_actor(session, core, user, access, deal.id)
    active_stages = await _board_stages(session, deal.funnel, organization_id=stage_org)
    if stage_org is not None and any(stage["id"].startswith(ORGANIZATION_STAGE_PREFIX) for stage in active_stages):
        from modules.sales.crm_board_columns import organization_stage_columns

        columns = await organization_stage_columns(session, stage_org, deal.funnel)
        for stage in active_stages:
            column = columns.get(stage["id"])
            if column is not None:
                stage.update(title=column.title, description=column.description, color=column.color)
    stage_info = next((stage for stage in active_stages if stage["id"] == deal.stage), None)
    if stage_info is None:
        # Keep the recorded stage visible when it is no longer on the active board.
        saved = await session.scalar(
            select(Stage).where(Stage.code == deal.stage, Stage.funnel == deal.funnel, global_stage_filter())
        )
        if saved is not None:
            stage_info = {"id": saved.code, "title": saved.title, "color": saved.color,
                          "kind": saved.kind, "probability": saved.probability}
        else:
            historical = next(
                (stage for stage in canonical_stages() if stage["code"] == deal.stage and stage["funnel"] == deal.funnel),
                None,
            )
            if historical is not None:
                stage_info = {**historical, "id": historical["code"]}

    from modules.hr.models import Employee

    owner_name = None
    if deal.owner_id is not None:
        owner_name = await session.scalar(scope_deals(
            select(Employee.full_name).select_from(Deal).join(Employee, Employee.id == Deal.owner_id).where(
                Deal.id == deal.id, Deal.owner_id == deal.owner_id, Employee.status == "active",
            ), access,
        ))
    step_task = None
    if deal.next_step_at is not None:
        from core.services.crm_work_intake import deal_intake_sources
        from modules.sales.next_step_command import work_task_digest

        atomic, meeting = await step_sources_available(session)
        if atomic or meeting:
            intake_enabled = await deal_intake_sources(session)
            task_row = (await session.execute(scope_deals(
                select(DealTask, Employee.full_name)
                .select_from(Deal)
                .join(DealTask, DealTask.id == current_step_task_id(atomic, meeting, intake_enabled=intake_enabled))
                .outerjoin(Employee, Employee.id == DealTask.assignee_id)
                .where(Deal.id == deal.id, Deal.next_step_at == deal.next_step_at,
                       Deal.next_step.is_not_distinct_from(deal.next_step),
                       Deal.owner_id.is_not_distinct_from(deal.owner_id)), access,
            ))).one_or_none()
            if task_row is not None:
                task, assignee_name = task_row
                step_task = CurrentStepTaskOut(id=task.id, assignee_id=task.assignee_id,
                                               assignee_name=(assignee_name or "").strip() or None,
                                               due_at=task.due_at, kind=task.kind, fingerprint=work_task_digest(task))
    restored = await _restored_stage_entries(session, select(Deal).where(Deal.id == deal.id), [deal])
    return DealDetailOut(
        **DealRead.model_validate(deal).model_dump(),
        stage_entered_at=_stage_entry_utc(restored.get(deal.id, deal.stage_changed_at)),
        edit_token=deal_edit_token(deal),
        card_edit_token=deal_edit_token(deal, card=True),
        owner_name=(owner_name or "").strip() or None,
        next_step_task=step_task,
        items=items,
        documents=documents,
        counterparty_ref=await _counterparty_ref(session, deal),
        stage_info=stage_info,
        active_stages=active_stages,
        card_rules=(await read_deal_card_rules(session, core, deal, user)
                    if stage_org is not None or not deal.stage.startswith(ORGANIZATION_STAGE_PREFIX) else None),
    )


router.add_api_route(
    "/deals/{deal_id}", get_deal, methods=["GET"], response_model=DealDetailOut,
    route_class_override=OriginHistoryNoStoreRoute,
)


async def deal_catalog_price_context(
    deal_id: str,
    request: Request,
    expected_organization_id: str = Query(...),
    expected_installation_revision: str = Query(...),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    try:
        versions = request.query_params.getlist("context_version")
        if versions and versions != ["2"]:
            raise HTTPException(422, "context_version must be supplied once as 2")
        context_version = 2 if versions else 1
        result = await read_deal_catalog_price_context(
            session, core, user, access,
            deal_id=_ascii_integer(deal_id, "deal_id"),
            organization_id=_ascii_integer(expected_organization_id, "expected_organization_id"),
            installation_revision=_ascii_integer(
                expected_installation_revision, "expected_installation_revision",
            ),
            context_version=context_version,
        )
        # Keep the v1 response model/serialization exactly as before. Materialize
        # v2 before releasing locks; the v1 response model must not strip identity.
        response = JSONResponse(result.model_dump(mode="json")) if context_version == 2 else result
        await session.rollback()
        return response
    except Exception:
        await session.rollback()
        raise


router.add_api_route(
    "/deals/{deal_id}/catalog-price-context", deal_catalog_price_context,
    methods=["GET"], response_model=DealCatalogPriceContextOut,
    name="deal_catalog_price_context", route_class_override=PrivateNoStoreRoute,
)


async def update_deal_catalog_price_context_v2(
    deal_id: str,
    payload: DealCatalogPriceCurrencyPatchV2,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    from modules.sales.catalog_price_context_mutation import update_deal_price_currency_v2

    return await update_deal_price_currency_v2(
        session, core, user, _ascii_integer(deal_id, "deal_id"), payload,
    )


router.add_api_route(
    "/deals/{deal_id}/catalog-price-context", update_deal_catalog_price_context_v2,
    methods=["PATCH"], response_model=DealCatalogPriceCurrencyPatchV2Out,
    name="update_deal_catalog_price_context_v2", route_class_override=PrivateNoStoreRoute,
)


async def _stage_kind_map(session: AsyncSession, funnel: str, *, organization_id: int | None = None) -> dict[str, str]:
    """code → kind (won|lost|cond_lost|normal) для активных стадий воронки.

    Источник — таблица ``Stage``; если для воронки она не материализована (пусто),
    фолбэк на канон ``stages.py``. Общий резолвер для win_deal (won-код воронки) и
    update_deal (терминальность стадии при реверсе) — цикл 18 верификации.
    """
    rows = (
        await session.execute(
            select(Stage.code, Stage.kind, Stage.is_active)
            .where(Stage.funnel == funnel, await stage_scope_filter(session, organization_id))
            .order_by(Stage.sort_order)
        )
    ).all()
    if rows:
        return {code: kind for code, kind, active in rows if active}
    return {s["code"]: s["kind"] for s in canonical_stages() if s["funnel"] == funnel}


async def _won_pairs(session: AsyncSession) -> set[tuple[str, str]]:
    """(funnel, код_стадии) c kind == "won" по ВСЕМ известным воронкам (канон ``FUNNELS`` +
    материализованные в ``sales.stage``) — won-код стадии свой у каждой воронки
    (``won``/``rp_won``/``tn_won``). Общий резолвер для ``/journal`` и ``/plan-sources``.
    """
    funnel_codes = {f["code"] for f in FUNNELS}
    funnel_codes |= set((await session.execute(select(Stage.funnel).distinct())).scalars().all())
    pairs: set[tuple[str, str]] = set()
    for funnel in funnel_codes:
        kind_map = await _stage_kind_map(session, funnel)
        pairs |= {(funnel, code) for code, kind in kind_map.items() if kind == "won"}
    return pairs


_STAGE_DOCUMENT_KINDS = {
    ("new_clients", "invoice"): "invoice",
    ("new_clients", "protected"): "invoice",
    ("new_clients", "contract"): "contract",
    ("repeat_clients", "rp_invoice"): "invoice",
    ("repeat_clients", "rp_contract"): "contract",
}


async def _current_stage_documents(
    session: AsyncSession, deal_id: int | None, kind: str, today: date,
) -> list[DealDocument]:
    if deal_id is None:
        return []
    invoice = kind == "invoice"
    statuses = ("issued", "posted", "paid") if invoice else ("posted", "paid")
    query = select(DealDocument).where(
        DealDocument.deal_id == deal_id, DealDocument.kind == kind,
        DealDocument.status.in_(statuses), DealDocument.superseded_by_id.is_(None),
        DealDocument.cancelled_at.is_(None), DealDocument.issued_at.is_not(None),
    )
    if invoice:
        query = query.where(originals.invoice_valid_on(today))
    ownership = await session.get(DealOwnership, deal_id) if invoice else None
    valid = []
    for document in (await session.scalars(query)).all():
        try:
            originals.original(document, issued_only=True)
            if invoice:
                await erp_issuance.verified_receipt(session, document, ownership.organization_id if ownership else None)
        except (HTTPException, ValueError, KeyError, TypeError, AttributeError, ArithmeticError):
            continue
        valid.append(document)
    return valid


async def _stage_invoice_contract_pair(session, deal_id, invoices, contracts) -> bool:
    versions = {(invoice.id, invoice.version): invoice for invoice in invoices}
    unbound_contract_ids = []
    for contract in contracts:
        try:
            pair = originals.contract_invoice_reference(contract)
            invoice = versions.get(pair)
            if invoice is not None:
                originals.require_same_package_parties(invoice, contract)
                return True
        except (ValueError, TypeError, KeyError, AttributeError):
            continue
        if pair is None:
            unbound_contract_ids.append(contract.id)
    if not unbound_contract_ids:
        return False
    package = await session.scalar(select(DocumentPackage.id).where(
        DocumentPackage.deal_id == deal_id,
        DocumentPackage.invoice_id.in_([invoice.id for invoice in invoices]),
        DocumentPackage.contract_id.in_(unbound_contract_ids),
    ).limit(1))
    return package is not None


def _meeting_required() -> HTTPException:
    return HTTPException(422, {"code": "crm_stage_fields_required", "missing": ["meeting_task"]})


def _conditional_refusal_required() -> HTTPException:
    return HTTPException(422, {
        "code": "crm_conditional_refusal_requires_deferral",
        "message": "Чтобы отложить сделку, сохраните условный отказ с причиной и датой возврата.",
    })


async def _meeting_for_stage(session: AsyncSession, deal_id: int) -> DealTask:
    meeting = await next_meeting(session, deal_id)
    if meeting is None:
        raise _meeting_required()
    return meeting


async def _require_crm_stage_fields(
    session: AsyncSession, client_id: int, funnel: str, stage: str, *,
    deal_id: int | None, title: str | None, next_step: str | None, next_step_at: datetime | None,
) -> None:
    missing: list[str] = []
    if (funnel, stage) == ("new_clients", "qual"):
        contact = crm_contacts.CrmClientContact
        if await session.scalar(select(contact.id).where(contact.crm_client_id == client_id).limit(1)) is None:
            missing.append("contact")
        if not (title or "").strip():
            missing.append("need")
    now = datetime.now(ZoneInfo("Europe/Minsk"))
    document_kind = _STAGE_DOCUMENT_KINDS.get((funnel, stage))
    if document_kind is not None:
        documents = await _current_stage_documents(session, deal_id, document_kind, now.date())
        if not documents:
            missing.append(document_kind)
        elif document_kind == "contract":
            invoices = await _current_stage_documents(session, deal_id, "invoice", now.date())
            if not invoices:
                missing.append("invoice")
            elif not await _stage_invoice_contract_pair(session, deal_id, invoices, documents):
                missing.append("invoice_contract_link")
    if not (next_step or "").strip():
        missing.append("next_step")
    minsk_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if next_step_at is None or next_step_at < _task_naive_utc(minsk_start):
        missing.append("next_step_at")
    if missing:
        raise HTTPException(422, {"code": "crm_stage_fields_required", "missing": missing})


@router.get("/deals/{deal_id}/funnel-transition", response_model=DealFunnelTransitionPreview)
async def preview_deal_funnel_transition(
    deal_id: int, response: Response,
    funnel: str = Query(..., min_length=1, max_length=32),
    stage: str = Query(..., min_length=1, max_length=32),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    from modules.sales.deal_loss import lock_mutation

    response.headers["Cache-Control"] = "private, no-store"
    deal, _, _ = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True, read_only=True)
    actor, effective_user, access = await lock_current_deal_writer(session, core, user, deal)
    return await _funnel_transition_preview(session, core, deal, effective_user, access, funnel, stage, actor.id)


async def _funnel_transition_preview(session, core, deal, user, access, funnel, stage, actor_id):
    from modules.sales.deal_loss import assert_not_pending

    await assert_not_pending(session, deal.id)
    stage_org = await require_transition_stage_organization(session, core, user, access, deal, stage)
    await lock_stage_catalog(session)
    if deal.funnel == funnel:
        raise HTTPException(422, "Выберите другую воронку")
    chosen = await session.scalar(select(Stage).where(
        Stage.funnel == funnel, Stage.code == stage, Stage.kind == "normal", Stage.is_active.is_(True),
        await stage_scope_filter(session, stage_org),
    ))
    if chosen is None:
        raise HTTPException(422, "Выберите действующий рабочий этап целевой воронки")
    await guard_tender_stage(session, deal, (funnel, stage))
    rules = await read_deal_card_rules(session, core, deal, user, target=(funnel, stage))
    if rules is not None and not rules.stage_available:
        raise HTTPException(409, "Целевой этап изменился. Обновите сведения")
    task = await renewable_funnel_step_task(session, core, deal) if rules and rules.step_scope else None
    return DealFunnelTransitionPreview(
        deal_id=deal.id, target_funnel=funnel, target_stage=stage, target_stage_id=chosen.id, target_stage_title=chosen.title,
        expected_transition=DealExpectedTransition(
            version=1, funnel=deal.funnel, stage=deal.stage,
            next_step=deal.next_step, next_step_at=deal.next_step_at,
        ),
        expected_edit_token=deal_edit_token(deal, card=True),
        target_card_rule_version=rules.version if rules is not None else 0,
        target_card_rules=rules,
        renewable_task_id=task.id if task else None,
        renewal_principal=f"app_user:{actor_id}" if task else None,
    )


@router.patch("/deals/{deal_id}/funnel-transition/task-deadline", response_model=DealFunnelTransitionPreview)
async def update_funnel_transition_task_deadline(
    deal_id: int, payload: DealFunnelTaskDeadlineUpdate, response: Response,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    from modules.sales.deal_loss import lock_mutation

    response.headers["Cache-Control"] = "private, no-store"
    deal, _, _ = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True)
    scope = await resolve_card_step_scope(session, deal_id, payload.organization_id, payload.installation_revision)
    actor, user, access = await lock_current_deal_writer(session, core, user, deal)
    if f"app_user:{actor.id}" != payload.expected_principal:
        raise HTTPException(409, "Пользователь изменился. Откройте сделку заново")
    await scope.check_actor(session, actor, deal)
    target = (payload.target_funnel, payload.target_stage)
    preview = await _funnel_transition_preview(session, core, deal, user, access, *target, actor.id)
    if (preview.expected_edit_token, preview.target_stage_id, preview.target_card_rule_version,
            preview.renewable_task_id) != (
            payload.expected_edit_token, payload.target_stage_id, payload.target_card_rule_version,
            payload.expected_task_id,
    ):
        raise HTTPException(409, "Сделка, задача или правила изменились. Обновите сведения о переводе")
    await renew_funnel_step_deadline(session, core, deal, user, payload)
    result = await _funnel_transition_preview(session, core, deal, user, access, *target, actor.id)
    await session.commit()
    return result


@router.patch("/deals/{deal_id}", response_model=DealEditResult)
async def update_deal(
    deal_id: int,
    payload: DealUpdate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Частично обновить сделку. Смена стадии (drag&drop) пишется в историю и
    обновляет ``stage_changed_at`` через единый хелпер ``record_stage`` (SALES-43)."""
    repo = DealRepository(session)
    from modules.sales.deal_loss import guard_patch, lock_mutation
    claimed_user = user
    try:
        deal, access, user = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True)
        if payload.expected_transition is not None:
            _, user, access = await lock_current_deal_writer(session, core, claimed_user, deal)
        data = payload.model_dump(exclude_unset=True)
        data.pop("expected_transition", None)
        resume_event_id = data.pop("expected_deferral_event_id", None)
        data.pop("next_step_if_empty", None)
        data.pop("use_meeting_for_next_step", None)
        data.pop("custom_update", None)
        expected_card_rule_version = data.pop("expected_card_rule_version", None)
        target_card_rule_version = data.pop("target_card_rule_version", None)
        target_stage_id = data.pop("target_stage_id", None)
        rule_version = target_card_rule_version if target_card_rule_version is not None else expected_card_rule_version
        expected_token = data.pop("expected_edit_token", None)
        changes_price_currency = "catalog_price_currency" in payload.model_fields_set
        if changes_price_currency:
            user, access = await authorize_deal_price_identity(
                session, core, claimed_user, deal, permission="sales.deal.write",
            )
        if changes_price_currency or "expected_edit_token" in payload.model_fields_set:
            if expected_token is None:
                raise HTTPException(422, "An edit token is required when supplied")
            if expected_token != deal_edit_token(deal, card=rule_version is not None):
                raise HTTPException(409, "Deal fields changed; refresh before saving")
        expected_transition = payload.expected_transition
        if expected_transition is not None and (
            deal.funnel, deal.stage, deal.next_step, _task_naive_utc(deal.next_step_at)
        ) != (
            expected_transition.funnel, expected_transition.stage,
            expected_transition.next_step, expected_transition.next_step_at,
        ):
            raise HTTPException(409, "Deal transition changed; refresh before saving")
        stage_org = await require_transition_stage_organization(session, core, user, access, deal, data.get("stage"))
        if payload.use_meeting_for_next_step:
            if (deal.funnel != MEETING_STAGE[0] or deal.next_step_at is None
                    or _task_naive_utc(deal.next_step_at) >= _utcnow()):
                raise HTTPException(409, "Заменить можно просроченный следующий шаг сделки")
            await lock_stage_catalog(session)
            kinds = await _stage_kind_map(session, deal.funnel, organization_id=stage_org)
            if kinds.get(deal.stage) != "normal" or kinds.get(MEETING_STAGE[1]) != "normal":
                raise HTTPException(409, "Этап встречи недоступен в этой воронке")
            meeting = await _meeting_for_stage(session, deal.id)
            previous_task_id = await current_meeting_binding(session, deal.id)
            await require_deal_rules(
                session, core, deal, deal.funnel, deal.stage, step_from_meeting(meeting), meeting=meeting,
            )
            await apply_meeting_step(session, deal, meeting, previous_task_id=previous_task_id, actor=user.username)
            result = DealEditResult(**DealRead.model_validate(deal).model_dump(), edit_token=deal_edit_token(deal),
                                    meeting_step_task_id=meeting.id)
            await session.commit()
            return result
        if changes_price_currency:
            await validate_deal_price_currency(session, payload.catalog_price_currency)
        repair_owner = rule_version is not None and "owner_id" in data
        repair_party = rule_version is not None and "counterparty_id" in data
        if expected_transition is None and (repair_owner or repair_party or payload.custom_update is not None):
            _, user, access = await lock_current_deal_writer(session, core, claimed_user, deal)
        if repair_owner:
            if not is_super(user.roles):
                raise HTTPException(403, "Для назначения ответственного требуется полномочие руководителя")
            if deal.owner_id is not None:
                raise HTTPException(409, "Ответственный уже назначен. Обновите карточку")
        if repair_party:
            await prepare_missing_card_party(session, deal, access, data)
        await prepare_party_change(session, data, deal=deal)
        if access.own_only:
            # Check a supplied value before overwriting it with self: otherwise a
            # client could attempt reassignment and receive a misleading success.
            owner_id, owner_name = await resolve_owner_assignment(
                session, access, data.get("owner_id")
            )
            data["owner_id"] = owner_id
            data["owner"] = owner_name
        elif "owner_id" in data:
            owner_id, owner_name = await resolve_owner_assignment(session, access, data["owner_id"], repair=repair_owner)
            data["owner_id"] = owner_id
            if owner_name is not None:
                data["owner"] = owner_name
        elif "owner" in data and data["owner"] != deal.owner:
            # The existing frontend still submits a free-text display owner.  It
            # cannot claim a numeric identity: a changed unconfirmed name clears
            # the previous binding, while an unchanged form value preserves it.
            data["owner_id"] = None
        if deal.crm_client_id is not None:
            client = await crm_clients.visible_client(session, deal.crm_client_id, access, lock=True)
            if data.get("owner_id", deal.owner_id) != client.owner_id:
                raise HTTPException(422, "Владелец сделки должен совпадать с владельцем CRM-клиента")
            if data.get("counterparty", client.name) != client.name:
                raise HTTPException(422, "Клиент сделки связан по ID; изменение названия здесь недоступно")
        # Match create and undo: resolve the CRM client before locking the stage catalog.
        target = (data.get("funnel", deal.funnel), data.get("stage", deal.stage))
        if target != (deal.funnel, deal.stage) or payload.next_step_if_empty is not None:
            await lock_stage_catalog(session)
        await guard_patch(session, deal, data)
        if target_card_rule_version is not None:
            active_id = await session.scalar(select(Stage.id).where(
                Stage.funnel == target[0], Stage.code == target[1], Stage.kind == "normal", Stage.is_active.is_(True),
                await stage_scope_filter(session, stage_org),
            ))
            if active_id is None or active_id != target_stage_id:
                raise HTTPException(409, "Целевой этап изменился. Обновите сведения")
        if expected_transition is not None:
            target_funnel = data.get("funnel") or deal.funnel
            target_stage = data.get("stage") or deal.stage
            if (target_funnel, target_stage) != (deal.funnel, deal.stage):
                if (await _stage_kind_map(session, target_funnel)).get(target_stage) in {"won", "lost"}:
                    raise HTTPException(422, "Для закрытия сделки используйте /win или /lose с причиной")
        auto_step = payload.next_step_if_empty
        if auto_step is not None:
            requested_stage = data.get("stage")
            target_funnel = data.get("funnel") if data.get("funnel") is not None else deal.funnel
            if (requested_stage is None or requested_stage == deal.stage
                    or (await _stage_kind_map(session, target_funnel, organization_id=stage_org)).get(requested_stage) != "normal"):
                raise HTTPException(422, "Следующий шаг можно добавить только при переходе в обычную стадию")
            if (target_funnel, requested_stage) != MEETING_STAGE and deal.next_step in (None, "") and deal.next_step_at is None:
                data["next_step"] = auto_step.text
                data["next_step_at"] = _task_naive_utc(auto_step.at)
        def audit_value(value):
            if isinstance(value, Decimal):
                return format(value, "f")
            if isinstance(value, (date, datetime)):
                return value.isoformat()
            return value
        new_stage = data.pop("stage", None)
        new_funnel = data.pop("funnel", None)
        # R5-3: нельзя двинуть сделку в стадию ЧУЖОЙ воронки — иначе сделка выпадает с обеих досок
        # (funnel=new_clients + stage=rp_won не существует ни в одной колонке). Валидируем против
        # стадий целевой воронки (новой, если меняем; иначе текущей).
        target_funnel = new_funnel if new_funnel is not None else deal.funnel
        effective_stage = new_stage if new_stage is not None else deal.stage
        stage_changed = (target_funnel, effective_stage) != (deal.funnel, deal.stage)
        if stage_changed:
            kinds = {
                stage["id"]: stage["kind"]
                for stage in await _board_stages(session, target_funnel, organization_id=stage_org)
            }
            if effective_stage not in kinds:
                raise HTTPException(422, "Нужна активная стадия целевой воронки")
            if resume_event_id is not None:
                latest = await session.scalar(select(DealStageEvent).where(DealStageEvent.deal_id == deal.id)
                    .order_by(DealStageEvent.changed_at.desc(), DealStageEvent.id.desc()).limit(1))
                deferred = await session.scalar(select(AuditLog.id).where(
                    AuditLog.entity_ref == f"deal:{deal.id}", AuditLog.action == "sales.deal.deferred",
                    AuditLog.detail["stage_event_id"].as_integer() == resume_event_id,
                ).limit(1))
                newer = await session.scalar(select(DealStageEvent.id).where(
                    DealStageEvent.deal_id == deal.id, DealStageEvent.id > resume_event_id,
                    DealStageEvent.source_ref.is_(None),
                ).limit(1))
                if (latest is None or latest.id != resume_event_id or deferred is None or deal.closed_date
                        or newer is not None
                        or kinds.get(deal.stage) != "cond_lost" or kinds[effective_stage] != "normal"
                        or (latest.from_stage, latest.to_stage) != (effective_stage, deal.stage)):
                    raise HTTPException(409, "Отложенная сделка изменилась. Проверьте историю этапов")
            if kinds[effective_stage] == "cond_lost":
                raise _conditional_refusal_required()
            await guard_tender_stage(session, deal, (target_funnel, effective_stage))
        meeting = None
        meeting_step_task_id = None
        if stage_changed and (target_funnel, effective_stage) == MEETING_STAGE:
            meeting = await _meeting_for_stage(session, deal.id)
            if {"next_step", "next_step_at"} & data.keys():
                raise HTTPException(422, "Следующий шаг и переход на встречу сохраняются отдельно")
            if not (deal.next_step or "").strip() and deal.next_step_at is None:
                data.update(step_from_meeting(meeting))
                meeting_step_task_id = meeting.id
        audited_fields = sorted((set(data) | {"stage", "funnel", "closed_date"}) & set(Deal.__table__.columns.keys()))
        previous = {name: audit_value(getattr(deal, name)) for name in audited_fields}
        if access.own_only or deal.crm_client_id is not None:
            if "closed_date" in data:
                raise HTTPException(422, "Дата закрытия управляется переходами /win и /lose")
            kinds = await _stage_kind_map(session, target_funnel, organization_id=stage_org)
            if effective_stage not in kinds:
                raise HTTPException(422, "Нужна активная стадия целевой воронки")
            if new_stage is not None and kinds[effective_stage] in {"won", "lost"}:
                raise HTTPException(422, "Для закрытия сделки используйте /win или /lose с причиной")
            if deal.crm_client_id is not None and "next_step_at" in data:
                try:
                    data["next_step_at"] = _task_naive_utc(data["next_step_at"])
                except OverflowError:
                    raise HTTPException(422, "Неверный срок следующего шага") from None
            if stage_changed and deal.crm_client_id is not None and kinds[effective_stage] == "normal":
                await _require_crm_stage_fields(
                    session, deal.crm_client_id, target_funnel, effective_stage,
                    deal_id=deal.id, title=data.get("title", deal.title), next_step=data.get("next_step", deal.next_step),
                    next_step_at=data.get("next_step_at", deal.next_step_at),
                )
        custom_changes, custom_receipt = await require_deal_rules(
            session, core, deal, target_funnel, effective_stage, data,
            meeting=meeting if meeting_step_task_id is not None else None,
            expected_version=rule_version, custom_update=payload.custom_update,
        )
        can_undo_move = False
        if new_stage is not None and new_stage != deal.stage:
            kind_by_code = await _stage_kind_map(session, target_funnel, organization_id=stage_org)
            if new_stage not in kind_by_code:
                raise HTTPException(
                    status_code=422,
                    detail=f"Стадия {new_stage!r} не принадлежит воронке {target_funnel!r}",
                )
            can_undo_move = (
                expected_transition is not None and target_funnel == deal.funnel
                and kind_by_code.get(deal.stage) == kind_by_code[new_stage] == "normal"
            )
            terminal_kinds = {"won", "lost"}
            if kind_by_code[new_stage] not in terminal_kinds:
                if deal.closed_date:
                    deal.closed_date = None
                previous_kind = await session.scalar(select(Stage.kind).where(Stage.code == deal.stage))
                if previous_kind is None:
                    previous_kind = next((row["kind"] for row in canonical_stages() if row["code"] == deal.stage), None)
                if previous_kind in terminal_kinds:
                    core.event_bus.emit(session, DEAL_REOPENED_EVENT, {
                        "deal_id": deal.id, "entity_ref": f"deal:{deal.id}",
                        "from_stage": deal.stage, "to_stage": new_stage, "by": user.username,
                    })
        # Смена воронки фиксируется в истории; стадия уже проверена для целевой воронки.
        board_event = None
        if new_funnel is not None and new_funnel != deal.funnel:
            deal.funnel = new_funnel
            if target_card_rule_version is None:
                record_stage(session, deal, deal.stage, by=user.username)
        if new_stage is not None and new_stage != deal.stage:
            stage_event = record_stage(session, deal, new_stage, by=user.username)
            if can_undo_move:
                board_event = stage_event
        old_deadline = deal.ship_deadline
        await repo.update(deal, data)
        if meeting_step_task_id is not None:
            await bind_meeting_step(session, deal, meeting)
        await session.refresh(deal)
        changes = {name: {"before": previous[name], "after": audit_value(getattr(deal, name))}
                   for name in audited_fields if previous[name] != audit_value(getattr(deal, name))}
        changes.update(custom_changes)
        if changes:
            ownership = await session.get(DealOwnership, deal.id)
            detail = {"schema_version": 1, "deal_number": deal.number,
                      "organization_id": ownership.organization_id if ownership else None,
                      "changes": changes}
            if board_event is not None:
                detail.update(board_stage_event_id=board_event.id, board_funnel=target_funnel)
            if meeting is not None:
                detail.update(meeting_task_id=meeting.id, meeting_scheduled_at=meeting.due_at.isoformat(),
                              meeting_step_task_id=meeting_step_task_id)
            session.add(AuditLog(actor=user.username, action="sales.deal.fields_updated",
                                 entity_ref=f"deal:{deal.id}", detail=detail))
        # Крайняя дата отгрузки выставлена/изменена → сигнал в закупки (ребро sales→procurement).
        if "ship_deadline" in data and deal.ship_deadline and deal.ship_deadline != old_deadline:
            await emit_ship_deadline(session, core, deal)
        await session.flush()
        result = DealEditResult(
            **DealRead.model_validate(deal).model_dump(), edit_token=deal_edit_token(deal),
            stage_event_id=board_event.id if board_event is not None else None,
            meeting_step_task_id=meeting_step_task_id, custom_update=custom_receipt,
        )
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise


@router.get("/deals/{deal_id}/field-history")
async def deal_field_history(
    deal_id: int, response: Response, before_id: int | None = Query(default=None, ge=1),
    limit: int = Query(default=50, ge=1, le=100),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    response.headers["Cache-Control"] = "private, no-store"
    await visible_deal_or_404(session, deal_id, access)
    query = select(AuditLog).where(AuditLog.action.in_(("sales.deal.fields_updated", "sales.deal.item_changed",
                                                       _STAGE_UNDO_AUDIT, MEETING_STEP_CHANGED)),
                                   AuditLog.entity_ref == f"deal:{deal_id}")
    if access.own_only:
        from core.services.crm_work_intake import deal_intake_sources

        # The employee can see the stage trail of their deal without access to the full field audit.
        query = query.where(or_(
            AuditLog.action == _STAGE_UNDO_AUDIT,
            and_(AuditLog.action == "sales.deal.fields_updated",
                 AuditLog.detail["board_stage_event_id"].as_string().is_not(None)),
        ))
        own_deal = scope_deals(select(Deal.id).where(Deal.id == deal_id), access).exists()
        current_organization = (
            select(cast(DealOwnership.organization_id, String))
            .where(DealOwnership.deal_id == deal_id).scalar_subquery()
        )
        organization = cast(AuditLog.detail["organization_id"].as_string(), String)
        visible_organization = organization.is_not_distinct_from(current_organization)
        sources = await deal_intake_sources(session)
        matching_intakes = [
            select(intake.deal_id).where(intake.deal_id == DealOwnership.deal_id,
                                         intake.organization_id == DealOwnership.organization_id)
            .correlate(DealOwnership).exists()
            for intake, available in ((CrmDirectDealIntake, sources.direct), (CrmWorkIntake, sources.lead))
            if available
        ]
        if matching_intakes:
            # A recorded CRM intake proves the same book before formal accounting ownership.
            same_intake_book = select(DealOwnership.deal_id).where(
                DealOwnership.deal_id == deal_id, or_(*matching_intakes),
            ).exists()
            visible_organization = or_(visible_organization, and_(
                func.json_typeof(AuditLog.detail["organization_id"]) == "null",
                same_intake_book,
            ))
        query = query.where(own_deal, visible_organization)
    if before_id is not None:
        query = query.where(AuditLog.id < before_id)
    rows = (await session.scalars(query.order_by(AuditLog.id.desc()).limit(limit + 1))).all()
    page = rows[:limit]
    items = [{"id": row.id, "actor": row.actor,
            "changed_at": row.ts, "deal_number": row.detail.get("deal_number"),
            "organization_id": row.detail.get("organization_id"),
            "event_type": row.action, "item_id": row.detail.get("item_id"),
            "sku_code": row.detail.get("sku_code"),
            "item_action": row.detail.get("item_action"),
            **({"undo_reason": row.detail.get("reason")} if row.action == _STAGE_UNDO_AUDIT else {}),
            **({"step_reason": row.detail["reason"]} if row.action == "sales.deal.fields_updated"
               and "next_step_at" in row.detail.get("changes", {}) and row.detail.get("reason") else {}),
            "changes": ({"stage": row.detail["changes"]["stage"]} if access.own_only
                        else row.detail.get("changes", {}))} for row in page]
    stage_codes = set()
    stage_events = {}
    for row, item in zip(page, items):
        change = item["changes"].get("stage")
        if not isinstance(change, dict):
            continue
        stage_codes.update(value for value in (change.get("before"), change.get("after")) if isinstance(value, str))
        if row.action == _STAGE_UNDO_AUDIT:
            event_id = row.detail.get("stage_event_id")
        elif row.action == "sales.deal.fields_updated":
            event_id = row.detail.get("board_stage_event_id")
        else:
            continue
        if type(event_id) is int and 0 < event_id <= 2_147_483_647:
            stage_events[event_id] = (item, change)

    # Only exact locally written stage events establish UTC. Legacy audit clock values have no offset.
    if stage_events:
        events = await session.scalars(select(DealStageEvent).where(
            DealStageEvent.deal_id == deal_id, DealStageEvent.id.in_(stage_events), DealStageEvent.source_ref.is_(None),
        ))
        for event in events:
            item, change = stage_events[event.id]
            if (event.from_stage, event.to_stage, event.changed_by) == (change.get("before"), change.get("after"), item["actor"]):
                item["stage_changed_at"] = event.changed_at.replace(tzinfo=timezone.utc)

    stage_titles = {stage["code"]: stage["title"] for stage in canonical_stages() if stage["code"] in stage_codes}
    if stage_codes:
        stage_org = await _stage_organization_for_actor(session, core, user, access, deal_id) if any(
            code.startswith(ORGANIZATION_STAGE_PREFIX) for code in stage_codes
        ) else None
        saved_titles = await session.execute(select(Stage.code, Stage.title).where(
            Stage.code.in_(stage_codes), await stage_scope_filter(session, stage_org),
        ))
        stage_titles.update({code: title for code, title in saved_titles if title.strip()})

    return {"deal_id": deal_id, "items": items, "stage_titles": stage_titles,
            "next_before_id": page[-1].id if len(rows) > limit else None}


async def _deal_margin(
    session: AsyncSession, core: Core, deal: Deal
) -> tuple[list[MarginLine], bool]:
    """Маржа позиций сделки: список ``MarginLine`` + признак отсутствия ЛЮБОГО источника себеса.

    Единый расчёт для карточки (``GET /deals/{id}/margin``) и прогноза воронки
    (``GET /pipeline/margin-forecast``) — DRY, обе считают одинаково. Приоритет источников (PC3):
    себестоимость — 1С через фасад ``price_cost``, иначе landed из закупок.
    Цена клиенту — только подтверждённая ``DealItem.unit_price`` этой строки;
    NULL остаётся неизвестной ценой, явный ноль сохраняется. ``price_source=quote``
    сохраняет API-обозначение согласованной цены. История КП и прайс не подставляются.
    Второй элемент — отсутствие обоих фасадов себестоимости. Пустой список — нет позиций.
    """
    rows = (
        await session.execute(select(DealItem).where(DealItem.deal_id == deal.id))
    ).scalars().all()
    landed_facade = getattr(core.services, "landed_cost", None)
    pc_facade = getattr(core.services, "price_cost", None)
    # Деградация себеса для вызывающих: нет НИ landed, НИ 1С-источника. Без price_cost равно
    # «landed is None» → прежнее поведение и reason у эндпоинтов.
    cost_facade_missing = landed_facade is None and pc_facade is None
    if not rows:
        return [], cost_facade_missing

    skus = {
        s.id: s for s in (
            await session.execute(select(Sku).where(Sku.id.in_([r.sku_id for r in rows])))
        ).scalars().all()
    }
    codes = sorted({skus[r.sku_id].code for r in rows if r.sku_id in skus})

    # Цена/себес из 1С через фасад ядра (приоритетный источник). None → фасад не подключён.
    pc_map: dict[str, ItemPriceCost] = {}
    if pc_facade is not None and codes:
        pc_map = await pc_facade.get_item_price_cost(session, codes)

    # Landed себестоимость через фасад ядра (фолбэк/сверка). None → procurement не подключён.
    landed_map: dict[str, dict | None] = {}
    if landed_facade is not None and codes:
        landed_map = await landed_facade.last_landed_cost_batch(session, codes)

    lines: list[MarginLine] = []
    for r in rows:
        sku = skus.get(r.sku_id)
        code = sku.code if sku else ""
        title = sku.title if sku else ""
        qty = float(r.qty)
        pc = pc_map.get(code)

        # Только подтверждённая цена этой строки; NULL не заменяется котировкой или прайсом.
        quote_price = float(r.unit_price) if r.unit_price is not None else None
        if quote_price is not None:
            price, price_source = quote_price, "quote"
        else:
            price, price_source = None, None

        # Себестоимость: 1С (onec/demo) приоритетнее landed; landed — фолбэк/сверка.
        cost_row = landed_map.get(code)
        if pc is not None and pc.cost_byn is not None:
            unit_cost, cost_source = pc.cost_byn, pc.source  # onec / demo
        elif cost_row:
            unit_cost, cost_source = float(cost_row["unit_landed_cost_byn"]), "landed"
        else:
            unit_cost, cost_source = None, None

        # landed-провенанс (партия/курс) осмыслен ТОЛЬКО когда себес взят из landed.
        from_landed = cost_source == "landed" and cost_row is not None
        lines.append(
            MarginLine(
                sku_code=code, title=title, qty=qty,
                unit_price=price,
                revenue=price * qty if price is not None else None,
                unit_landed_cost=unit_cost,
                cogs=unit_cost * qty if unit_cost is not None else None,
                margin_pct=(
                    round((price - unit_cost) / price * 100)
                    if price and unit_cost is not None and price > 0 else None
                ),
                status=(
                    "priced" if price is not None and unit_cost is not None
                    else ("no_cost" if price is not None else "no_price")
                ),
                cost_shipment_id=cost_row.get("shipment_id") if from_landed else None,
                cost_fixed_at=cost_row.get("fixed_at") if from_landed else None,
                cost_fx_rate=(
                    float(cost_row["fx_rate"])
                    if from_landed and cost_row.get("fx_rate") is not None else None
                ),
                cost_source=cost_source,
                price_source=price_source,
            )
        )
    return lines, cost_facade_missing


async def _audit_landed_unit_by_sku(
    session: AsyncSession, codes: list[str]
) -> dict[str, Decimal]:
    """Актуальная landed-себестоимость по ``sku_code`` из аудита событий
    ``procurement.landed_cost.calculated`` (через outbox/шину, БЕЗ импорта procurement/finance).

    Берём ПОСЛЕДНЕЕ событие на sku_code (по ``id`` — позже зафиксированный ``actual`` бьёт
    ранний ``estimated``). Возвращаем ``{sku_code: unit_landed_cost_byn}``; пусто = нет фактов.

    ponytail: full-scan по event_type без БД-фильтра по sku и без LIMIT — приемлемо для dev/MVP;
    при росте append-only outbox_event сузить (JSON-фильтр payload->>'sku_code' IN codes на PG /
    последнее событие на sku через подзапрос). На event_type индекса пока нет.
    """
    if not codes:
        return {}
    codeset = set(codes)
    events = (
        await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.event_type == "procurement.landed_cost.calculated")
            .order_by(OutboxEvent.id)
        )
    ).scalars().all()
    out: dict[str, Decimal] = {}
    for ev in events:  # id по возрастанию → последнее (actual) побеждает estimated
        payload = ev.payload or {}
        sku = payload.get("sku_code")
        if sku not in codeset:
            continue
        val = payload.get("unit_landed_cost_byn")
        if val is None:
            continue
        try:
            out[sku] = Decimal(str(val))
        except (InvalidOperation, ValueError):
            continue
    return out


@router.get("/deals/{deal_id}/margin", response_model=DealMarginOut)
async def deal_margin(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Маржа по подтверждённым ценам строк сделки и доступной себестоимости.

    Неизвестная цена остаётся no_price, без подстановки исторического КП или прайса.
    Агрегаты содержат только priced-позиции; priced_count/total_count показывают покрытие.
    """
    deal = await visible_deal_or_404(session, deal_id, access)

    lines, facade_missing = await _deal_margin(session, core, deal)
    if not lines:
        return DealMarginOut(
            deal_id=deal_id, revenue=0.0, cogs_landed=0.0, gross_profit=0.0,
            margin_pct=None, priced_count=0, total_count=0,
            reason="Позиций нет — маржа не рассчитывается",
        )

    revenue = sum((ln.revenue or 0.0) for ln in lines if ln.status == "priced")
    cogs = sum((ln.cogs or 0.0) for ln in lines if ln.status == "priced")
    priced = sum(1 for ln in lines if ln.status == "priced")
    total = len(lines)

    if facade_missing:
        return DealMarginOut(
            deal_id=deal_id, revenue=revenue, cogs_landed=None, gross_profit=None,
            margin_pct=None, priced_count=priced, total_count=total,
            reason="Себестоимость закупок не подключена (procurement не реализовал фасад landed_cost)",
            lines=lines,
        )
    if priced == 0:
        # R5-4: фасад есть, но ни одна позиция не оценена → маржа НЕИЗВЕСТНА (None), а не 0.
        # 0 ≠ «неизвестно»: продавец не должен принять «нулевую маржу» вместо «нет данных».
        return DealMarginOut(
            deal_id=deal_id, revenue=revenue, cogs_landed=None, gross_profit=None,
            margin_pct=None, priced_count=0, total_count=total,
            reason="Ни по одной позиции нет одновременно цены клиенту и landed cost",
            lines=lines,
        )
    gross = revenue - cogs
    margin_pct = round(gross / revenue * 100) if revenue > 0 else None
    return DealMarginOut(
        deal_id=deal_id, revenue=revenue, cogs_landed=cogs, gross_profit=gross,
        margin_pct=margin_pct, priced_count=priced, total_count=total, lines=lines,
    )


@router.get("/pipeline/margin-forecast", response_model=MarginForecastOut)
async def pipeline_margin_forecast(
    funnel: str = DEFAULT_FUNNEL,
    owner: str = "",
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Взвешенный прогноз ВАЛОВОЙ МАРЖИ воронки (S3-1) — маржа из карточки на уровень воронки.

    По активным (нетерминальным) сделкам считаем factual-маржу тем же путём, что
    ``/deals/{id}/margin`` (общий хелпер ``_deal_margin``), и взвешиваем на вероятность стадии:
    ``revenue_weighted`` — по позициям с ценой клиенту (не зависит от landed, всегда число),
    ``gross_weighted`` — по ``priced``-позициям (есть и цена, и landed). Нет фасада landed_cost
    → ``gross_weighted=null`` + причина (честная деградация, НЕ 0), выручка остаётся числом.

    ponytail: O(сделок) вызовов фасада (по сделке) — допустимо для десятков активных сделок;
    батч-расчёт по всей воронке за один проход — если вырастет.
    """
    stage_rows = await _board_stages(session, funnel)
    prob_by_stage = {s["id"]: s["probability"] for s in stage_rows if s["kind"] == "normal"}

    deals = (await session.execute(scope_deals(select(Deal), access))).scalars().all()
    deals = [
        d for d in deals
        if d.funnel == funnel and d.stage in prob_by_stage
    ]
    if owner:
        deals = [d for d in deals if d.owner == owner]

    # Деградация вал.прибыли: нет НИ landed, НИ 1С-источника себеса (PC3) — согласовано с карточкой
    # (``_deal_margin``). Без price_cost равно «landed is None» → прежнее поведение прогноза.
    facade_missing = (
        getattr(core.services, "landed_cost", None) is None
        and getattr(core.services, "price_cost", None) is None
    )
    revenue_weighted = 0.0
    gross_weighted: float | None = None if facade_missing else 0.0
    deals_priced = 0
    for d in deals:
        lines, _fm = await _deal_margin(session, core, d)
        prob = d.probability if d.probability is not None else prob_by_stage.get(d.stage, 0)
        w = prob / 100
        revenue_weighted += sum((ln.revenue or 0.0) for ln in lines if ln.revenue is not None) * w
        if not facade_missing and any(ln.status == "priced" for ln in lines):
            deal_gross = sum(
                (ln.revenue or 0.0) - (ln.cogs or 0.0) for ln in lines if ln.status == "priced"
            )
            gross_weighted = (gross_weighted or 0.0) + deal_gross * w
            deals_priced += 1

    # R5-4: фасад есть, но ни одна активная сделка не оценена → вал.прибыль НЕИЗВЕСТНА (null), не 0.
    if not facade_missing and deals_priced == 0:
        gross_weighted = None
    margin_pct_blended: int | None = None
    if gross_weighted is not None and revenue_weighted > 0:
        margin_pct_blended = round(gross_weighted / revenue_weighted * 100)

    reason: str | None = None
    if facade_missing:
        reason = "Себестоимость закупок не подключена (procurement не реализовал фасад landed_cost)"
    elif deals_priced == 0:
        reason = "Ни по одной активной сделке нет одновременно цены клиенту и landed cost"

    return MarginForecastOut(
        funnel=funnel,
        owner=owner or None,
        revenue_weighted=round(revenue_weighted, 2),
        gross_weighted=round(gross_weighted, 2) if gross_weighted is not None else None,
        margin_pct_blended=margin_pct_blended,
        deals_priced=deals_priced,
        deals_total=len(deals),
        reason=reason,
    )


@router.get("/deals/{deal_id}/margin/reconcile", response_model=MarginReconcileOut)
async def deal_margin_reconcile(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Сверка прогнозной маржи sales с фактической себестоимостью из аудита шины (S3-4, ось A).

    Уровень — sku/агрегат сделки: ``procurement.landed_cost.calculated`` НЕ несёт deal_id
    (PO обслуживает много сделок), поэтому сверяем по ``sku_code`` позиций. ``sales_forecast_gross``
    — наш расчёт (landed snapshot фасада, как карточка); ``finance_actual_gross`` — та же выручка
    минус landed из аудита событий (БЕЗ импорта finance/procurement). Нет landed-событий по
    позициям → ``no_finance`` (никогда не 500). ``delta`` = sales − finance.

    ⚠ BLOCKED-office (PC3): сегодня ``price_cost`` не подключён → ``ln.cogs`` = landed, сверка
    landed-vs-landed (как задумано). Когда подключат 1С, себес карточки может прийти из 1С и
    перекрыть landed (приоритет источников в ``_deal_margin``); тогда ``sales_forecast_gross``
    будет по 1С-себесу, а ``finance_actual_gross`` — по landed из аудита, и ``delta`` покажет
    РАЗНИЦУ ИСТОЧНИКОВ, а не расхождение прогноза с фактом (ложный ``diverged``). Что именно
    сверять при живой 1С (landed-vs-landed строго ∨ 1С-vs-landed как самостоятельную сверку) —
    решение оператора на реальных данных (память cost-price-from-1c-decision, офисный чек-лист
    п.4). Не гадаем здесь; правим вместе с наполнением 1С в integrations.
    """
    deal = await visible_deal_or_404(session, deal_id, access)

    lines, facade_missing = await _deal_margin(session, core, deal)
    priced_lines = [ln for ln in lines if ln.status == "priced"]
    sales_forecast_gross: float | None = None
    if not facade_missing and priced_lines:
        sales_forecast_gross = round(
            sum((ln.revenue or 0.0) - (ln.cogs or 0.0) for ln in priced_lines), 2
        )

    # Факт себестоимости из аудита шины по тем же sku (агрегат, не по сделке).
    audit_unit = await _audit_landed_unit_by_sku(
        session, sorted({ln.sku_code for ln in priced_lines if ln.sku_code})
    )
    finance_actual_gross: float | None = None
    if audit_unit:
        total = 0.0
        matched = False
        for ln in priced_lines:
            unit_actual = audit_unit.get(ln.sku_code)
            if unit_actual is not None and ln.unit_price is not None:
                matched = True
                total += (ln.unit_price - float(unit_actual)) * ln.qty
        if matched:
            finance_actual_gross = round(total, 2)

    delta: float | None = None
    if sales_forecast_gross is not None and finance_actual_gross is not None:
        delta = round(sales_forecast_gross - finance_actual_gross, 2)
    if finance_actual_gross is None:
        status = "no_finance"
    elif delta is None:
        status = "diverged"  # факт есть, но sales-сторона недоступна (нет фасада/priced)
    else:
        status = "converged" if abs(delta) < 0.01 else "diverged"

    return MarginReconcileOut(
        deal_id=deal_id,
        sales_forecast_gross=sales_forecast_gross,
        finance_actual_gross=finance_actual_gross,
        delta=delta,
        level="sku_aggregate",
        status=status,
    )


def _journal_closed_on(deal: Deal) -> date | None:
    """Дата закрытия won-сделки для журнала: ``closed_date`` ("dd.mm.yyyy"), а если пуст/не
    парсится (legacy-won/мусор) — фолбэк на дату ``stage_changed_at`` (переход в won зафиксирован
    там же — тот же приём, что средний цикл в ``pipeline_analytics``)."""
    if deal.closed_date:
        try:
            return datetime.strptime(deal.closed_date, "%d.%m.%Y").date()
        except ValueError:
            pass
    return deal.stage_changed_at.date() if deal.stage_changed_at is not None else None


@router.get("/journal", response_model=list[JournalRowOut])
async def sales_journal(
    owner: str = "",
    # ponytail: срез по last-N без keyset-курсора — реестр won-сделок за всё время может
    # вырасти в тысячи; курсорная пагинация — если понадобится глубокая история.
    limit: int = 200,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """«Журнал продаж» — реестр ЗАКРЫТЫХ WON-сделок по всем воронкам (факт закрытия, маржа,
    оплата, отгрузка) для экрана ``/crm/sales`` (лента как журнал документов 1С).

    Funnel-aware: won-код стадии свой у каждой воронки (``won``/``rp_won``/``tn_won``) —
    резолвим общим хелпером ``_won_pairs`` (канон ``FUNNELS`` + материализованные в
    ``sales.stage``), затем фильтруем по точной паре (funnel, stage) — коды воронок
    уникальны, но пара надёжнее на случай будущего пересечения кодов.
    Маржа — тем же хелпером ``_deal_margin``, что и карточка/прогноз (DRY); честная
    деградация (``None`` + ``margin_reason``), НЕ 0.
    """
    won_pairs = await _won_pairs(session)
    if not won_pairs:
        return []
    won_codes = {code for _, code in won_pairs}

    deals = (
        await session.execute(scope_deals(select(Deal).where(Deal.stage.in_(won_codes)), access))
    ).scalars().all()
    deals = [d for d in deals if (d.funnel, d.stage) in won_pairs]
    if owner:
        deals = [d for d in deals if d.owner == owner]

    closed_by_deal = {d.id: _journal_closed_on(d) for d in deals}
    deals.sort(key=lambda d: (closed_by_deal[d.id] or date.min, d.id), reverse=True)
    deals = deals[: max(limit, 0)]
    deal_ids = [d.id for d in deals]

    # Отгрузка: full-scan outbox по event_type (образец — ``_audit_landed_unit_by_sku``,
    # тот же ponytail: без БД-фильтра по deal_id и без индекса на event_type — приемлемо
    # для dev/MVP; сузить при росте append-only outbox_event).
    delivered_ids: set[int] = set()
    if deal_ids:
        idset = set(deal_ids)
        events = (
            await session.execute(
                select(OutboxEvent).where(OutboxEvent.event_type == "logistics.shipment.delivered")
            )
        ).scalars().all()
        for ev in events:
            did = (ev.payload or {}).get("deal_id")
            if did in idset:
                delivered_ids.add(did)

    rows: list[dict] = []
    for d in deals:
        # ponytail: O(сделок) вызовов _deal_margin (по сделке) — как в margin-forecast;
        # приемлемо для среза last-N, батч-расчёт — если вырастет.
        lines, facade_missing = await _deal_margin(session, core, d)
        priced = [ln for ln in lines if ln.status == "priced"]
        revenue: float | None = None
        gross_profit: float | None = None
        margin_pct: int | None = None
        margin_reason: str | None = None
        if not lines:
            margin_reason = "Позиций нет — маржа не рассчитывается"
        elif facade_missing:
            margin_reason = (
                "Себестоимость закупок не подключена (procurement не реализовал фасад landed_cost)"
            )
        elif not priced:
            margin_reason = "Ни по одной позиции нет одновременно цены клиенту и landed cost"
        else:
            revenue = sum((ln.revenue or 0.0) for ln in priced)
            cogs = sum((ln.cogs or 0.0) for ln in priced)
            gross_profit = revenue - cogs
            margin_pct = round(gross_profit / revenue * 100) if revenue > 0 else None

        closed_on = closed_by_deal[d.id]
        rows.append(
            dict(
                deal_id=d.id,
                number=d.number,
                title=d.title,
                counterparty=d.counterparty,
                owner=d.owner,
                funnel=d.funnel,
                amount=float(d.amount),
                closed_on=closed_on.isoformat() if closed_on else None,
                revenue=revenue,
                gross_profit=gross_profit,
                margin_pct=margin_pct,
                margin_reason=margin_reason,
                shipment="delivered" if d.id in delivered_ids else "none",
            )
        )
    # Finish unrelated margin reads before acquiring the book/deal/invoice locks.
    from modules.sales.journal_payments import project_journal_payments

    payments = await project_journal_payments(session, core.services, _, deals)
    return [JournalRowOut(**row, payment=payments[row["deal_id"]].payment,
                         invoice_number=payments[row["deal_id"]].invoice_number,
                         payment_source=payments[row["deal_id"]].source,
                         payment_reason=payments[row["deal_id"]].reason) for row in rows]


@router.get("/deals/{deal_id}/handoff", response_model=DealHandoffOut | None)
async def deal_handoff(
    deal_id: int,
    response: Response,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Сохранённая сводка передачи видимой сделки после выигрыша (П10 ТЗ)."""
    await visible_deal_or_404(session, deal_id, access)
    response.headers["Cache-Control"] = "private, no-store"
    rows = (
        await session.execute(
            select(OutboxEvent)
            .where(
                OutboxEvent.event_type == "sales.deal.handoff",
                cast(OutboxEvent.payload["deal_id"].as_string(), String) == str(deal_id),
                scope_deals(select(Deal.id).where(Deal.id == deal_id), access).exists(),
            )
            .order_by(OutboxEvent.id.desc())
        )
    ).scalars().all()
    for ev in rows:
        payload = ev.payload
        if isinstance(payload, dict) and _handoff_deal_id(payload.get("deal_id"), strict=False) == deal_id:
            return DealHandoffOut(
                deal_id=deal_id,
                number=payload.get("number") or "",
                counterparty=payload.get("counterparty") or "",
                amount=float(payload.get("amount") or 0),
                owner=payload.get("owner") or "",
                funnel=payload.get("funnel") or "",
                items=[HandoffItem(**it) for it in payload.get("items") or []],
                gross_profit=payload.get("gross_profit"),
                handed_off_at=ev.created_at,
            )
    return None


async def _catalog_avg_margin_pct(
    session: AsyncSession, core: Core
) -> tuple[int, str] | None:
    """Средняя маржинальность каталога из прайса 1С (фасад ``price_cost``) — фолбэк-дефолт маржи
    для конструктора плана, когда у продавца нет истории won. Считаем avg (цена−себес)/цена по SKU,
    у которых фасад дал и цену, и себес. Возврат ``(margin_pct, source)`` или ``None`` (фасад не
    подключён / нет данных). ``source`` — провенанс из фасада (``onec``/``demo``).

    ponytail: полный проход по каталогу + вызов фасада на все коды — приемлемо для экрана настройки
    плана (не hot path, дёргается лишь при пустой истории); при большом каталоге — семпл/кэш.
    """
    pc_facade = getattr(core.services, "price_cost", None)
    if pc_facade is None:
        return None
    codes = (await session.execute(select(Sku.code))).scalars().all()
    if not codes:
        return None
    pc_map = await pc_facade.get_item_price_cost(session, list(codes))
    ratios: list[float] = []
    source: str | None = None
    for item in pc_map.values():
        if item.price_byn and item.cost_byn is not None and item.price_byn > 0:
            ratios.append((item.price_byn - item.cost_byn) / item.price_byn)
            source = source or item.source
    if not ratios:
        return None
    return round(sum(ratios) / len(ratios) * 100), (source or "onec")


# ── Конструктор месячного плана продавца (источники + снапшот строк) ──────────────
@router.get("/plan-sources", response_model=PlanSourcesOut)
async def plan_sources(
    month: str,
    owner: str = "",
    owner_id: int | None = None,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Источники месячного плана продавца — конструктор собирает план из трёх источников:
    открытые сделки месяца (``committed``, по ``expected_close_date``/``ship_deadline``),
    постоянные клиенты по циклу перезаказа (``regulars``, из won-истории) и дефолты
    калькулятора активности по новым (``defaults``). ``saved_items`` — уже сохранённый
    снапшот строк (``PlanItem``, см. ``PUT /plan-items``); ``base_gross`` — согласованный
    план ``gross_profit`` за месяц (существующий ``PlanTarget``), если он есть.
    """
    month_start, month_end = _month_bounds(month)

    won_pairs = await _won_pairs(session)
    deals = (await session.execute(select(Deal))).scalars().all()
    if owner:
        deals = [d for d in deals if d.owner == owner]
    won_deals = [d for d in deals if (d.funnel, d.stage) in won_pairs]

    # Открытые (normal) сделки — kind резолвим по СВОЕЙ воронке каждой сделки, с кэшем.
    kind_cache: dict[str, dict[str, str]] = {}

    async def _kind_map(funnel: str) -> dict[str, str]:
        if funnel not in kind_cache:
            kind_cache[funnel] = await _stage_kind_map(session, funnel)
        return kind_cache[funnel]

    open_deals = [d for d in deals if (await _kind_map(d.funnel)).get(d.stage, "normal") == "normal"]

    # committed: expected_close_date ИЛИ ship_deadline попадают в месяц.
    committed_rows: list[tuple[Deal, date | None, date | None, bool]] = []
    for d in open_deals:
        exp = _parse_ddmmyyyy(d.expected_close_date)
        ship = _parse_ddmmyyyy(d.ship_deadline)
        use_exp = exp is not None and month_start <= exp <= month_end
        use_ship = ship is not None and month_start <= ship <= month_end
        if use_exp or use_ship:
            committed_rows.append((d, exp, ship, use_exp))

    # Резерв склада — одним запросом по всем сделкам разом (не N+1).
    reserved_deal_ids: set[int] = set()
    committed_ids = [d.id for d, *_ in committed_rows]
    if committed_ids:
        reserved_deal_ids = set(
            (
                await session.execute(
                    select(DealDocument.deal_id).where(
                        DealDocument.deal_id.in_(committed_ids),
                        DealDocument.reserve_status == "reserved",
                    )
                )
            ).scalars().all()
        )

    stage_prob_cache: dict[str, dict[str, int]] = {}

    async def _prob_by_stage(funnel: str) -> dict[str, int]:
        if funnel not in stage_prob_cache:
            stage_prob_cache[funnel] = {
                r["id"]: r["probability"] for r in await _board_stages(session, funnel)
            }
        return stage_prob_cache[funnel]

    committed: list[CommittedRowOut] = []
    for d, exp, ship, use_exp in committed_rows:
        when_label = (
            f"закрытие ~{exp.strftime('%d.%m')}" if use_exp
            else f"отгрузка до {ship.strftime('%d.%m')}"
        )
        if d.id in reserved_deal_ids:
            when_label = f"🔒 резерв · {when_label}"
        lines, _facade_missing = await _deal_margin(session, core, d)
        priced = [ln for ln in lines if ln.status == "priced"]
        gross = None
        if priced:
            revenue = sum((ln.revenue or 0.0) for ln in priced)
            cogs = sum((ln.cogs or 0.0) for ln in priced)
            gross = round(revenue - cogs, 2)
        prob_by_stage = await _prob_by_stage(d.funnel)
        probability = (
            d.probability if d.probability is not None else prob_by_stage.get(d.stage, 50)
        )
        committed.append(
            CommittedRowOut(
                ref=f"deal:{d.id}", title=d.title, when_label=when_label,
                revenue=float(d.amount), gross=gross, probability=probability,
            )
        )

    # defaults: по won-сделкам владельца — средний чек и маржа (для regulars.gross ниже).
    avg_check_default = (
        round(sum(float(d.amount) for d in won_deals) / len(won_deals), 2) if won_deals else None
    )
    total_revenue = 0.0
    total_gross = 0.0
    has_priced = False
    for d in won_deals:
        lines, _facade_missing = await _deal_margin(session, core, d)
        priced = [ln for ln in lines if ln.status == "priced"]
        if priced:
            has_priced = True
            revenue = sum((ln.revenue or 0.0) for ln in priced)
            cogs = sum((ln.cogs or 0.0) for ln in priced)
            total_revenue += revenue
            total_gross += revenue - cogs
    margin_pct_default = (
        round(total_gross / total_revenue * 100) if has_priced and total_revenue > 0 else None
    )
    margin_pct_source = "history" if margin_pct_default is not None else None
    # Фолбэк для нового продавца (нет истории won): средняя маржа каталога из прайса 1С
    # (price_cost), если фасад подключён. Продавец переопределит; источник помечаем для UI.
    if margin_pct_default is None:
        catalog = await _catalog_avg_margin_pct(session, core)
        if catalog is not None:
            margin_pct_default, margin_pct_source = catalog
    defaults = CalcDefaultsOut(
        avg_check=avg_check_default, margin_pct=margin_pct_default,
        margin_pct_source=margin_pct_source,
    )

    # regulars: won-сделки, сгруппированные по контрагенту; цикл перезаказа из closed_on.
    by_counterparty: dict[str, list[Deal]] = defaultdict(list)
    for d in won_deals:
        by_counterparty[d.counterparty].append(d)

    regulars: list[RegularRowOut] = []
    for cp, cp_deals in sorted(by_counterparty.items()):
        closed_dates = sorted(
            dt for dt in (_journal_closed_on(dl) for dl in cp_deals) if dt is not None
        )
        orders_count = len(cp_deals)
        cycle_days: int | None = None
        expected: date | None = None
        in_month = False
        if len(closed_dates) >= 2:
            intervals = [
                (closed_dates[i + 1] - closed_dates[i]).days for i in range(len(closed_dates) - 1)
            ]
            cycle_days = round(sum(intervals) / len(intervals))
            expected = closed_dates[-1] + timedelta(days=cycle_days)
            in_month = (month_start <= expected <= month_end) or (expected < month_start)
        last_order = closed_dates[-1] if closed_dates else None
        avg_check = round(sum(float(dl.amount) for dl in cp_deals) / len(cp_deals), 2)
        probability = 80 if orders_count >= 3 else 60
        gross = (
            round(avg_check * margin_pct_default / 100, 2) if margin_pct_default is not None else None
        )
        regulars.append(
            RegularRowOut(
                counterparty=cp, orders_count=orders_count, cycle_days=cycle_days,
                last_order=last_order.isoformat() if last_order else "",
                expected=expected.isoformat() if expected else None,
                in_month=in_month, avg_check=avg_check, probability=probability, gross=gross,
            )
        )

    base_gross: float | None = None
    if owner_id is not None:
        plan = (
            await session.execute(
                select(PlanTarget).where(
                    PlanTarget.owner_id == owner_id,
                    PlanTarget.metric == "gross_profit",
                    PlanTarget.period_type == "month",
                    PlanTarget.period_key == month,
                    PlanTarget.status == "approved",
                )
            )
        ).scalars().first()
        base_gross = float(plan.target) if plan is not None else None

    saved_items: list[PlanItem] = []
    if owner_id is not None:
        saved_items = (
            await session.execute(
                select(PlanItem)
                .where(PlanItem.owner_id == owner_id, PlanItem.period_key == month)
                .order_by(PlanItem.id)
            )
        ).scalars().all()

    return PlanSourcesOut(
        month=month, owner=owner or None, base_gross=base_gross,
        committed=committed, regulars=regulars, defaults=defaults, saved_items=saved_items,
    )


@router.put("/plan-items", response_model=list[PlanItemOut])
async def put_plan_items(
    owner_id: int,
    period_key: str,
    payload: list[PlanItemIn],
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Заменить целиком (replace-all) снапшот строк конструктора плана продавца за месяц.

    Пустой ``payload`` — валидный способ очистить снапшот. Строки не участвуют в
    approvals сами по себе — согласование идёт существующим ``PlanTarget``
    (``POST /plans`` + ``/submit`` + ``/decide``), продавец сам суммирует строки в цель.
    """
    _month_bounds(period_key)  # 422 на кривом формате, границы месяца здесь не нужны
    await session.execute(
        delete(PlanItem).where(PlanItem.owner_id == owner_id, PlanItem.period_key == period_key)
    )
    items = [
        PlanItem(owner_id=owner_id, period_key=period_key, **item.model_dump())
        for item in payload
    ]
    session.add_all(items)
    await session.commit()
    for item in items:
        await session.refresh(item)
    return items


# ── Встречное планирование РОП (PlanTarget): продавец предлагает, РОП согласует ────
@router.get("/plans", response_model=list[PlanTargetOut])
async def list_plans(
    owner_id: int | None = None,
    period_type: str | None = None,
    period_key: str | None = None,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Список планов продавца по фильтрам. Пусто → []."""
    stmt = select(PlanTarget)
    if owner_id is not None:
        stmt = stmt.where(PlanTarget.owner_id == owner_id)
    if period_type is not None:
        stmt = stmt.where(PlanTarget.period_type == period_type)
    if period_key is not None:
        stmt = stmt.where(PlanTarget.period_key == period_key)
    return (await session.execute(stmt.order_by(PlanTarget.metric))).scalars().all()


@router.post("/plans", response_model=PlanTargetOut)
async def upsert_plan(
    payload: PlanTargetIn,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Поставить/изменить ``draft`` цель по (owner_id, metric, period_type, period_key).

    Upsert по UniqueConstraint; уже согласованный план (``approved``) трогать нельзя — 409.
    """
    existing = (
        await session.execute(
            select(PlanTarget).where(
                PlanTarget.owner_id == payload.owner_id,
                PlanTarget.metric == payload.metric,
                PlanTarget.period_type == payload.period_type,
                PlanTarget.period_key == payload.period_key,
            )
        )
    ).scalars().first()
    if existing is not None:
        if existing.status == "approved":
            raise HTTPException(status_code=409, detail="План уже согласован — изменить нельзя")
        existing.target = payload.target
        # сброс отказа на draft (продавец может пересогласовать новым значением)
        if existing.status == "rejected":
            existing.status = "draft"
            existing.approved_by = None
            existing.approved_at = None
        await session.commit()
        return existing
    plan = PlanTarget(
        owner_id=payload.owner_id,
        metric=payload.metric,
        period_type=payload.period_type,
        period_key=payload.period_key,
        target=payload.target,
        status="draft",
    )
    session.add(plan)
    await session.commit()
    return plan


@router.post("/plans/{plan_id}/submit", response_model=PlanTargetOut)
async def submit_plan(
    plan_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Продавец отправляет ``draft`` план на согласование РОПу (через approvals)."""
    plan = await session.get(PlanTarget, plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail="План не найден")
    if plan.status != "draft":
        raise HTTPException(status_code=409, detail=f"Нельзя отправить план в статусе {plan.status}")
    plan.status = "pending_approval"
    await core.services.approvals.request(
        session,
        kind="sales_plan",
        entity_ref=f"plan:{plan.id}",
        subject=f"План {plan.metric} {plan.period_type} {plan.period_key} = {float(plan.target)}",
        requested_by=user.username,
    )
    await session.commit()
    return plan


@router.post("/plans/{plan_id}/decide", response_model=PlanTargetOut)
async def decide_plan(
    plan_id: int,
    payload: PlanDecisionIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.approve")),
):
    """РОП согласует или отклоняет план: approve → approved, иначе → rejected.

    Эмитит ``sales.plan.approved`` / ``sales.plan.rejected`` (actor=РОП → audit). Право
    ``sales.deal.approve`` уже есть только у роли «РОП».
    """
    plan = await session.get(PlanTarget, plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail="План не найден")
    if plan.status != "pending_approval":
        raise HTTPException(
            status_code=409,
            detail=f"План в статусе {plan.status} — согласовать нельзя (нужен pending_approval)",
        )
    plan.status = "approved" if payload.approved else "rejected"
    plan.approved_by = user.username
    plan.approved_at = _utcnow()
    # Комментарий РОПа пишем и при approve, и при reject (обратная связь по метрике).
    plan.rop_comment = payload.comment  # пусто → чистит устаревшую причину/комментарий
    core.event_bus.emit(
        session,
        "sales.plan.approved" if payload.approved else "sales.plan.rejected",
        {
            "plan_id": plan.id,
            "owner_id": plan.owner_id,
            "metric": plan.metric,
            "period_type": plan.period_type,
            "period_key": plan.period_key,
            "target": float(plan.target),
            "by": user.username,
            "comment": payload.comment,
            "actor": "РОП",
            "entity_ref": f"plan:{plan.id}",
        },
    )
    await session.commit()
    return plan


@router.post("/plans/{plan_id}/reopen", response_model=PlanTargetOut)
async def reopen_plan(
    plan_id: int,
    payload: PlanReopenIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.approve")),
):
    """Вернуть согласованный план в работу (``approved`` → ``draft``) — действие РОПа.

    Снятие одобрения требует ТОГО ЖЕ права, что и само согласование (``sales.deal.approve``),
    иначе продавец мог бы в обход отменить решение РОПа над любым (в т.ч. чужим) планом.
    Сбрасывает согласование (``approved_by``/``approved_at`` = None), ``reason`` кладёт в
    ``rop_comment`` (пусто — чистит прежний), эмитит ``sales.plan.reopened``. 409, если не ``approved``.
    Продавец запрашивает пересмотр через РОПа (комментарий/чат) — он и возвращает в работу.
    """
    plan = await session.get(PlanTarget, plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail="План не найден")
    if plan.status != "approved":
        raise HTTPException(
            status_code=409,
            detail=f"План в статусе {plan.status} — вернуть в работу нельзя (нужен approved)",
        )
    plan.status = "draft"
    plan.approved_by = None
    plan.approved_at = None
    plan.rop_comment = payload.reason  # пусто → чистит устаревшую причину
    core.event_bus.emit(
        session,
        "sales.plan.reopened",
        {
            "plan_id": plan.id,
            "owner_id": plan.owner_id,
            "metric": plan.metric,
            "period_key": plan.period_key,
            "by": user.username,
            "entity_ref": f"plan:{plan.id}",
        },
    )
    await session.commit()
    return plan


@router.get("/loss-reasons", response_model=list[LossReasonOut])
async def loss_reasons(session: AsyncSession = Depends(get_session)):
    """Справочник активных причин отказа (для выпадашки модалки «Отказ», SALES-40)."""
    return (
        await session.execute(
            select(LossReason).where(LossReason.active).order_by(LossReason.sort_order)
        )
    ).scalars().all()


@router.post("/deals/{deal_id}/lose")
async def lose_deal(
    deal_id: int,
    payload: LoseRequest,
    expected_principal: str = Header(..., alias="X-Expected-Principal", min_length=1, max_length=200),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Submit a durable loss request; response is a request/receipt envelope."""
    from modules.sales.deal_loss import request_loss
    try:
        result = await request_loss(session, core, user, access, deal_id, payload, expected_principal)
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise


def _win_snapshot_decimal_text(
    value,
    field: str,
    *,
    decimal_places: int | None = None,
    max_abs: Decimal | None = None,
    min_value: Decimal | None = None,
    min_exclusive: bool = False,
) -> str | None:
    """Serialize a stored numeric value without passing through binary float."""
    if value is None:
        return None
    try:
        number = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError(f"Deal win snapshot has invalid {field}") from exc
    if not number.is_finite():
        raise RuntimeError(f"Deal win snapshot has non-finite {field}")
    if max_abs is not None and abs(number) >= max_abs:
        raise RuntimeError(f"Deal win snapshot has out-of-range {field}")
    if min_value is not None and (
        number < min_value or (min_exclusive and number == min_value)
    ):
        raise RuntimeError(f"Deal win snapshot has out-of-range {field}")
    if decimal_places is not None:
        if number.as_tuple().exponent < -decimal_places:
            raise RuntimeError(f"Deal win snapshot has invalid scale for {field}")
    return format(number, "f")


async def _capture_deal_win_snapshot(session: AsyncSession, deal_id: int, core: Core) -> dict:
    """Capture deal, lines, SKUs and ranked costs in one SELECT under Deal lock."""
    landed_service = getattr(core.services, "landed_cost", None)
    relation_builder = getattr(landed_service, "latest_by_sku_snapshot", None)
    landed_relation = relation_builder() if callable(relation_builder) else None
    base_columns = [
        Deal.id.label("deal_id"),
        Deal.number.label("number"),
        Deal.counterparty.label("counterparty"),
        Deal.amount.label("amount"),
        Deal.owner.label("owner"),
        Deal.funnel.label("funnel"),
        DealItem.id.label("item_id"),
        DealItem.sku_id.label("sku_id"),
        DealItem.qty.label("qty"),
        DealItem.unit_price.label("unit_price"),
        DealItem.catalog_price_version_id.label("catalog_price_version_id"),
        DealItem.catalog_price_selected_on.label("catalog_price_selected_on"),
        Sku.id.label("resolved_sku_id"),
        Sku.code.label("sku_code"),
        Sku.title.label("title"),
    ]
    landed_fields = (
        "source_id", "unit_landed_cost_byn", "shipment_id", "fixed_at", "stage",
        "fx_rate", "fx_date", "fx_rate_basis",
    )
    if landed_relation is None:
        base_columns.extend(literal(None).label(f"landed_{name}") for name in landed_fields)
    else:
        base_columns.extend(
            landed_relation.c[name].label(f"landed_{name}") for name in landed_fields
        )
    stmt = (
        select(*base_columns)
        .select_from(Deal)
        .outerjoin(DealItem, DealItem.deal_id == Deal.id)
        .outerjoin(Sku, Sku.id == DealItem.sku_id)
        .where(Deal.id == deal_id)
        .order_by(DealItem.id)
    )
    if landed_relation is not None:
        stmt = stmt.outerjoin(
            landed_relation,
            and_(
                landed_relation.c.sku_code == Sku.code,
                landed_relation.c.rank_ == 1,
            ),
        )
    result = await session.execute(stmt)
    rows = result.mappings().all()
    if not rows:
        raise HTTPException(404, "Сделка не найдена")

    first = rows[0]
    if (type(first["deal_id"]) is not int or not 1 <= first["deal_id"] <= 2_147_483_647
            or first["deal_id"] != deal_id):
        raise RuntimeError("Deal win snapshot returned an inconsistent Deal ID")
    for key in ("number", "funnel"):
        if not isinstance(first[key], str):
            raise RuntimeError(f"Deal win snapshot has invalid {key}")
    for key in ("counterparty", "owner"):
        if first[key] is not None and not isinstance(first[key], str):
            raise RuntimeError(f"Deal win snapshot has invalid {key}")
    for row in rows:
        if any(row[key] != first[key] for key in ("number", "counterparty", "amount", "owner", "funnel")):
            raise RuntimeError("Deal win snapshot returned inconsistent Deal fields")

    items = []
    for row in rows:
        if row["item_id"] is None:
            if any(row[key] is not None for key in (
                "sku_id", "qty", "unit_price", "catalog_price_version_id",
                "catalog_price_selected_on", "resolved_sku_id", "sku_code", "title",
            )):
                raise RuntimeError("Deal win snapshot returned a partial empty item row")
            continue
        if (type(row["item_id"]) is not int or not 1 <= row["item_id"] <= 2_147_483_647
                or type(row["sku_id"]) is not int or not 1 <= row["sku_id"] <= 2_147_483_647):
            raise RuntimeError("Deal win snapshot returned a non-canonical item identity")
        item_price_version_id = row["catalog_price_version_id"]
        if item_price_version_id is not None and (
            type(item_price_version_id) is not int
            or not 1 <= item_price_version_id <= 2_147_483_647
        ):
            raise RuntimeError("Deal win snapshot returned an invalid catalog-price ID")
        selected_on = row["catalog_price_selected_on"]
        if selected_on is not None:
            selected_on = selected_on.isoformat()
        qty_text = _win_snapshot_decimal_text(
            row["qty"], "item quantity", decimal_places=2,
            max_abs=Decimal("1000000000000"), min_value=Decimal("0"), min_exclusive=True,
        )
        unit_price_text = _win_snapshot_decimal_text(
            row["unit_price"], "unit price", decimal_places=2,
            max_abs=Decimal("1000000000000"), min_value=Decimal("0"),
        )
        if item_price_version_id is not None and (
            selected_on is None or unit_price_text is not None
        ):
            raise RuntimeError("Deal win snapshot violates catalog-price XOR")
        if item_price_version_id is None and selected_on is not None:
            raise RuntimeError("Deal win snapshot violates catalog-price XOR")

        cost_source_id = row["landed_source_id"]
        landed_cost_text = None
        landed_cost_provenance = None
        landed_cost_invalid = False
        if cost_source_id is not None:
            if type(cost_source_id) is not int or not 1 <= cost_source_id <= 2_147_483_647:
                raise RuntimeError("Deal win snapshot returned an invalid landed-cost ID")
            try:
                landed_cost_text = _win_snapshot_decimal_text(
                    row["landed_unit_landed_cost_byn"], "landed cost", decimal_places=4,
                    max_abs=Decimal("10000000000"), min_value=Decimal("0"),
                )
            except RuntimeError:
                landed_cost_invalid = True
            if landed_cost_text is None:
                landed_cost_invalid = True
            fx_rate_text = None
            fx_rate_invalid = False
            if row["landed_fx_rate"] is not None:
                try:
                    fx_rate_text = _win_snapshot_decimal_text(
                        row["landed_fx_rate"], "landed FX rate", decimal_places=6,
                        max_abs=Decimal("1000000000000"), min_value=Decimal("0"),
                        min_exclusive=True,
                    )
                except RuntimeError:
                    fx_rate_invalid = True
            fx_date = row["landed_fx_date"]
            fx_date_text = fx_date.isoformat() if hasattr(fx_date, "isoformat") else None
            fixed_at = row["landed_fixed_at"]
            fixed_at_text = fixed_at.isoformat() if hasattr(fixed_at, "isoformat") else None
            fx_date_valid = row["landed_fx_date"] is None or fx_date_text is not None
            fixed_at_valid = fixed_at_text is not None
            shipment_id = row["landed_shipment_id"]
            if not isinstance(shipment_id, str):
                shipment_id = None
            stage = row["landed_stage"]
            if not isinstance(stage, str):
                stage = None
            fx_rate_basis = row["landed_fx_rate_basis"]
            if fx_rate_basis is not None and not isinstance(fx_rate_basis, str):
                fx_rate_basis = None
                fx_rate_invalid = True
            if (shipment_id is None or stage is None or not fixed_at_valid or not fx_date_valid):
                landed_cost_invalid = True
            if landed_cost_invalid:
                landed_cost_text = None
            landed_cost_provenance = {
                "source_id": cost_source_id,
                "shipment_id": shipment_id,
                "fixed_at": fixed_at_text,
                "fixed_at_valid": fixed_at_valid,
                "stage": stage,
                "fx_rate": fx_rate_text,
                "fx_rate_valid": not fx_rate_invalid,
                "fx_date": fx_date_text,
                "fx_date_valid": fx_date_valid,
                "fx_rate_basis": fx_rate_basis,
                "cost_value_valid": not landed_cost_invalid,
            }
        items.append({
            "item_id": row["item_id"],
            "sku_id": row["sku_id"],
            # A missing shared-kernel SKU remains explicit unknown, never a dropped line.
            "sku_code": row["sku_code"] if row["resolved_sku_id"] is not None else None,
            "title": row["title"] if row["resolved_sku_id"] is not None else None,
            "qty": qty_text,
            "unit_price": unit_price_text,
            "catalog_price_selected_on": selected_on,
            "catalog_price_version_id": item_price_version_id,
            "landed_cost_byn": landed_cost_text,
            "landed_cost_provenance": landed_cost_provenance,
        })

    amount_text = _win_snapshot_decimal_text(
        first["amount"], "amount", decimal_places=2,
        max_abs=Decimal("1000000000000"),
    )
    if amount_text is None:
        raise RuntimeError("Deal win snapshot has no amount")
    cost_snapshot_available = landed_relation is not None
    gross_text, gross_reason = _win_snapshot_gross_result(
        items, landed_cost_snapshot_available=cost_snapshot_available,
    )

    return {
        "deal_id": deal_id,
        "number": first["number"],
        "counterparty": first["counterparty"],
        "amount": amount_text,
        "owner": first["owner"],
        "funnel": first["funnel"],
        "items": items,
        "landed_cost_snapshot_available": cost_snapshot_available,
        "gross_profit": gross_text,
        "gross_profit_status": "preliminary_estimate" if gross_text is not None else "unavailable",
        "gross_profit_provenance": {
            "formula": _WIN_GROSS_FORMULA,
            "basis": _WIN_GROSS_BASIS,
            "price_currency": "unknown",
            "cost_currency": "BYN",
            "currency_comparability": "unknown",
            "cost_selection": _WIN_COST_SELECTION,
            "reason": gross_reason,
        },
    }


async def _resolve_won_stage(session: AsyncSession, deal: Deal, selected_stage: str | None = None) -> str:
    await lock_stage_catalog(session)
    kinds = await _stage_kind_map(session, deal.funnel)
    if kinds.get(deal.stage) == "won":
        raise HTTPException(409, "Сделка уже выиграна")
    if selected_stage is None:
        won_code = next((code for code, kind in kinds.items() if kind == "won"), None)
        if won_code is None:
            raise HTTPException(422, "В воронке нет активной стадии успеха")
    else:
        if not any(stage["id"] == selected_stage and stage["kind"] == "won"
                   for stage in await _board_stages(session, deal.funnel)):
            raise HTTPException(422, "Выберите активную стадию успеха этой воронки")
        won_code = selected_stage
    target = (deal.funnel, won_code)
    if target == MEETING_STAGE or target in PROTECTED_STAGES:
        raise HTTPException(422, "Этап встречи или подачи тендера нельзя использовать как стадию успеха")
    return won_code


async def _close_deal_as_won(
    deal_id: int, core: Core, session: AsyncSession, user: CurrentUser, access: DealAccess,
    selection: DealWinStageIn | None = None,
) -> Deal:
    from modules.sales.deal_loss import assert_not_pending, lock_mutation

    deal, _, user = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True)
    await assert_not_pending(session, deal_id)
    if selection is not None and (deal.funnel, deal.stage) != (selection.expected_funnel, selection.expected_stage):
        raise HTTPException(409, "Стадия сделки изменилась. Обновите карточку")
    won_code = await _resolve_won_stage(session, deal, selection.target_stage if selection is not None else None)
    await require_deal_rules(session, core, deal, deal.funnel, won_code, {})
    snapshot = await _capture_deal_win_snapshot(session, deal_id, core)
    deal.closed_date = date.today().strftime("%d.%m.%Y")
    record_stage(session, deal, won_code, by=user.username)
    core.event_bus.emit(
        session,
        "sales.deal.won",
        {
            "deal_id": snapshot["deal_id"], "number": snapshot["number"],
            "amount": float(Decimal(snapshot["amount"])), "owner": snapshot["owner"],
            "entity_ref": f"deal:{snapshot['deal_id']}",
            "sales_snapshot_version": 2, "sales_snapshot": snapshot,
        },
    )
    await session.commit()
    return deal


@router.post("/deals/{deal_id}/win", response_model=DealRead)
async def win_deal(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Close in the first active success stage, preserving the existing API."""
    return await _close_deal_as_won(deal_id, core, session, user, access)


@router.post("/deals/{deal_id}/win-stage", response_model=DealRead)
async def win_deal_in_stage(
    deal_id: int,
    payload: DealWinStageIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Close in the explicitly selected success stage of the expected funnel."""
    return await _close_deal_as_won(deal_id, core, session, user, access, payload)


def _win_command_data(deal_id: int, payload: DealWinCommandIn) -> dict:
    return {"deal_id": deal_id, **payload.model_dump(mode="json")}


def _win_command_hash(command: dict) -> str:
    encoded = json.dumps(command, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _win_subject(user: CurrentUser, expected_principal: str) -> str:
    subject = user.keycloak_user_id
    if not subject:
        raise HTTPException(403, "A stable authenticated principal is required for win commands")
    if subject != expected_principal:
        raise HTTPException(409, "Current principal changed; review the win command")
    return subject


async def _verified_win_receipt(session: AsyncSession, receipt: DealWinReceipt) -> DealWinReceipt:
    event = await session.get(DealStageEvent, receipt.stage_event_id)
    if (receipt.command_hash != _win_command_hash(receipt.command)
            or receipt.command.get("deal_id") != receipt.deal_id
            or receipt.command.get("request_key") != receipt.request_key
            or receipt.command.get("expected_funnel") != receipt.from_funnel
            or receipt.command.get("expected_stage") != receipt.from_stage
            or event is None or event.deal_id != receipt.deal_id
            or event.from_stage != receipt.from_stage or event.to_stage != receipt.to_stage):
        raise HTTPException(409, "Stored win receipt requires reconciliation")
    return receipt


def _win_receipt_output(receipt: DealWinReceipt, *, replayed: bool = False) -> DealWinReceiptOut:
    return DealWinReceiptOut(
        request_key=UUID(receipt.request_key), deal_id=receipt.deal_id,
        command_hash=receipt.command_hash, from_funnel=receipt.from_funnel,
        from_stage=receipt.from_stage, to_stage=receipt.to_stage,
        closed_date=receipt.closed_date, stage_event_id=receipt.stage_event_id,
        replayed=replayed,
    )


_WIN_INTENT_READ_COLUMNS = {
    ("deal", "id"): ("integer", False, True),
    ("deal", "owner_id"): ("integer", True, False),
    ("deal", "funnel"): ("character varying(32)", False, False),
    ("deal", "stage"): ("character varying(64)", False, False),
    ("deal", "win_generation"): ("bigint", True, False),
    ("deal_win_intent", "request_key"): ("character varying(36)", False, True),
    ("deal_win_intent", "deal_id"): ("integer", False, False),
    ("deal_win_intent", "actor_subject"): ("character varying(64)", False, False),
    ("deal_win_intent", "state"): ("character varying(16)", False, False),
    ("deal_win_intent", "acknowledged"): ("boolean", False, False),
    ("deal_win_intent", "command_hash"): ("character varying(64)", False, False),
    ("deal_win_intent", "expected_funnel"): ("character varying(32)", False, False),
    ("deal_win_intent", "expected_stage"): ("character varying(32)", False, False),
    ("deal_win_intent", "expected_generation"): ("bigint", False, False),
    ("deal_win_intent", "reserved_generation"): ("bigint", False, False),
    ("stage", "id"): ("integer", False, True),
    ("stage", "code"): ("character varying(32)", False, False),
    ("stage", "funnel"): ("character varying(32)", False, False),
    ("stage", "is_active"): ("boolean", False, False),
}


async def _require_win_intent_read_schema(session: AsyncSession) -> None:
    """Gate only the columns this read API uses; never claim producer readiness."""
    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Win intent read schema is unavailable")
    try:
        rows = (await session.execute(text(
            "SELECT c.relname,a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),"
            "NOT a.attnotnull,c.relkind,c.relpersistence,"
            "pg_catalog.has_schema_privilege(n.oid,'USAGE'),"
            "pg_catalog.has_table_privilege(c.oid,'SELECT'),"
            "pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT'),"
            "EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k "
            "WHERE k.conrelid=c.oid AND k.contype='p' AND k.convalidated "
            "AND NOT k.condeferrable AND k.conkey=ARRAY[a.attnum]::smallint[]) "
            "FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
            "JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid "
            "WHERE n.nspname='sales' AND c.relname IN ('deal','deal_win_intent','stage') "
            "AND a.attnum>0 AND NOT a.attisdropped"
        ))).all()
    except Exception as exc:
        raise HTTPException(503, "Win intent read schema is unavailable") from exc
    actual = {(row[0], row[1]): row for row in rows}
    for key, (type_name, nullable, primary) in _WIN_INTENT_READ_COLUMNS.items():
        row = actual.get(key)
        if (row is None or row[2:6] != (type_name, nullable, "r", "p")
                or row[6:9] != (True, True, True) or row[9] != primary):
            raise HTTPException(503, "Win intent read schema is unavailable")


async def _win_intent_read_actor(
    session: AsyncSession, core: Core, user: CurrentUser, access: DealAccess, deal_id: int,
) -> tuple[object, str]:
    """Read the current writer and keep this Deal stable without a mutation UPDATE."""
    from modules.sales.deal_loss import current_writer

    try:
        if await session.scalar(scope_deals(
            select(Deal.id).where(Deal.id == deal_id), access,
        )) is None:
            raise HTTPException(404, "Сделка не найдена")
        user, access = await current_writer(session, core, user)
        if not user.keycloak_user_id or len(user.keycloak_user_id) > 64:
            raise HTTPException(403, "A stable authenticated principal is required")
        subject = user.keycloak_user_id
        locked = (await session.execute(scope_deals(
            select(Deal.id, Deal.funnel, Deal.stage, Deal.win_generation, Deal.owner_id)
            .where(Deal.id == deal_id).with_for_update(read=True), access,
        ))).one_or_none()
        if locked is None:
            raise HTTPException(404, "Сделка не найдена")
        user, access = await current_writer(session, core, user)
        if user.keycloak_user_id != subject:
            raise HTTPException(403, "Current principal changed")
        deal = (await session.execute(scope_deals(
            select(Deal.id, Deal.funnel, Deal.stage, Deal.win_generation, Deal.owner_id)
            .where(Deal.id == deal_id), access,
        ))).one_or_none()
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        if deal.win_generation is not None and deal.win_generation < 0:
            raise HTTPException(503, "Win intent context is unavailable")
        return deal, subject
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, "Win intent context is unavailable") from exc


async def get_win_intent_read_context(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
) -> DealWinIntentReadContextOut:
    deal, subject = await _win_intent_read_actor(session, core, user, access, deal_id)
    await _require_win_intent_read_schema(session)
    try:
        source_active = await session.scalar(select(Stage.id).where(
            Stage.funnel == deal.funnel, Stage.code == deal.stage, Stage.is_active,
        ).limit(1))
        any_stage = None if source_active is not None else await session.scalar(
            select(Stage.id).limit(1)
        )
    except Exception as exc:
        raise HTTPException(503, "Win intent context is unavailable") from exc
    stage_source = ("real_active" if source_active is not None else
                    "canonical_fallback" if any_stage is None else "configured_partial")
    try:
        return DealWinIntentReadContextOut(
            deal_id=deal.id, current_principal=subject, funnel=deal.funnel, stage=deal.stage,
            generation=str(deal.win_generation if deal.win_generation is not None else 0),
            generation_was_null=deal.win_generation is None, stage_source=stage_source,
        )
    except ValidationError as exc:
        raise HTTPException(503, "Win intent context is unavailable") from exc


async def discover_win_intents(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
) -> DealWinIntentDiscoverOut:
    deal, subject = await _win_intent_read_actor(session, core, user, access, deal_id)
    await _require_win_intent_read_schema(session)
    try:
        own = (await session.execute(select(
            DealWinIntent.request_key, DealWinIntent.state, DealWinIntent.command_hash,
            DealWinIntent.expected_funnel, DealWinIntent.expected_stage,
            DealWinIntent.expected_generation, DealWinIntent.reserved_generation,
            DealWinIntent.acknowledged,
        ).where(
            DealWinIntent.deal_id == deal.id, DealWinIntent.actor_subject == subject,
            or_(DealWinIntent.state == "pending", DealWinIntent.acknowledged.is_(False)),
        ).order_by(DealWinIntent.reserved_generation.desc()).limit(2))).all()
        other_pending = (await session.scalar(select(literal(1)).select_from(DealWinIntent).where(
            DealWinIntent.deal_id == deal.id, DealWinIntent.actor_subject != subject,
            DealWinIntent.state == "pending",
        ).limit(1))) is not None
    except Exception as exc:
        raise HTTPException(503, "Win intent discovery is unavailable") from exc
    if len(own) > 1:
        raise HTTPException(503, "Win intent discovery is unavailable")
    item = own[0] if own else None
    if item is not None and (
        item.state not in {"pending", "committed", "cancelled"}
        or (item.state == "pending" and item.acknowledged)
        or item.expected_generation < 0
        or item.reserved_generation != item.expected_generation + 1
    ):
        raise HTTPException(503, "Win intent discovery is unavailable")
    try:
        canonical_key = str(UUID(item.request_key)) if item is not None else None
        if item is not None and canonical_key != item.request_key:
            raise ValueError("Noncanonical win intent key")
        own_intent = (DealWinIntentOwnOut(
            request_key=UUID(item.request_key), state=item.state, command_hash=item.command_hash,
            expected_funnel=item.expected_funnel, expected_stage=item.expected_stage,
            expected_generation=str(item.expected_generation),
            reserved_generation=str(item.reserved_generation),
        ) if item is not None else None)
    except (ValueError, ValidationError) as exc:
        raise HTTPException(503, "Win intent discovery is unavailable") from exc
    return DealWinIntentDiscoverOut(
        deal_id=deal.id, current_principal=subject,
        generation=str(deal.win_generation if deal.win_generation is not None else 0),
        other_pending=other_pending, own_intent=own_intent,
    )


router.add_api_route(
    "/deals/{deal_id}/win-intents/context", get_win_intent_read_context,
    methods=["GET"], response_model=DealWinIntentReadContextOut,
    route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/deals/{deal_id}/win-intents/discover", discover_win_intents,
    methods=["GET"], response_model=DealWinIntentDiscoverOut,
    route_class_override=PrivateNoStoreRoute,
)


async def get_win_command_context(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
) -> DealWinContextOut:
    """Read the current verified actor and visible stage; the POST rechecks both."""
    from modules.sales.deal_loss import current_writer

    await visible_deal_or_404(session, deal_id, access)
    user, access = await current_writer(session, core, user)
    row = (await session.execute(scope_deals(
        select(Deal.funnel, Deal.stage).where(Deal.id == deal_id), access,
    ))).one_or_none()
    if row is None:
        raise HTTPException(404, "Сделка не найдена")
    if not user.keycloak_user_id:
        raise HTTPException(403, "A stable authenticated principal is required for win commands")
    return DealWinContextOut(
        version=1, deal_id=deal_id, current_principal=user.keycloak_user_id,
        funnel=row.funnel, stage=row.stage,
    )


router.add_api_route(
    "/deals/{deal_id}/win-context", get_win_command_context,
    methods=["GET"], response_model=DealWinContextOut,
    name="get_win_command_context", route_class_override=PrivateNoStoreRoute,
)


async def post_deal_next_step_task_command(
    deal_id: int,
    payload: (
        DealNextStepTaskCommandIn | DealNextStepTaskCommandV2 | DealNextStepTaskCommandV3
        | SalesWorkContactCommand | DealCardStepCommand
    ),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Atomically save the next step and create a task for the confirmed deal owner."""
    from modules.sales.next_step_command import create_next_step_task

    return await create_next_step_task(
        session, core, user, access, deal_id=deal_id, payload=payload,
    )


async def get_deal_next_step_task_receipt(
    deal_id: int,
    request_key: UUID,
    request: Request,
    organization_id: int = Query(..., ge=1),
    installation_revision: int = Query(..., ge=1),
    version: str | None = Query(None),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Read a v1 receipt or fresh actor-bound v2/v3 context for one request key."""
    from modules.sales.next_step_command import (
        read_next_step_task_context_v2,
        read_next_step_task_context_v3,
        reconcile_next_step_task,
    )

    versions = request.query_params.getlist("version")
    if len(versions) > 1 and "2" in versions:
        raise HTTPException(422, "V2 context version must appear once")
    if version == "2":
        allowed = {"organization_id", "installation_revision", "version"}
        if (set(request.query_params) != allowed
                or any(len(request.query_params.getlist(key)) != 1 for key in request.query_params)):
            raise HTTPException(422, "V2 context requires unique organization, revision, and version parameters")
        if request.path_params.get("request_key") != str(request_key):
            raise HTTPException(422, "V2 request key must be canonical")
        organization_id = _ascii_integer(request.query_params["organization_id"], "organization_id")
        installation_revision = _ascii_integer(
            request.query_params["installation_revision"], "installation_revision",
        )
        return await read_next_step_task_context_v2(
            session, core, user, access, deal_id=deal_id, request_key=request_key,
            organization_id=organization_id, installation_revision=installation_revision,
        )
    if len(versions) > 1 and {"3", "4", "5"}.intersection(versions):
        raise HTTPException(422, "Context version must appear once")
    if version in {"3", "4", "5"}:
        allowed = {"organization_id", "installation_revision", "version"}
        if (set(request.query_params) != allowed
                or any(len(request.query_params.getlist(key)) != 1 for key in request.query_params)):
            raise HTTPException(422, f"V{version} context requires unique organization, revision, and version parameters")
        if request.path_params.get("request_key") != str(request_key):
            raise HTTPException(422, f"V{version} request key must be canonical")
        organization_id = _ascii_integer(request.query_params["organization_id"], "organization_id")
        installation_revision = _ascii_integer(
            request.query_params["installation_revision"], "installation_revision",
        )
        return await read_next_step_task_context_v3(
            session, core, user, access, deal_id=deal_id, request_key=request_key,
            organization_id=organization_id, installation_revision=installation_revision,
            version=int(version),
        )

    return await reconcile_next_step_task(
        session, core, user, access, deal_id=deal_id, request_key=request_key,
        organization_id=organization_id, installation_revision=installation_revision,
    )


router.add_api_route(
    "/deals/{deal_id}/next-step-task-commands", post_deal_next_step_task_command,
    methods=["POST"], response_model=(DealNextStepTaskReceiptOut | DealNextStepTaskReceiptV2Out
                                      | DealNextStepTaskReceiptV3Out | SalesWorkContactReceiptOut
                                      | DealCardStepReceiptOut), status_code=201,
    name="post_deal_next_step_task_command", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/deals/{deal_id}/next-step-task-commands/{request_key}", get_deal_next_step_task_receipt,
    methods=["GET"], response_model=(DealNextStepTaskReconcileOut | DealNextStepTaskContextV2Out
                                     | DealNextStepTaskContextV3Out | SalesWorkContactContextOut | DealCardStepContextOut),
    name="get_deal_next_step_task_receipt", route_class_override=PrivateNoStoreRoute,
)


async def post_deal_task_create_command(
    deal_id: int,
    payload: DealTaskCreateCommandV1,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Create one ordinary task atomically with an exact idempotency receipt."""
    from modules.sales.task_create_command import create_deal_task

    return await create_deal_task(
        session, core, user, access, deal_id=deal_id, payload=payload,
    )


async def get_deal_task_create_command_receipt(
    deal_id: int,
    request_key: UUID,
    request: Request,
    organization_id: int = Query(..., ge=1),
    installation_revision: int = Query(..., ge=1),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Read exact task-create history; `not_observed` never authorizes a resend."""
    if (request.path_params.get("request_key") != str(request_key)
            or set(request.query_params) != {"organization_id", "installation_revision"}
            or any(len(request.query_params.getlist(key)) != 1 for key in request.query_params)):
        raise HTTPException(422, "Task receipt lookup requires a canonical key and unique scope")
    organization_id = _ascii_integer(request.query_params["organization_id"], "organization_id")
    installation_revision = _ascii_integer(
        request.query_params["installation_revision"], "installation_revision",
    )
    from modules.sales.task_create_command import reconcile_deal_task_create

    return await reconcile_deal_task_create(
        session, core, user, access, deal_id=deal_id, request_key=request_key,
        organization_id=organization_id, installation_revision=installation_revision,
    )


async def get_deal_task_create_context(
    deal_id: int,
    request: Request,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Return current server-derived identity and installation scope for task creation."""
    if request.query_params:
        await session.rollback()
        raise HTTPException(422, "Task command context does not accept query parameters")
    from modules.sales.task_create_command import read_deal_task_create_context

    return await read_deal_task_create_context(
        session, core, user, access, deal_id=deal_id,
    )


async def get_deal_task_participants(
    deal_id: int,
    request: Request,
    q: str = Query("", max_length=128),
    offset: int = Query(0, ge=0, le=2_147_483_647),
    include_assignment: bool = False,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    from modules.sales.task_create_command import read_deal_task_participants

    if set(request.query_params) - {"q", "offset", "include_assignment"}:
        raise HTTPException(422, "Неизвестные параметры списка участников")
    return await read_deal_task_participants(
        session, core, user, access, deal_id=deal_id, query=q, offset=offset, include_assignment=include_assignment,
    )


router.add_api_route(
    "/deals/{deal_id}/task-commands", post_deal_task_create_command,
    methods=["POST"], response_model=DealTaskCreateResultV1, status_code=201,
    name="post_deal_task_create_command", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/deals/{deal_id}/task-commands/{request_key}", get_deal_task_create_command_receipt,
    methods=["GET"], response_model=DealTaskCreateReconcileOutV1,
    name="get_deal_task_create_command_receipt", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/deals/{deal_id}/task-command-context", get_deal_task_create_context,
    methods=["GET"], response_model=DealTaskCreateContextV1Out,
    name="get_deal_task_create_context", route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/deals/{deal_id}/task-participants", get_deal_task_participants,
    methods=["GET"], response_model=TaskParticipantPage,
    response_model_exclude_unset=True,
    name="get_deal_task_participants", route_class_override=PrivateNoStoreRoute,
)


@router.post("/deals/{deal_id}/win-commands", response_model=DealWinReceiptOut)
async def post_win_command(
    deal_id: int,
    payload: DealWinCommandIn,
    response: Response,
    expected_principal: str = Header(..., alias="X-Expected-Principal", min_length=1, max_length=64),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Opt-in exact win command; legacy /win retains its existing response and 409 behavior."""
    from modules.sales.deal_loss import assert_not_pending, lock_mutation

    response.headers["Cache-Control"] = "private, no-store"
    command = _win_command_data(deal_id, payload)
    command_hash = _win_command_hash(command)
    try:
        deal, access, user = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True)
        subject = _win_subject(user, expected_principal)
        prior = await session.get(DealWinReceipt, str(payload.request_key), populate_existing=True)
        if prior is not None:
            if (prior.deal_id != deal_id or prior.actor_subject != subject
                    or prior.command_hash != command_hash or prior.command != command):
                raise HTTPException(409, "Win command key already used for a different command")
            await _verified_win_receipt(session, prior)
            output = _win_receipt_output(prior, replayed=True)
            await session.rollback()
            return output
        await assert_not_pending(session, deal_id)
        if (deal.funnel, deal.stage) != (payload.expected_funnel, payload.expected_stage):
            raise HTTPException(409, "Deal stage changed; review before winning")
        won_code = await _resolve_won_stage(session, deal)
        await require_deal_rules(session, core, deal, deal.funnel, won_code, {})
        snapshot = await _capture_deal_win_snapshot(session, deal_id, core)
        closed_date = date.today().strftime("%d.%m.%Y")
        deal.closed_date = closed_date
        stage_event = record_stage(session, deal, won_code, by=user.username)
        core.event_bus.emit(session, "sales.deal.won", {
            "deal_id": snapshot["deal_id"], "number": snapshot["number"],
            "amount": float(Decimal(snapshot["amount"])), "owner": snapshot["owner"],
            "entity_ref": f"deal:{snapshot['deal_id']}",
            "sales_snapshot_version": 2, "sales_snapshot": snapshot,
        })
        await session.flush()
        receipt = DealWinReceipt(
            request_key=str(payload.request_key), deal_id=deal_id, actor_subject=subject,
            command_hash=command_hash, command=command, from_funnel=payload.expected_funnel,
            from_stage=payload.expected_stage, to_stage=won_code, closed_date=closed_date,
            stage_event_id=stage_event.id,
        )
        session.add(receipt)
        output = _win_receipt_output(receipt)
        await session.commit()
        return output
    except IntegrityError as exc:
        await session.rollback()
        if await session.get(DealWinReceipt, str(payload.request_key)) is not None:
            raise HTTPException(409, "Win command key already used") from exc
        raise
    except Exception:
        await session.rollback()
        raise


@router.get("/deals/{deal_id}/win-commands/{request_key}", response_model=DealWinReconcileOut)
async def get_win_command_receipt(
    deal_id: int,
    request_key: UUID,
    response: Response,
    expected_principal: str = Header(..., alias="X-Expected-Principal", min_length=1, max_length=64),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
    _: object = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """A missing receipt is inconclusive while an original POST may still be in flight."""
    from modules.sales.deal_loss import current_writer

    response.headers["Cache-Control"] = "private, no-store"
    await visible_deal_or_404(session, deal_id, access)
    user, access = await current_writer(session, core, user)
    await visible_deal_or_404(session, deal_id, access)
    subject = _win_subject(user, expected_principal)
    receipt = await session.get(DealWinReceipt, str(request_key), populate_existing=True)
    if receipt is None:
        return DealWinReconcileOut(state="not_observed", request_key=request_key)
    if receipt.deal_id != deal_id or receipt.actor_subject != subject:
        raise HTTPException(409, "Win command key already used for a different principal or deal")
    await _verified_win_receipt(session, receipt)
    return DealWinReconcileOut(state="committed", request_key=request_key,
                               receipt=_win_receipt_output(receipt))


_STAGE_UNDO_AUDIT = "sales.deal.stage_undone"


def _stage_history_event(event: DealStageEvent, undo: dict | None = None) -> StageEventOut:
    result = StageEventOut.model_validate(event)
    if undo is not None:
        result.reverts_stage_event_id = undo["reverts_stage_event_id"]
        result.undo_reason = undo["reason"]
    return result


async def _stage_undo_event(session, deal: Deal, stage_event_id: int | None = None) -> tuple[DealStageEvent, str]:
    events = select(DealStageEvent).where(DealStageEvent.deal_id == deal.id)
    event = await session.scalar(
        events.order_by(DealStageEvent.changed_at.desc(), DealStageEvent.id.desc()).limit(1)
        if stage_event_id is None else events.where(DealStageEvent.id == stage_event_id)
    )
    if event is None or event.to_stage != deal.stage:
        raise HTTPException(409, "История стадии обновилась. Проверьте последнее перемещение.")
    newer = await session.scalar(select(DealStageEvent.id).where(
        DealStageEvent.deal_id == deal.id,
        or_(
            DealStageEvent.changed_at > event.changed_at,
            and_(DealStageEvent.changed_at == event.changed_at, DealStageEvent.id > event.id),
            # Local writes remain ordered under the deal lock even if a clock moves backwards.
            and_(DealStageEvent.source_ref.is_(None), DealStageEvent.id > event.id),
        ),
    ).limit(1))
    if newer is not None:
        raise HTTPException(409, "История стадии обновилась. Проверьте последнее перемещение.")
    original = await session.scalar(select(AuditLog.detail).where(
        AuditLog.entity_ref == f"deal:{deal.id}",
        AuditLog.action == "sales.deal.fields_updated",
        AuditLog.detail["board_stage_event_id"].as_integer() == event.id,
    ))
    if (original is None or original.get("board_funnel") != deal.funnel or event.from_stage is None
            or event.from_stage == deal.stage or deal.closed_date):
        raise HTTPException(409, "Этот переход нельзя отменить в канбане")
    return event, event.from_stage


async def _stage_undo_stages(session, core, user, access, deal: Deal, previous_stage: str, *, lock_catalog=False):
    stage_org = await _stage_organization_for_actor(session, core, user, access, deal.id) if any(
        stage.startswith(ORGANIZATION_STAGE_PREFIX) for stage in (deal.stage, previous_stage)
    ) else None
    if lock_catalog:
        await lock_stage_catalog(session)
    choices = {row["id"]: row["title"] for row in await _board_stages(
        session, deal.funnel, organization_id=stage_org,
    ) if row["kind"] == "normal"}
    if previous_stage not in choices or deal.stage not in choices:
        raise HTTPException(409, "Для отмены обе стадии должны быть активны в текущей воронке")
    return choices


async def _guard_stage_undo(session, deal: Deal, previous_stage: str) -> None:
    from modules.sales.deal_loss import guard_patch

    await guard_patch(session, deal, {"stage": previous_stage})
    await guard_tender_stage(session, deal, (deal.funnel, previous_stage), undo=True)


async def get_deal_stage_undo_context(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Identify the last ordinary board event. The command still checks current stage rules."""
    from modules.sales.deal_loss import lock_mutation

    # Organization stages may verify book access. Establish the same lock order
    # as the mutation before looking up the stage catalog.
    deal, _, _ = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True, read_only=True)
    _, effective_user, fresh_access = await lock_current_deal_writer(session, core, user, deal)
    result = DealStageUndoContextOut(deal_id=deal_id, candidate=None)
    try:
        event, previous_stage = await _stage_undo_event(session, deal)
        if deal.crm_client_id is not None:
            await crm_clients.visible_client(session, deal.crm_client_id, fresh_access)
        choices = await _stage_undo_stages(session, core, effective_user, fresh_access, deal, previous_stage)
        await _guard_stage_undo(session, deal, previous_stage)
    except HTTPException as exc:
        if exc.status_code not in {409, 422}:
            raise
        return result
    result.candidate = DealStageUndoCandidateOut(
        stage_event_id=event.id, funnel=deal.funnel, current_stage=deal.stage,
        current_stage_title=choices[deal.stage], previous_stage=previous_stage,
        previous_stage_title=choices[previous_stage],
        expected_principal=effective_user.keycloak_user_id or effective_user.username,
    )
    return result


router.add_api_route(
    "/deals/{deal_id}/stage-undo-context", get_deal_stage_undo_context, methods=["GET"],
    response_model=DealStageUndoContextOut, name="get_deal_stage_undo_context",
    route_class_override=PrivateNoStoreRoute,
)


@router.post("/deals/{deal_id}/history/{stage_event_id}/undo", response_model=DealStageUndoOut)
async def undo_deal_stage(
    deal_id: int,
    payload: DealStageUndoIn,
    response: Response,
    stage_event_id: int = Path(gt=0, le=2_147_483_647),
    expected_principal: str = Header(..., alias="X-Expected-Principal", min_length=1, max_length=128),
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Reverse one exact ordinary move while preserving both history entries."""
    from modules.sales.deal_loss import lock_mutation

    response.headers["Cache-Control"] = "private, no-store"
    claimed_user = user
    try:
        deal, _, _ = await lock_mutation(session, deal_id, access, core, user, verify_ownership=True)
        actor, user, access = await lock_current_deal_writer(session, core, claimed_user, deal)
        if (user.keycloak_user_id or user.username) != expected_principal:
            raise HTTPException(409, "Пользователь изменился. Откройте сделку заново.")

        scope = select(AuditLog.detail).where(AuditLog.entity_ref == f"deal:{deal.id}")
        receipt = await session.scalar(scope.where(
            AuditLog.action == _STAGE_UNDO_AUDIT,
            AuditLog.detail["reverts_stage_event_id"].as_integer() == stage_event_id,
        ))
        if receipt is not None:
            if receipt["actor_id"] != actor.id or receipt["reason"] != payload.reason:
                raise HTTPException(409, "Сохранённое перемещение уже отменено")
            event = await session.scalar(select(DealStageEvent).where(
                DealStageEvent.deal_id == deal.id, DealStageEvent.id == receipt["stage_event_id"],
            ))
            if event is None:
                raise HTTPException(409, "Запись об отмене требует сверки")
            result = DealStageUndoOut(deal_id=deal.id, current_funnel=deal.funnel,
                                      current_stage=deal.stage, event=_stage_history_event(event, receipt))
            await session.rollback()
            return result

        original_event, previous_stage = await _stage_undo_event(session, deal, stage_event_id)
        if deal.crm_client_id is not None:
            await crm_clients.visible_client(session, deal.crm_client_id, access, lock=True)
        await _stage_undo_stages(session, core, user, access, deal, previous_stage, lock_catalog=True)
        await _guard_stage_undo(session, deal, previous_stage)
        proposed_meeting = None
        if (deal.funnel, previous_stage) == MEETING_STAGE:
            meeting = await _meeting_for_stage(session, deal.id)
            if not (deal.next_step or "").strip() and deal.next_step_at is None:
                proposed_meeting = meeting
        step = step_from_meeting(proposed_meeting) if proposed_meeting is not None else {}
        if deal.crm_client_id is not None:
            await _require_crm_stage_fields(
                session, deal.crm_client_id, deal.funnel, previous_stage, deal_id=deal.id, title=deal.title,
                next_step=step.get("next_step", deal.next_step),
                next_step_at=_task_naive_utc(step.get("next_step_at", deal.next_step_at)),
            )
        await require_deal_rules(session, core, deal, deal.funnel, previous_stage, step, meeting=proposed_meeting)
        if proposed_meeting is not None:
            await apply_meeting_step(session, deal, proposed_meeting, previous_task_id=None, actor=user.username)

        event = record_stage(session, deal, previous_stage, by=user.username)
        await session.flush()
        ownership = await session.get(DealOwnership, deal.id)
        receipt = {
            "schema_version": 1, "deal_number": deal.number,
            "organization_id": ownership.organization_id if ownership else None,
            "actor_id": actor.id, "stage_event_id": event.id, "reverts_stage_event_id": stage_event_id,
            "reason": payload.reason, "changes": {"stage": {"before": original_event.to_stage, "after": previous_stage}},
        }
        session.add(AuditLog(actor=user.username, action=_STAGE_UNDO_AUDIT,
                             entity_ref=f"deal:{deal.id}", detail=receipt))
        result = DealStageUndoOut(deal_id=deal.id, current_funnel=deal.funnel,
                                  current_stage=deal.stage, event=_stage_history_event(event, receipt))
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise


@router.get("/deals/{deal_id}/history", response_model=list[StageEventOut])
async def deal_history(
    deal_id: int,
    response: Response,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Хронология смен стадий сделки (SALES-43)."""
    await visible_deal_or_404(session, deal_id, access)
    events = (
        await session.execute(
            select(DealStageEvent)
            .where(DealStageEvent.deal_id == deal_id)
            .order_by(DealStageEvent.changed_at, DealStageEvent.id)
        )
    ).scalars().all()
    if not events:
        return []
    notes = (await session.execute(select(AuditLog.action, AuditLog.detail).where(
        AuditLog.entity_ref == f"deal:{deal_id}", AuditLog.action.in_((_STAGE_UNDO_AUDIT, "sales.deal.deferred")),
    ))).all()
    reversals = {detail["stage_event_id"]: detail for action, detail in notes if action == _STAGE_UNDO_AUDIT}
    result = [_stage_history_event(event, reversals.get(event.id)) for event in events]
    response.headers["Cache-Control"] = "private, no-store"
    deferred = [detail for action, detail in notes if action == "sales.deal.deferred"]
    if not deferred:
        return result
    from core.services.crm_work_intake import active_intake_employee

    # The history was read after the initial visibility check. Re-read the
    # owner after those rows so an intervening transfer cannot reveal new notes.
    owner_id = await session.scalar(select(Deal.owner_id).where(Deal.id == deal_id))
    if access.own_only and owner_id != access.employee_id:
        raise HTTPException(404, "Сделка не найдена")
    if (access.employee_id is not None and owner_id == access.employee_id
            and await active_intake_employee(session, access.employee_id)):
        organization_id = await deal_stage_organization(session, deal_id, lock_installation=True)
    else:
        organization_id = await _stage_organization_for_actor(session, core, user, access, deal_id)
    if organization_id is None:
        return result
    deferral_by_event = {row["stage_event_id"]: row for row in deferred if row["organization_id"] == organization_id}
    for row in result:
        if (deferral := deferral_by_event.get(row.id)) is not None:
            row.deferred_until = date.fromisoformat(deferral["deferred_until"])
            row.deferred_reason = deferral["reason"]
    return result


@router.get("/deals/{deal_id}/timeline/comments", response_model=list[TimelineCommentOut])
async def deal_timeline_comments(
    deal_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Comments for this visible deal, ordered by source time."""
    await visible_deal_or_404(session, deal_id, access)
    return (
        await session.execute(
            select(CrmTimelineComment)
            .where(CrmTimelineComment.deal_id == deal_id,
                   CrmTimelineComment.entity_type == "deal")
            .order_by(CrmTimelineComment.created_at, CrmTimelineComment.id)
        )
    ).scalars().all()


@router.get(
    "/deals/{deal_id}/timeline/comments/{comment_id}/attachments",
    response_model=list[TimelineAttachmentOut],
)
async def list_deal_timeline_comment_attachments(
    deal_id: int,
    comment_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """List private-file metadata only after checking the visible deal/comment chain."""
    await visible_deal_or_404(session, deal_id, access)
    comment = await session.scalar(
        select(CrmTimelineComment.id).where(
            CrmTimelineComment.id == comment_id,
            CrmTimelineComment.entity_type == "deal",
            CrmTimelineComment.deal_id == deal_id,
        )
    )
    if comment is None:
        raise HTTPException(status_code=404, detail="Комментарий не найден")
    rows = (
        await session.execute(
            select(CrmTimelineAttachment)
            .where(CrmTimelineAttachment.comment_id == comment_id)
            .order_by(CrmTimelineAttachment.id)
        )
    ).scalars().all()
    return [
        TimelineAttachmentOut(
            id=row.id,
            filename=timeline_storage.safe_download_filename(row.filename),
            content_type=timeline_storage.safe_content_type(row.content_type),
            size_bytes=row.size_bytes,
        )
        for row in rows
    ]


@router.get(
    "/deals/{deal_id}/timeline/comments/{comment_id}/attachments/{attachment_id}/download",
    name="download_deal_timeline_comment_attachment",
)
async def download_deal_timeline_comment_attachment(
    deal_id: int,
    comment_id: int,
    attachment_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Download a verified attachment through the same visible deal/comment owner chain."""
    await visible_deal_or_404(session, deal_id, access)
    comment = await session.scalar(
        select(CrmTimelineComment.id).where(
            CrmTimelineComment.id == comment_id,
            CrmTimelineComment.entity_type == "deal",
            CrmTimelineComment.deal_id == deal_id,
        )
    )
    if comment is None:
        raise HTTPException(status_code=404, detail="Вложение не найдено")
    attachment = await session.scalar(
        select(CrmTimelineAttachment).where(
            CrmTimelineAttachment.id == attachment_id,
            CrmTimelineAttachment.comment_id == comment_id,
        )
    )
    if attachment is None:
        raise HTTPException(status_code=404, detail="Вложение не найдено")
    try:
        snapshot = await asyncio.to_thread(timeline_storage.snapshot_attachment, attachment)
    except (timeline_storage.AttachmentRejected, OSError, ValueError):
        raise HTTPException(status_code=404, detail="Вложение не найдено") from None
    filename = timeline_storage.safe_download_filename(attachment.filename)
    try:
        return _TimelineAttachmentStreamingResponse(
            snapshot,
            media_type=timeline_storage.safe_content_type(attachment.content_type),
            headers={
                "Cache-Control": "private, no-store",
                "X-Content-Type-Options": "nosniff",
                "Content-Disposition": f"attachment; filename*=utf-8''{quote(filename, safe='')}",
            },
        )
    except BaseException:
        snapshot.close()
        raise


@router.get("/leads/{lead_id}/tasks", response_model=list[LeadTaskOut])
async def list_lead_tasks(
    lead_id: int,
    response: Response,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("leads.lead.read")),
    access: DealAccess = Depends(get_deal_access),
) -> list[LeadTaskOut]:
    """List the tasks bound to a visible lead without exposing other CRM bindings."""
    from modules.leads.access import scope_leads, visible_lead
    from modules.leads.models import Lead

    response.headers["Cache-Control"] = "private, no-store"
    await visible_lead(session, lead_id, access)
    in_scope = scope_leads(select(Lead.id).where(Lead.id == lead_id), access).exists()
    linked_tasks = select(DealTaskCrmLink.task_id).where(DealTaskCrmLink.lead_id == lead_id)
    tasks = await session.execute(
        select(DealTask.id, DealTask.title, DealTask.kind, DealTask.due_at, DealTask.status)
        .where(in_scope, DealTask.id.in_(linked_tasks))
        .order_by(DealTask.status.in_(_OPEN_TASK_STATUSES).desc(), DealTask.due_at.asc().nulls_last(), DealTask.id)
    )
    return [LeadTaskOut(**task, overdue=_task_overdue(task["status"], task["due_at"])) for task in tasks.mappings()]


@router.get("/deals/{deal_id}/tasks", response_model=list[TaskListOut])
async def list_tasks(
    deal_id: int,
    response: Response,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Задачи по сделке (SALES-41): открытые — первыми, по сроку."""
    response.headers["Cache-Control"] = "private, no-store"
    await visible_deal_or_404(session, deal_id, access)
    visible_deal = scope_deals(select(Deal.id).where(Deal.id == deal_id), access).exists()
    stmt = select(DealTask).where(visible_deal, or_(
        DealTask.deal_id == deal_id,
        DealTask.id.in_(select(DealTaskCrmLink.task_id).where(DealTaskCrmLink.deal_id == deal_id)),
    )).order_by(
        DealTask.status.in_(_OPEN_TASK_STATUSES).desc(),
        DealTask.due_at, DealTask.id,
    )
    from core.services.crm_work_intake import deal_intake_sources

    atomic, meeting = await step_sources_available(session)
    current = None
    if atomic or meeting:
        task_id = current_step_task_id(atomic, meeting, intake_enabled=await deal_intake_sources(session))
        current = scope_deals(select(task_id).select_from(Deal).where(Deal.id == deal_id), access).scalar_subquery()
    return await _task_list_out(session, stmt, access, current_step_id=current)


@router.get("/tasks", response_model=list[TaskListOut])
async def list_all_tasks(
    response: Response,
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Browse tasks, including source tasks without a deal, within CRM visibility."""
    response.headers["Cache-Control"] = "private, no-store"
    stmt = scope_tasks(select(DealTask), access)
    return await _task_list_out(session, stmt.order_by(DealTask.created_at.desc(), DealTask.id.desc())
                                .limit(limit).offset(offset), access)


@router.post("/deals/{deal_id}/tasks", response_model=TaskOut, status_code=201)
async def create_task(
    deal_id: int,
    payload: TaskCreate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Поставить задачу по сделке (SALES-41) — событие ``sales.task.created`` (→ audit)."""
    from modules.sales.task_create_command import (
        _current_task_installation_scope,
        write_deal_task_plan,
    )
    from modules.sales.task_plan import plan_assignee

    if payload.kind == "meeting" or payload.plan is not None:
        from modules.sales.deal_loss import lock_mutation

        deal, access, user = await lock_mutation(
            session, deal_id, access, core, user, verify_ownership=payload.plan is not None,
        )
    else:
        deal = await visible_deal_or_404(session, deal_id, access)
    if payload.plan is None:
        assigned_id = require_owner_assignment(access, payload.assignee_id)
    else:
        organization_id, _, _, effective, fresh_access = await _current_task_installation_scope(session, core, user, deal)
        assigned_id = await plan_assignee(
            session, fresh_access, effective.roles, organization_id, deal.owner_id, payload.assignee_id,
        )
    task = DealTask(
        deal_id=deal_id,
        title=payload.title,
        kind=payload.kind,
        assignee_id=assigned_id,
        due_at=_task_naive_utc(payload.due_at),
    )
    session.add(task)
    await session.flush()
    if payload.plan is not None:
        await write_deal_task_plan(session, core, user, deal, task, payload.plan)
    if payload.kind == "meeting":
        await adopt_new_meeting(session, deal, task, actor=user.username)
    session.add(DealTaskCrmLink(task_id=task.id, ordinal=0, deal_id=deal_id))
    core.event_bus.emit(
        session,
        "sales.task.created",
        {"task_id": task.id, "deal_id": deal_id, "entity_ref": f"deal:{deal_id}"},
    )
    await session.commit()
    return (await _task_out_many(session, [task], access))[0]


@router.patch("/tasks/{task_id}", response_model=TaskOut)
async def update_task(
    task_id: int,
    payload: TaskUpdate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Изменить задачу: перенос срока / исполнение / отмена. При закрытии (``done``)
    ставит ``done_at`` и публикует ``sales.task.completed`` (→ audit, SALES-41)."""
    from modules.sales.deal_loss import lock_mutation
    from modules.sales.task_create_command import (
        _current_task_installation_scope,
        write_deal_task_plan,
    )
    from modules.sales.task_plan import plan_assignee, read_task_plans, write_task_plan

    # Keep organization → deal → task ordering shared by the stage transition.
    identity = select(DealTask.deal_id, DealTask.source_ref).where(DealTask.id == task_id)
    visible = (await session.execute(scope_tasks(identity, access))).one_or_none()
    if visible is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    if visible.source_ref is not None:
        raise HTTPException(status_code=409, detail="Импортированная задача доступна только для чтения")
    deal, access, user = await lock_mutation(
        session, visible.deal_id, access, core, user,
        verify_ownership=payload.plan is not None or payload.plan_edit_basis is not None,
    )
    task_stmt = select(DealTask).where(DealTask.id == task_id, DealTask.deal_id == deal.id)
    task = await session.scalar(scope_tasks(task_stmt, access).with_for_update(of=DealTask)
                                .execution_options(populate_existing=True))
    if task is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    if task.source_ref is not None:
        raise HTTPException(status_code=409, detail="Импортированная задача доступна только для чтения")
    data = payload.model_dump(exclude_unset=True, exclude={"plan", "plan_edit_basis"})
    if "due_at" in data:
        data["due_at"] = _task_naive_utc(data["due_at"])
    requested_status = data.get("status")
    basis = payload.plan_edit_basis
    cancel_task = basis is not None and basis.expected_status is not None
    ordinary = task.kind != "meeting"
    check_cancellation = ordinary and (task.status == "canceled" or requested_status == "canceled")
    stored = None
    if basis is not None or "assignee_id" in data or check_cancellation:
        stored = (await read_task_plans(session, {task.id}, access)).get(task.id)
    standalone_task = stored is not None
    if check_cancellation and not standalone_task:
        standalone_task = bool(await session.scalar(select(_ordinary_task_created()).select_from(DealTask).where(
            DealTask.id == task.id,
        )))
    if check_cancellation and standalone_task and not cancel_task:
        message = ("Задача уже отменена" if task.status == "canceled"
                   else "Обновите задачу и повторите отмену из карточки")
        raise HTTPException(409, message)
    cancel_actor_employee_id = None
    if basis is not None:
        org, revision, actor, _, _ = await _current_task_installation_scope(session, core, user, deal)
        if cancel_task:
            if (payload.model_fields_set != {"status", "plan_edit_basis"}
                    or requested_status != "canceled" or not ordinary):
                raise HTTPException(422, "Для отмены задачи передайте только новый статус и исходное состояние")
            next_step_receipt = await session.scalar(select(DealNextStepTaskReceipt.task_id).where(
                DealNextStepTaskReceipt.task_id == task.id, DealNextStepTaskReceipt.deal_id == deal.id,
            ))
            if not standalone_task or next_step_receipt is not None:
                raise HTTPException(409, "Задача относится к другому действию в карточке сделки")
            current_status_matches = task.status in {basis.expected_status, "canceled"}
            cancel_actor_employee_id = actor.employee_id
        else:
            if payload.plan is None or not data.get("title", "").strip() or len(data["title"]) > 255:
                raise HTTPException(422, "Укажите действие и ожидаемый результат задачи")
            current_status_matches = task.status in {"open", "in_progress", "awaiting_control", "postponed"}
        if ((org, revision, f"app_user:{actor.id}") !=
                (basis.organization_id, basis.installation_revision, basis.expected_principal)
                or not current_status_matches
                or (task.title, task.due_at, task.assignee_id, stored) !=
                (basis.title, _task_naive_utc(basis.due_at), basis.assignee_id,
                 basis.plan.model_dump() if basis.plan is not None else None)):
            raise HTTPException(409, "Задача изменилась. Откройте её снова")
    if "assignee_id" in data:
        if stored is not None or payload.plan is not None:
            org, _, _, effective, fresh_access = await _current_task_installation_scope(session, core, user, deal)
            data["assignee_id"] = await plan_assignee(
                session, fresh_access, effective.roles, org, task.assignee_id or deal.owner_id, data["assignee_id"],
            )
        else:
            data["assignee_id"] = require_owner_assignment(access, data["assignee_id"])
    changed_fields = [key for key, value in data.items() if getattr(task, key) != value]
    becoming_done = data.get("status") == "done" and task.status != "done"
    was_meeting = task.kind == "meeting"
    for key, value in data.items():
        setattr(task, key, value)
    if "plan" in payload.model_fields_set:
        if await write_deal_task_plan(session, core, user, deal, task, payload.plan):
            changed_fields.append("plan")
    elif "assignee_id" in changed_fields:
        if stored is not None:
            await write_task_plan(session, task, TaskPlan.model_validate(stored))
    if changed_fields:
        from modules.sales.next_step_command import SALES_TASK_EDITED

        detail = {"deal_id": task.deal_id, "changed_fields": changed_fields}
        if "status" in changed_fields:
            detail["status_after"] = task.status
            if cancel_actor_employee_id is not None:
                from modules.hr.models import Employee

                name = await session.scalar(select(Employee.full_name).where(Employee.id == cancel_actor_employee_id))
                if name and name.strip():
                    detail["actor_name"] = name.strip()
        session.add(AuditLog(
            actor=user.username, action=SALES_TASK_EDITED, entity_ref=f"task:{task.id}", detail=detail,
        ))
    if becoming_done:
        task.done_at = _utcnow()
        core.event_bus.emit(
            session,
            "sales.task.completed",
            {"task_id": task.id, "deal_id": task.deal_id, "entity_ref": f"deal:{task.deal_id}"},
        )
    if was_meeting and {"title", "kind", "due_at", "status"}.intersection(changed_fields):
        await update_bound_meeting_step(session, deal, task, actor=user.username)
    elif task.kind == "meeting" and "kind" in changed_fields:
        await adopt_new_meeting(session, deal, task, actor=user.username)
    await session.commit()
    return (await _task_out_many(session, [task], access))[0]


async def _prepare_board_deal_intake(session, core, user, requested, document, *, source_id=None):
    from core.services.crm_work_intake import active_intake_employee, deal_intake_sources
    from modules.sales.catalog_price_access import (
        CatalogPriceAuthorizationError,
        _current_sales_identity,
    )

    if not (await deal_intake_sources(session)).direct:
        raise HTTPException(503, "Создание сделки из доски юрлица временно недоступно")
    identity = await session.get(PlatformInstallation, 1, populate_existing=True)
    if (identity is None or identity.organization_id != requested.organization_id
            or (source_id is None and identity.revision != requested.installation_revision)):
        raise HTTPException(409, "Юрлицо доски изменилось. Обновите страницу.")
    accounting = getattr(core.services, "accounting", None)
    if accounting is None:
        raise HTTPException(503, "Настройки юрлица временно недоступны")
    await accounting.lock_event_organization(session, requested.organization_id)
    locked = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1, PlatformInstallation.organization_id == requested.organization_id,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if locked is None or (source_id is None and locked.revision != requested.installation_revision):
        raise HTTPException(409, "Юрлицо доски изменилось. Обновите страницу.")
    if source_id is not None and await session.scalar(
        select(Deal.id).where(Deal.id == source_id).with_for_update(read=True, of=Deal),
    ) is None:
        raise HTTPException(404, "Сделка не найдена")
    try:
        account, effective = await _current_sales_identity(
            session, user, auth_mode=get_settings().auth_mode, user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
    if not has_permission(core, effective, "sales.deal.write"):
        raise HTTPException(403, "Недостаточно прав для создания сделки")
    if source_id is not None and not has_permission(core, effective, "sales.deal.read"):
        raise HTTPException(403, "Недостаточно прав для чтения исходной сделки")
    access = await get_deal_access_for_user(session, effective)
    if not access.own_only:
        await accounting.source_member(session, requested.organization_id, effective)
    elif account.employee_id != access.employee_id or not await active_intake_employee(session, access.employee_id):
        raise HTTPException(403, "Ответственный продавец не подтверждён")
    serialized = json.dumps(document, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    digest = hashlib.sha256(serialized.encode()).hexdigest()
    key = str(requested.request_key)
    existing = await session.scalar(select(CrmDirectDealIntake).where(
        CrmDirectDealIntake.actor_user_id == account.id, CrmDirectDealIntake.request_key == key,
    ))
    if existing is not None:
        if existing.request_digest != digest or existing.organization_id != requested.organization_id:
            raise HTTPException(409, "Эта попытка сохранения уже использована для другой сделки")
        return access, None, await visible_deal_or_404(session, existing.deal_id, access)
    if locked.revision != requested.installation_revision:
        raise HTTPException(409, {
            "code": "repeat_order_scope_changed",
            "message": "Предыдущая попытка не сохранилась. Обновите страницу и нажмите «Повторить заказ» ещё раз.",
        })
    return access, CrmDirectDealIntake(
        actor_user_id=account.id, organization_id=requested.organization_id,
        installation_revision=requested.installation_revision, request_key=key, request_digest=digest,
    ), None


@router.post("/deals", response_model=DealRead, status_code=201)
async def create_deal(
    payload: BoardDealCreate,
    session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Создать сделку и опубликовать доменное событие через шину ядра."""
    from modules.sales.deal_loss import kind_map
    try:
        intake = None
        if payload.board_scope is not None:
            if payload.crm_client_id is None:
                raise HTTPException(422, "Выберите клиента CRM")
            if payload.number.startswith("CRM-LEAD-"):
                raise HTTPException(422, "Этот формат номера используется для сделок из заявок")
            access, intake, replay = await _prepare_board_deal_intake(
                session, core, user, payload.board_scope, payload.model_dump(mode="json"),
            )
            if replay is not None:
                return replay
        data = DealCreate.model_validate(payload.model_dump(exclude={"board_scope"}))
        data.owner_id, owner_name = await resolve_owner_assignment(session, access, data.owner_id, repair=intake is not None)
        if intake is not None and data.owner_id is None:
            raise HTTPException(422, "Выберите ответственного за сделку")
        if owner_name is not None:
            data.owner = owner_name
        if data.crm_client_id is not None:
            client = await crm_clients.visible_client(session, data.crm_client_id, access, lock=True)
            if data.owner_id != client.owner_id:
                raise HTTPException(422, "Владелец сделки должен совпадать с владельцем CRM-клиента")
            data.counterparty = client.name
            if data.counterparty_id is not None and data.counterparty_id != client.counterparty_id:
                raise HTTPException(422, "Контрагент должен совпадать с подтверждённой связью CRM-клиента")
            data.counterparty_id = client.counterparty_id
            if data.counterparty_id is None and data.branch_id is not None:
                raise HTTPException(422, "Для выбора филиала требуется подтверждённый контрагент")
            try:
                data.next_step_at = _task_naive_utc(data.next_step_at)
            except OverflowError:
                raise HTTPException(422, "Неверный срок следующего шага") from None
        if data.crm_client_id is None or data.counterparty_id is not None:
            party_data = data.model_dump()
            await prepare_party_change(session, party_data)
            data = DealCreate.model_validate(party_data)

        await lock_stage_catalog(session)
        stage_org = intake.organization_id if intake is not None else None
        if data.stage.startswith(ORGANIZATION_STAGE_PREFIX) and data.stage not in {
            row["id"] for row in await _board_stages(session, data.funnel, organization_id=stage_org)
        }:
            raise HTTPException(422, "Нужна активная стадия юрлица сделки")
        if (data.funnel, data.stage) == MEETING_STAGE:
            raise _meeting_required()
        if (data.funnel, data.stage) in PROTECTED_STAGES:
            raise tender_submission_required()
        initial_kind = (await kind_map(session, data.funnel)).get(data.stage)
        defined_kind = initial_kind
        if defined_kind is None:
            defined_kind = await session.scalar(select(Stage.kind).where(
                Stage.funnel == data.funnel, Stage.code == data.stage, await stage_scope_filter(session, stage_org),
            ))
            if defined_kind is None:
                defined_kind = next((stage["kind"] for stage in canonical_stages()
                                     if (stage["funnel"], stage["code"]) == (data.funnel, data.stage)), None)
        if defined_kind == "cond_lost":
            raise _conditional_refusal_required()
        if initial_kind == "lost":
            raise HTTPException(409, "Create an open deal before requesting loss")
        if access.own_only or data.crm_client_id is not None:
            kinds = {
                row["id"]: row["kind"] for row in await _board_stages(session, data.funnel, organization_id=stage_org)
            }
            if data.stage not in kinds:
                raise HTTPException(422, "Нужна активная стадия целевой воронки")
            if kinds[data.stage] in {"won", "lost"} or data.closed_date is not None:
                raise HTTPException(422, "Создайте открытую сделку; закрытие выполняется через /win или /lose")
            if data.crm_client_id is not None and kinds[data.stage] == "normal" and (
                data.stage != next(iter(kinds))
                or (data.funnel, data.stage) in _STAGE_DOCUMENT_KINDS
                or (data.funnel, data.stage) == ("new_clients", "qual")
            ):
                await _require_crm_stage_fields(
                    session, data.crm_client_id, data.funnel, data.stage, deal_id=None, title=data.title,
                    next_step=data.next_step, next_step_at=data.next_step_at,
                )
        deal = await DealRepository(session).create(data, stage_actor=user.username if intake is not None else None)
        if intake is not None:
            intake.deal_id = deal.id
            intake.initial_owner_id = deal.owner_id
            session.add(intake)
            await session.flush()
            stages = await _board_stages(session, deal.funnel, organization_id=stage_org)
            if stages and deal.stage != stages[0]["id"]:
                await require_deal_rules(session, core, deal, deal.funnel, deal.stage, {})
            await _bind_board_document_identity(session, core, user, access, deal, client, intake.organization_id)
        core.event_bus.emit(session, "sales.deal.created", {"number": deal.number, "title": deal.title})
        if deal.ship_deadline:
            await emit_ship_deadline(session, core, deal)
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        if intake is not None and getattr(getattr(exc.orig, "diag", None), "constraint_name", None) == "uq_deal_number":
            raise HTTPException(409, {
                "code": "board_deal_number_taken",
                "message": "Сделка с таким номером уже существует. Укажите другой номер.",
            }) from exc
        raise HTTPException(status_code=409, detail="Сделка с таким номером уже существует")
    return deal


async def _repeat_order_source_available(session) -> bool:
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regclass('crm_repeat_order_source') IS NOT NULL"),
    ))


async def _repeat_order_source_id(session, deal_id):
    if not await _repeat_order_source_available(session):
        return None
    return await session.scalar(select(CrmRepeatOrderSource.source_deal_id).where(CrmRepeatOrderSource.deal_id == deal_id))


async def _require_confirmed_repeat_organization(session, source_id, organization_id):
    owner = await session.get(DealOwnership, source_id, populate_existing=True)
    proven = owner.organization_id if owner is not None else await card_intake_organization(session, source_id)
    if proven != organization_id:
        raise HTTPException(409, "Подтвердите исходную сделку в текущем юрлице")


async def _save_new_document_identity(session, deal, org_id, access, actor, client_snapshot, evidence):
    from modules.sales.accounting_ownership import snapshot as ownership_snapshot
    from modules.sales.client_document_register import DealClientBinding

    session.add(DealOwnership(deal_id=deal.id, organization_id=org_id, evidence=evidence, actor=actor,
                              snapshot=await ownership_snapshot(session, deal.id, access)))
    await session.flush()
    session.add(DealClientBinding(deal_id=deal.id, organization_id=org_id,
                                  counterparty_id=client_snapshot["client"]["id"],
                                  snapshot=client_snapshot, evidence=evidence, actor=actor))


async def _bind_board_document_identity(session, core, user, access, deal, client, org_id):
    from modules.sales.client_document_register import preview_snapshot

    if not client.unp or client.counterparty_id is None or deal.counterparty_id != client.counterparty_id:
        return
    try:
        actor = await core.services.accounting.source_member(session, org_id, user)
    except HTTPException as exc:
        if exc.status_code == 403:
            return  # CRM work remains available for a seller outside the accounting book.
        raise
    buyer = await session.get(Counterparty, client.counterparty_id, populate_existing=True)
    if buyer is None or not buyer.is_active or buyer.merged_into_id is not None or buyer.unp != client.unp:
        return
    client_snapshot = await preview_snapshot(session, org_id, deal, buyer.id)
    evidence = f"Клиент CRM ID {client.id} выбран при создании сделки на доске своего юрлица"
    await _save_new_document_identity(session, deal, org_id, access, actor, client_snapshot, evidence)


async def _inherit_repeat_document_identity(session, source, deal, org_id, access, actor):
    from modules.sales.client_document_register import DealClientBinding, preview_snapshot

    source_binding = await session.get(DealClientBinding, source.id)
    if source_binding is None or source_binding.organization_id != org_id:
        return
    buyer_id = await session.scalar(select(confirmed_document_buyer_id()).where(Deal.id == source.id))
    if buyer_id != source_binding.counterparty_id:
        return
    try:
        client_snapshot = await preview_snapshot(session, org_id, deal, buyer_id)
    except HTTPException as exc:
        if exc.status_code not in (404, 409):
            raise
        return  # The buyer ceased to qualify while the new deal was being created.
    original_buyer = source_binding.snapshot.get("client", {})
    if (original_buyer.get("id"), original_buyer.get("unp")) != (buyer_id, client_snapshot["client"]["unp"]):
        return
    evidence = f"Подтверждённые реквизиты исходной сделки ID {source.id}"
    await _save_new_document_identity(session, deal, org_id, access, actor, client_snapshot, evidence)


@router.get("/deals/{deal_id}/repeat-order-context", response_model=BoardOrganizationScope)
async def repeat_order_context(
    deal_id: int,
    response: Response,
    session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    await visible_deal_or_404(session, deal_id, access)
    if not has_permission(core, user, "sales.deal.read"):
        raise HTTPException(403, "Недостаточно прав для чтения исходной сделки")
    if not await _repeat_order_source_available(session):
        raise HTTPException(503, "Создание повторных сделок пока недоступно")
    scope, _, can_create = await _scoped_board_installation(session, core, user, access)
    if not can_create:
        raise HTTPException(403, "Создание сделки из доски юрлица недоступно")
    await _require_confirmed_repeat_organization(session, deal_id, scope.organization_id)
    response.headers["Cache-Control"] = "private, no-store"
    return scope


@router.post("/deals/{deal_id}/repeat-order", response_model=DealRead, status_code=201)
async def create_repeat_order(
    deal_id: int,
    scope: DealBoardCreationScope,
    session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Start a new sale and retain the chosen order for the catalog picker."""
    await visible_deal_or_404(session, deal_id, access)
    if not await _repeat_order_source_available(session):
        raise HTTPException(503, "Создание повторных сделок пока недоступно")
    document = {"repeat_source_deal_id": deal_id, "board_scope": scope.model_dump(mode="json")}
    try:
        access, intake, replay = await _prepare_board_deal_intake(
            session, core, user, scope, document, source_id=deal_id,
        )
        source = await visible_deal_or_404(session, deal_id, access)
        await session.refresh(source)
        await _require_confirmed_repeat_organization(session, source.id, scope.organization_id)
        if replay is not None:
            return replay
        if source.crm_client_id is None or source.owner_id is None:
            raise HTTPException(422, "В исходной сделке нужен клиент CRM и ответственный")
        if await session.scalar(select(DealItem.id).where(DealItem.deal_id == source.id).limit(1)) is None:
            raise HTTPException(422, "В исходной сделке нет товаров для повтора")
        owner_id, owner_name = await resolve_owner_assignment(session, access, source.owner_id, repair=True)
        client = await crm_clients.visible_client(session, source.crm_client_id, access, lock=True)
        if client.owner_id != owner_id:
            raise HTTPException(422, "Ответственный в исходной сделке и карточке клиента различается")
        if source.crm_contact_id is not None:
            contacts = crm_contacts.CrmClientContact
            if await session.scalar(select(contacts.id).where(
                contacts.id == source.crm_contact_id, contacts.crm_client_id == client.id,
            ).with_for_update(read=True)) is None:
                raise HTTPException(422, "Проверьте контакт в исходной сделке")
        data = DealCreate(
            number=f"CRM-RPT-{scope.request_key.hex}", title=source.title, counterparty=client.name,
            counterparty_id=client.counterparty_id, branch_id=source.branch_id, crm_client_id=client.id,
            owner_id=owner_id, owner=owner_name or source.owner, priority=source.priority,
            funnel="repeat_clients", stage="rp_request",
        )
        if source.branch_id is not None:
            party = data.model_dump()
            await prepare_party_change(session, party)
            data = DealCreate.model_validate(party)
        await lock_stage_catalog(session)
        if not any(row["id"] == data.stage and row["kind"] == "normal" for row in (
            await _board_stages(session, data.funnel, organization_id=scope.organization_id)
        )):
            raise HTTPException(409, "Начальная стадия повторных продаж недоступна")
        deal = await DealRepository(session).create(data, stage_actor=user.username)
        deal.crm_contact_id = source.crm_contact_id
        intake.deal_id = deal.id
        intake.initial_owner_id = owner_id
        session.add(intake)
        await session.flush()
        session.add(CrmRepeatOrderSource(deal_id=deal.id, source_deal_id=source.id))
        await _inherit_repeat_document_identity(session, source, deal, scope.organization_id, access, user.username)
        core.event_bus.emit(session, "sales.deal.created", {"number": deal.number, "title": deal.title})
        await session.commit()
        return deal
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Не удалось сохранить связь с исходной сделкой. Проверьте карточку.") from exc


@router.post("/deals/{deal_id}/request-approval", response_model=ApprovalOut, status_code=201)
async def request_approval(
    deal_id: int,
    payload: ApprovalRequest,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
):
    """Отправить сделку на согласование (например, договор → юристу)."""
    deal = await visible_deal_or_404(session, deal_id, access)
    approval = await core.services.approvals.request(
        session,
        payload.kind,
        f"deal:{deal_id}",
        f"{deal.number} — {deal.counterparty}",
        payload.requested_by,
    )
    await session.commit()
    return approval


def _picker_category_path(
    category: NomenclatureCategory | None, categories: dict[int, NomenclatureCategory],
) -> list[dict]:
    path = []
    visited: set[int] = set()
    while category is not None and category.is_active:
        if category.id in visited or len(path) == 32:
            return path[:1]
        visited.add(category.id)
        path.append({"id": category.id, "name": category.name})
        category = categories.get(category.parent_id) if category.parent_id is not None else None
    return path[::-1]


@router.get("/skus", response_model=list[SkuOut], response_model_exclude_unset=True)
async def list_skus(
    for_picker: bool = False,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Справочник номенклатуры (для подбора позиций в сделку, sales-12).

    ``for_picker=1`` — без seed-позиций «(демо)»/«(тест)» (подбор в сделке/звонке).
    """
    stmt = select(Sku).order_by(Sku.code)
    if for_picker:
        stmt = stmt.where(
            Sku.is_active.is_(True),
            ~Sku.title.like("%(демо)%"),
            ~Sku.title.like("%(тест)%"),
        )
    skus = (await session.execute(stmt)).scalars().all()
    categories = {
        cat.id: cat for cat in (await session.execute(select(NomenclatureCategory))).scalars()
    }
    paths: dict[int, list[dict]] = {}
    result = []
    for sku in skus:
        category = categories.get(sku.category_id)
        if for_picker and category is not None and not category.is_active:
            continue
        path = {}
        if for_picker:
            if category is not None and category.id not in paths:
                paths[category.id] = _picker_category_path(category, categories)
            path = {"category_path": paths[category.id] if category is not None else []}
        result.append(SkuOut(
            id=sku.id, code=sku.code, title=sku.title, unit=sku.unit,
            category_id=sku.category_id,
            category_name=category.name if category is not None and category.is_active else None,
            voltage_v=_picker_measure(sku, categories, "voltage_v", "voltage"),
            capacity_ah=_picker_measure(sku, categories, "capacity_ah", "capacity"),
            **path,
        ))
    return result


class _PickerWarehouse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: StrictInt = Field(gt=0, le=2147483647)
    name: str = Field(min_length=1, max_length=255)
    title: str = Field(min_length=1, max_length=255)


class _WarehouseCursor(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: StrictStr = Field(min_length=1, max_length=255)
    id: StrictInt = Field(gt=0, le=2147483647)


class _CatalogAvailabilityIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_organization_id: StrictInt = Field(gt=0, le=2147483647)
    expected_organization_revision: StrictInt | None = Field(default=None, gt=0)
    sku_ids: list[StrictInt] = Field(default_factory=list, max_length=100)
    warehouse: _PickerWarehouse | None = None
    warehouse_query: str = Field(default="", max_length=100)
    include_origin_choices: StrictBool = False
    include_origin_metadata: StrictBool = False
    origin_metadata_version: StrictInt = Field(default=1, ge=1, le=2)
    warehouse_cursor: _WarehouseCursor | None = None

    @model_validator(mode="after")
    def unique_positive_skus(self):
        if any(sku_id <= 0 or sku_id > 2147483647 for sku_id in self.sku_ids) or len(set(self.sku_ids)) != len(self.sku_ids):
            raise ValueError("sku_ids must be unique positive IDs")
        if self.include_origin_metadata and not self.include_origin_choices:
            raise ValueError("include_origin_metadata requires include_origin_choices")
        if self.origin_metadata_version == 2 and not self.include_origin_metadata:
            raise ValueError("origin metadata version 2 requires origin metadata")
        return self


@router.post("/catalog-availability", name="catalog_availability")
async def catalog_availability(
    payload: _CatalogAvailabilityIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Read a verified warehouse's physical availability without reserving stock."""
    root_transaction = session.sync_session.get_transaction()
    nested_transaction = session.sync_session.get_nested_transaction()
    if (
        not session.is_active
        or (root_transaction is not None and not root_transaction.is_active)
        or (nested_transaction is not None and not nested_transaction.is_active)
        or session.new
        or session.dirty
        or session.deleted
    ):
        raise HTTPException(
            status_code=409,
            detail="Складскую доступность можно читать только в чистой сессии",
        )
    try:
        accounting = core.services.accounting
        reservations = core.services.wms_reservations
        if accounting is None or reservations is None:
            raise HTTPException(status_code=503, detail="Складская доступность недоступна")
        explicit = "seller_unp" in core.config.model_fields_set
        context = await current_instance(
            session, user, accounting, core.config.seller_unp if explicit else None,
        )
        organization = context["organization"]
        revision = context.get("revision")
        if (organization["id"] != payload.expected_organization_id
                or revision != payload.expected_organization_revision):
            raise HTTPException(status_code=409, detail="Организация изменилась. Обновите подбор")
        warehouse_scope = await reservations.resolve_warehouse_access_scope(
            session, organization["id"], user,
        )
        if warehouse_scope is None:
            raise HTTPException(status_code=403, detail="Складской доступ требует активной записи сотрудника")
        try:
            effective_user = (
                await resolve_effective_oidc_user(user, session)
                if get_settings().auth_mode == "oidc"
                else await resolve_effective_dev_user(user, session)
            )
        except EffectiveIdentityLookupError as exc:
            raise HTTPException(status_code=403, detail="Доступ к подбору изменился. Войдите снова.") from exc
        original_actor = user.keycloak_user_id or user.username
        effective_actor = effective_user.keycloak_user_id or effective_user.username
        if (
            effective_actor != original_actor
            or effective_user.local_status not in {None, "active"}
            or not has_permission(core, effective_user, "sales.deal.read")
        ):
            raise HTTPException(status_code=403, detail="Недостаточно прав: sales.deal.read")
        locked_context = await current_instance(
            session, effective_user, accounting, core.config.seller_unp if explicit else None,
        )
        if locked_context != context:
            raise HTTPException(status_code=409, detail="Организация изменилась. Обновите подбор")
        if (payload.include_origin_choices or payload.include_origin_metadata) and (
                len(payload.sku_ids) != 1 or payload.warehouse is None):
            raise HTTPException(422, detail="Для выбора источника укажите один товар и конкретный склад")
        cursor_requested = "warehouse_cursor" in payload.model_fields_set
        if cursor_requested:
            cursor = (None if payload.warehouse_cursor is None else
                      (payload.warehouse_cursor.name, payload.warehouse_cursor.id))
            warehouses = await accounting.source_warehouse_options(
                session, organization["id"], effective_user, payload.warehouse_query,
                cursor=cursor, scope=warehouse_scope,
            )
        else:
            warehouses = await accounting.source_warehouse_options(
                session, organization["id"], effective_user, payload.warehouse_query,
                scope=warehouse_scope,
            )
        selected = None
        availability = None
        origin_choices = None
        origin_metadata = None
        if payload.warehouse is not None:
            warehouse = payload.warehouse
            selected_scope = await reservations.restrict_warehouse_access_scope(
                session,
                warehouse_scope,
                [warehouse.id],
                "select" if payload.include_origin_choices or payload.include_origin_metadata else "read",
            )
            if selected_scope.warehouse_ids != (warehouse.id,):
                raise HTTPException(status_code=403, detail="Нет доступа к выбранному складу")
            verified = await accounting.verify_warehouse_snapshot(session, organization["id"], {
                "warehouse_id": warehouse.id,
                "warehouse": warehouse.name,
                "warehouse_title": warehouse.title,
            })
            if selected_scope.warehouse_ids != (verified.id,):
                raise HTTPException(status_code=409, detail="Выбранный склад изменился. Обновите подбор")
            selected = {"id": verified.id, "name": verified.name, "title": verified.title}
            sku_rows = (await session.execute(select(Sku.id, Sku.code).where(
                Sku.id.in_(payload.sku_ids), Sku.is_active.is_(True),
            ))).all() if payload.sku_ids else []
            if {sku_id for sku_id, _ in sku_rows} != set(payload.sku_ids):
                raise HTTPException(status_code=409, detail="Состав каталога изменился. Обновите подбор")
            by_code = {code: sku_id for sku_id, code in sku_rows}
            if payload.include_origin_choices:
                sku_id = payload.sku_ids[0]
                sku_code = next(code for code, found_id in by_code.items() if found_id == sku_id)
                if payload.include_origin_metadata:
                    version_options = {"metadata_version": 2} if payload.origin_metadata_version == 2 else {}
                    projection = await reservations.catalog_origin_choices(
                        session, organization["id"], verified.id, verified.name, sku_id, sku_code,
                        include_origin_metadata=True, selected_scope=selected_scope, **version_options,
                    )
                    if (not isinstance(projection, dict)
                            or set(projection) != {"origin_choices", "origin_metadata"}
                            or not isinstance(projection["origin_choices"], dict)
                            or not isinstance(projection["origin_metadata"], dict)):
                        raise HTTPException(status_code=409, detail="Метаданные источника требуют сверки")
                    origin_choices = projection["origin_choices"]
                    origin_metadata = projection["origin_metadata"]
                    if (set(origin_metadata) != {"schema_version", "origin_choices_digest", "rows"}
                            or type(origin_metadata.get("schema_version")) is not int
                            or origin_metadata.get("schema_version") != payload.origin_metadata_version
                            or not isinstance(origin_choices.get("digest"), str)
                            or not origin_choices["digest"]
                            or origin_metadata.get("origin_choices_digest") != origin_choices.get("digest")
                            or not isinstance(origin_metadata.get("rows"), list)):
                        raise HTTPException(status_code=409, detail="Метаданные источника требуют сверки")
                else:
                    origin_choices = await reservations.catalog_origin_choices(
                        session, organization["id"], verified.id, verified.name, sku_id, sku_code,
                        selected_scope=selected_scope,
                    )
            if by_code:
                raw = await reservations.invoice_availability(
                    session,
                    organization["id"],
                    list(by_code),
                    warehouse_scope=selected_scope,
                )
                rows = [{"sku_id": by_code[row["sku_code"]], **row} for row in raw["rows"]
                        if row["warehouse"] == verified.name and row["sku_code"] in by_code]
                basis = {verified.name: raw["basis_by_warehouse"][verified.name]} if verified.name in raw["basis_by_warehouse"] else {}
            else:
                rows, basis = [], {}
            availability = {"organization_id": organization["id"], "source": "wms_physical",
                            "rows": rows, "basis_by_warehouse": basis}
        final_context = await current_instance(
            session, effective_user, accounting, core.config.seller_unp if explicit else None,
        )
        if final_context != context:
            raise HTTPException(status_code=409, detail="Организация изменилась. Обновите подбор")
        warehouse_response = {"items": warehouses["items"], "truncated": warehouses["truncated"]}
        if cursor_requested:
            warehouse_response["next_cursor"] = warehouses["next_cursor"]
        response = {"organization": {**organization, "revision": revision},
                    "warehouses": warehouse_response,
                    "selected_warehouse": selected, "availability": availability}
        if origin_choices is not None:
            response["origin_choices"] = origin_choices
        if origin_metadata is not None:
            response["origin_metadata"] = origin_metadata
        return JSONResponse(response, headers={"Cache-Control": "private, no-store"})
    finally:
        await session.rollback()


def _picker_measure(sku: Sku, categories: dict[int, NomenclatureCategory],
                    key: str, legacy_key: str) -> float | None:
    """Resolve explicit/legacy SKU attributes, then active ancestors; invalid means unknown."""
    def own(attrs: object) -> tuple[object, bool, bool]:
        if not isinstance(attrs, dict):
            return None, False, False
        for name, legacy in ((key, False), (legacy_key, True)):
            if attrs.get(name) not in (None, ""):
                return attrs[name], legacy, True
        return None, False, False

    value, legacy, found = own(sku.attributes)
    category_id = sku.category_id
    visited: set[int] = set()
    while not found and category_id is not None and category_id not in visited and len(visited) < 32:
        visited.add(category_id)
        category = categories.get(category_id)
        if category is None:
            break
        if category.is_active:
            value, legacy, found = own(category.attributes)
        category_id = category.parent_id
    if not found or isinstance(value, bool):
        return None
    # JSON numeric values may stringify in exponent notation (e.g. 1e-05).
    # Treat only canonical numeric attributes this way; legacy text remains strict.
    if not legacy and isinstance(value, (int, float, Decimal)):
        try:
            number = Decimal(str(value))
            parsed = float(number)
            return parsed if number.is_finite() and math.isfinite(parsed) and parsed > 0 else None
        except (InvalidOperation, ValueError, OverflowError):
            return None
    raw = str(value).strip().replace(",", ".")
    pattern = (r"([+]?(?:\d+(?:\.\d*)?|\.\d+))\s*(?:V|В)?" if key == "voltage_v"
               else r"([+]?(?:\d+(?:\.\d*)?|\.\d+))\s*(?:(mAh|мАч|Ah|Ач))?" if not legacy
               else r"([+]?(?:\d+(?:\.\d*)?|\.\d+))\s*(mAh|мАч|Ah|Ач)")
    match = re.fullmatch(pattern, raw, flags=re.IGNORECASE)
    if match is None:
        return None
    try:
        number = Decimal(match.group(1))
        if key == "capacity_ah" and match.lastindex == 2 and match.group(2).lower() in ("mah", "мач"):
            number /= 1000
        if not number.is_finite() or number <= 0:
            return None
        parsed = float(number)
        return parsed if math.isfinite(parsed) and parsed > 0 else None
    except (InvalidOperation, ValueError, OverflowError):
        return None


async def list_deal_items(
    deal_id: int,
    request: Request,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Позиции номенклатуры сделки (с данными SKU и ценами клиенту)."""
    deal = await visible_deal_or_none(session, deal_id, access)
    if deal is None:
        if access.own_only:
            raise HTTPException(status_code=404, detail="Сделка не найдена")
        # Preserve the established read-only collection contract for a
        # non-existent deal while keeping own-scope foreign rows invisible.
        return []
    counterparty = deal.counterparty
    rows = (
        await session.execute(
            select(DealItem).where(DealItem.deal_id == deal_id).order_by(DealItem.id)
        )
    ).scalars().all()
    origin_facts = await _origin_read_facts(session, rows)
    if origin_facts is not None:
        _, employee_id, _, locked_deals = await _lock_origin_read_context(
            session, request, user, [deal_id], origin_facts,
        )
        if deal_id not in locked_deals:
            raise HTTPException(409, "Сделка изменилась; требуется повторная сверка")
        rows = (await session.scalars(
            select(DealItem).where(DealItem.deal_id == deal_id).order_by(DealItem.id)
            .with_for_update(read=True, of=DealItem)
            .execution_options(populate_existing=True)
        )).all()
        await _require_same_origin_read_facts(session, origin_facts, rows)
        await _require_origin_read_warehouses(session, employee_id, origin_facts)
        deal = locked_deals[deal_id]
        counterparty = deal.counterparty
    catalog_prices = await _saved_catalog_price_map(session, rows)
    return [await _build_item_out(session, r, counterparty, catalog_prices.get(r.id)) for r in rows]


router.add_api_route(
    "/deals/{deal_id}/items", list_deal_items, methods=["GET"],
    response_model=list[DealItemOut], route_class_override=OriginHistoryNoStoreRoute,
)


def _repeat_version(request: Request) -> bool:
    versions = request.query_params.getlist("repeat_context_version")
    if not versions:
        return False
    if versions != ["1"]:
        raise HTTPException(422, "repeat_context_version must be 1")
    return True


def _repeat_catalog_query(request: Request) -> DealItemCatalogContext:
    values = {}
    for query, field in (("expected_organization_id", "organization_id"),
                         ("expected_installation_revision", "installation_revision")):
        raw = request.query_params.getlist(query)
        if len(raw) != 1:
            raise HTTPException(422, f"Exactly one {query} is required")
        values[field] = _ascii_integer(raw[0], query)
    return DealItemCatalogContext(**values)


def _repeat_identity(deal: Deal) -> RepeatDealIdentity:
    return RepeatDealIdentity(**{name: getattr(deal, name) for name in RepeatDealIdentity.model_fields})


def _repeat_source_item(item: DealItem, sku: Sku) -> RepeatSourceItem:
    if not sku_master.has_explicit_unit(sku.unit):
        raise HTTPException(409, "Единица исходного SKU не подтверждена")
    try:
        return RepeatSourceItem(id=item.id, deal_id=item.deal_id, sku_id=item.sku_id,
                                code=sku.code, unit=sku.unit, qty=format(item.qty, ".2f"))
    except ValidationError as exc:
        raise HTTPException(409, "Исходная позиция требует сверки") from exc


def _repeat_prior_statement(deal: Deal, access: DealAccess, source_id=None):
    stmt = (select(DealItem.deal_id).join(Deal, Deal.id == DealItem.deal_id)
            .where(Deal.id < deal.id, Deal.branch_id == deal.branch_id)
            .order_by(Deal.created_at.desc(), Deal.id.desc()).limit(1))
    if deal.crm_client_id is not None:
        stmt = stmt.where(Deal.crm_client_id == deal.crm_client_id)
    else:
        stmt = stmt.where(Deal.crm_client_id.is_(None), Deal.counterparty_id == deal.counterparty_id)
    if source_id is not None:
        stmt = stmt.where(Deal.id == source_id)
    return scope_deals(stmt, access)


async def _repeat_ownership_organizations(session, deal_ids) -> set[int]:
    return set((await session.scalars(select(DealOwnership.organization_id).where(
        DealOwnership.deal_id.in_(deal_ids),
    ))).all())


async def _lock_repeat_read_context(session, core, claimed_user, expected, deal_ids, organization_ids,
                                    *, live_ownership=True, require_employee=False):
    """GET order: SHARE organizations/grants -> installation -> all Deals -> actor."""
    from modules.accounting.models import AccessGrant, Organization
    from modules.accounting.routes import subject
    from modules.sales.access import get_deal_access_for_user
    from modules.sales.catalog_price_access import (
        CatalogPriceAuthorizationError,
        _current_sales_identity,
    )

    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Повтор требует чистого контекста чтения")
    if core.services.accounting is None:
        raise HTTPException(503, "Контекст организации недоступен")
    actor = subject(claimed_user)
    books = set(organization_ids) | {expected.organization_id}
    if not await _repeat_books_visible(session, claimed_user, books):
        raise HTTPException(403, "Нет доступа к организации повторного заказа")
    for organization_id in sorted(books):
        book = await session.scalar(select(Organization).where(Organization.id == organization_id)
                                    .with_for_update(read=True).execution_options(populate_existing=True))
        grant = await session.scalar(select(AccessGrant).where(
            AccessGrant.organization_id == organization_id, AccessGrant.subject == actor,
        ).with_for_update(read=True).execution_options(populate_existing=True))
        if book is None or grant is None or grant.role not in {"reader", "accountant", "chief"}:
            raise HTTPException(403, "Нет доступа к организации повторного заказа")
    installation = await session.scalar(select(PlatformInstallation).where(PlatformInstallation.id == 1)
                                        .with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != expected.organization_id
            or installation.revision != expected.installation_revision):
        raise HTTPException(409, "Организация изменилась. Перечитайте повторный заказ")
    rows = (await session.scalars(select(Deal).where(Deal.id.in_(sorted(set(deal_ids))))
                                 .order_by(Deal.id).with_for_update(read=True, of=Deal)
                                 .execution_options(populate_existing=True))).all()
    deals = {row.id: row for row in rows}
    if set(deals) != set(deal_ids):
        raise HTTPException(409, "Сделка повторного заказа изменилась")
    try:
        persisted, effective = await _current_sales_identity(
            session, claimed_user, auth_mode=get_settings().auth_mode, user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Требуется действующая учётная запись") from exc
    if not has_permission(core, effective, "sales.deal.read") or subject(effective) != actor:
        raise HTTPException(403, "Недостаточно прав: sales.deal.read")
    access = await get_deal_access_for_user(session, effective)
    if access.own_only and any(row.owner_id != access.employee_id for row in rows):
        raise HTTPException(404, "Сделка не найдена")
    if require_employee:
        from modules.hr.models import Employee
        employee = await session.scalar(select(Employee).where(Employee.id == persisted.employee_id)
                                        .with_for_update(read=True).execution_options(populate_existing=True))
        if employee is None or employee.status != "active":
            raise HTTPException(403, "Доступ к источнику запрещён")
    if live_ownership:
        for deal_id in sorted(deals):
            await _check_catalog_deal_owner(session, deal_id, expected.organization_id)
    current = await current_instance(session, effective, core.services.accounting, None)
    if (current["organization"]["id"] != expected.organization_id
            or current["organization"]["unp"] != installation.organization_unp
            or current.get("revision") != expected.installation_revision):
        raise HTTPException(409, "Организация изменилась. Перечитайте повторный заказ")
    return effective, persisted.employee_id, access, deals


async def _repeat_catalog_envelope(session, request, user, access, deal_id):
    expected = _repeat_catalog_query(request)
    initial = await visible_deal_or_404(session, deal_id, access)
    chosen_source = await _repeat_order_source_id(session, deal_id)
    candidate = (await session.scalar(_repeat_prior_statement(initial, access, chosen_source))
                 if initial.crm_client_id is not None or initial.counterparty_id is not None else None)
    if chosen_source is not None and candidate is None:
        raise HTTPException(409, "Исходный заказ больше недоступен для повтора")
    deal_ids = {deal_id} | ({candidate} if candidate is not None else set())
    organizations = await _repeat_ownership_organizations(session, deal_ids)
    initial_items = (await session.scalars(select(DealItem).where(DealItem.deal_id == candidate)
                                          .execution_options(populate_existing=True))).all() if candidate is not None else []
    origin_hint = await _origin_read_facts(session, initial_items)
    if origin_hint is not None:
        organizations.update(origin_hint["organization_ids"])
    _, employee_id, current_access, deals = await _lock_repeat_read_context(
        session, request.app.state.core, user, expected, deal_ids, organizations,
        require_employee=origin_hint is not None,
    )
    target = deals[deal_id]
    source = deals.get(candidate)
    items = []
    if source is not None:
        if chosen_source is not None:
            await _require_confirmed_repeat_organization(session, source.id, expected.organization_id)
        source_items = (await session.scalars(select(DealItem).where(DealItem.deal_id == source.id)
                                             .order_by(DealItem.id).with_for_update(read=True, of=DealItem)
                                             .execution_options(populate_existing=True))).all()
        sku_ids = sorted({item.sku_id for item in source_items})
        skus = {sku.id: sku for sku in (await session.scalars(select(Sku).where(Sku.id.in_(sku_ids))
                    .order_by(Sku.id).with_for_update(read=True).execution_options(populate_existing=True))).all()}
        if set(skus) != set(sku_ids):
            raise HTTPException(409, "Исходный SKU изменился")
        if origin_hint is not None:
            await _require_same_origin_read_facts(session, origin_hint, source_items)
            await _require_origin_read_warehouses(session, employee_id, origin_hint)
        elif await _origin_read_facts(session, source_items) is not None:
            raise HTTPException(409, "Сохранённый источник изменился; повторите чтение")
        items = [_repeat_source_item(item, skus[item.sku_id]) for item in source_items]
    # The first lookup is only a candidate. Re-evaluate after every row lock and fresh ACL.
    current_candidate = (await session.scalar(_repeat_prior_statement(target, current_access, chosen_source))
                         if target.crm_client_id is not None or target.counterparty_id is not None else None)
    if current_candidate != candidate or (source is not None and not items):
        raise HTTPException(409, "Предыдущий заказ изменился. Повторите чтение")
    result = RepeatCatalogContextOut(catalog_context=expected, target=_repeat_identity(target),
                                    source=_repeat_identity(source) if source else None,
                                    items=items, empty=source is None)
    return JSONResponse(content=result.model_dump(mode="json"), headers={"Cache-Control": "private, no-store"})


async def get_deal_item_request(
    deal_id: int,
    request_key: UUID,
    request: Request,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Return an immutable historical add result; 404 is not evidence to use a new key."""
    from modules.sales.access import get_deal_access_for_user
    from modules.sales.models import DealItemRequest

    access = await get_deal_access_for_user(session, user)
    repeat_version = _repeat_version(request)
    receipt = await session.scalar(scope_deals(
        select(DealItemRequest).join(Deal, Deal.id == DealItemRequest.deal_id).where(
            Deal.id == deal_id,
            DealItemRequest.deal_id == deal_id,
            DealItemRequest.request_key == str(request_key),
        ).execution_options(populate_existing=True),
        access,
    ))
    headers = {"Cache-Control": "private, no-store"}
    if receipt is None:
        return JSONResponse(
            status_code=404, content={"detail": "Item request receipt not found"}, headers=headers,
        )
    original_json = deepcopy(receipt.result)
    original_result = _historical_item_result(original_json)
    if original_result is None:
        return JSONResponse(
            status_code=409, content={"detail": "Item request receipt requires reconciliation"},
            headers=headers,
        )
    origin_facts = _historical_origin_read_facts(original_result)
    if repeat_version:
        expected = _repeat_catalog_query(request)
        organizations = set()
        if origin_facts is not None:
            organizations.update(origin_facts["organization_ids"])
        if original_result.catalog_price is not None:
            organizations.add(original_result.catalog_price.organization_id)
        _, employee_id, access, _locked = await _lock_repeat_read_context(
            session, request.app.state.core, user, expected, [deal_id], organizations,
            live_ownership=False, require_employee=origin_facts is not None,
        )
        receipt = await session.scalar(select(DealItemRequest).where(
            DealItemRequest.request_key == str(request_key), DealItemRequest.deal_id == deal_id,
        ).with_for_update(read=True).execution_options(populate_existing=True))
        if receipt is None or deepcopy(receipt.result) != original_json:
            raise HTTPException(409, "Сохранённый результат изменился; требуется повторная сверка")
        if origin_facts is not None:
            await _require_origin_read_warehouses(session, employee_id, origin_facts)
    elif origin_facts is not None:
        _, employee_id, access, locked_deals = await _lock_origin_read_context(
            session, request, user, [deal_id], origin_facts,
        )
        if deal_id not in locked_deals:
            raise HTTPException(409, "Сделка изменилась; требуется повторная сверка")
        receipt = await session.scalar(scope_deals(
            select(DealItemRequest).join(Deal, Deal.id == DealItemRequest.deal_id).where(
                Deal.id == deal_id,
                DealItemRequest.deal_id == deal_id,
                DealItemRequest.request_key == str(request_key),
            )
            .with_for_update(read=True, of=DealItemRequest)
            .execution_options(populate_existing=True),
            access,
        ))
        if receipt is None or deepcopy(receipt.result) != original_json:
            raise HTTPException(409, "Сохранённый результат изменился; требуется повторная сверка")
        original_result = _historical_item_result(receipt.result)
        if original_result is None or _historical_origin_read_facts(original_result) != origin_facts:
            raise HTTPException(409, "Сохранённый результат изменился; требуется повторная сверка")
        await _require_origin_read_warehouses(session, employee_id, origin_facts)
    receipt_type = DealItemRepeatRequestReceiptOut if repeat_version else DealItemRequestReceiptOut
    if repeat_version and (not isinstance(receipt.request_hash, str)
                           or re.fullmatch(r"[0-9a-f]{64}", receipt.request_hash) is None):
        raise HTTPException(409, "Item request receipt requires reconciliation")
    envelope = receipt_type(
        deal_id=deal_id,
        request_key=request_key,
        status="recorded",
        result_kind="historical_original",
        original_result=original_result,
        **({"request_hash": receipt.request_hash} if repeat_version else {}),
    )
    return JSONResponse(content=envelope.model_dump(mode="json"), headers=headers)


router.add_api_route(
    "/deals/{deal_id}/item-requests/{request_key}", get_deal_item_request,
    methods=["GET"], response_model=DealItemRequestReceiptOut,
    name="get_deal_item_request", route_class_override=OriginHistoryNoStoreRoute,
)


async def repeat_last_order(
    deal_id: int,
    request: Request,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Позиции из последней ПРЕДЫДУЩЕЙ сделки того же контрагента (повтор заказа).

    «Предыдущая» = созданная раньше текущей (``Deal.id < deal_id`` — id монотонен по
    вставке, null-безопасен), у которой есть позиции. Параллельная более новая сделка
    (id больше) в повтор не попадёт. Пусто, если сделки нет или прошлых заказов нет.
    """
    if _repeat_version(request):
        try:
            return await _repeat_catalog_envelope(session, request, user, access, deal_id)
        except BaseException:
            await session.rollback()
            raise
    deal = await visible_deal_or_404(session, deal_id, access)
    relation_facts = (
        deal.branch_id, deal.crm_client_id, deal.counterparty_id,
        deal.counterparty, deal.owner_id,
    )
    # Одним запросом: последний (по дате, tie-break по id) предыдущий заказ С позициями —
    # join к DealItem отсекает пустые сделки, limit 1 берёт самый свежий (без N+1-скана).
    if deal.counterparty_id is None and deal.crm_client_id is None:
        return []
    chosen_source = await _repeat_order_source_id(session, deal_id)
    prior_id = await session.scalar(_repeat_prior_statement(deal, access, chosen_source))
    if prior_id is None:
        return []
    if chosen_source is not None:
        organization_id = await card_intake_organization(session, deal_id)
        if organization_id is None or not await _repeat_books_visible(session, user, {organization_id}):
            raise HTTPException(403, "Нет доступа к организации повторного заказа")
        await _require_confirmed_repeat_organization(session, prior_id, organization_id)
    rows = (
        await session.execute(
            select(DealItem).where(DealItem.deal_id == prior_id).order_by(DealItem.id)
        )
    ).scalars().all()
    origin_facts = await _origin_read_facts(session, rows)
    if origin_facts is not None:
        _, employee_id, access, locked_deals = await _lock_origin_read_context(
            session, request, user, [deal_id, prior_id], origin_facts,
        )
        if deal_id not in locked_deals or prior_id not in locked_deals:
            raise HTTPException(409, "Сделки изменились; требуется повторная сверка")
        deal = locked_deals[deal_id]
        if relation_facts != (
            deal.branch_id, deal.crm_client_id, deal.counterparty_id,
            deal.counterparty, deal.owner_id,
        ):
            raise HTTPException(409, "Связь повторного заказа изменилась; требуется сверка")
        current_prior_id = await session.scalar(_repeat_prior_statement(deal, access, chosen_source))
        if current_prior_id != prior_id:
            raise HTTPException(409, "Предыдущая сделка изменилась; требуется сверка")
        rows = (await session.scalars(
            select(DealItem).where(DealItem.deal_id == prior_id).order_by(DealItem.id)
            .with_for_update(read=True, of=DealItem)
            .execution_options(populate_existing=True)
        )).all()
        await _require_same_origin_read_facts(session, origin_facts, rows)
        await _require_origin_read_warehouses(session, employee_id, origin_facts)
    catalog_prices = await _saved_catalog_price_map(session, rows)
    return [await _build_item_out(session, r, deal.counterparty, catalog_prices.get(r.id)) for r in rows]


router.add_api_route(
    "/deals/{deal_id}/repeat-last-order", repeat_last_order, methods=["GET"],
    response_model=list[DealItemOut], route_class_override=OriginHistoryNoStoreRoute,
)


async def _verify_catalog_context(
    session: AsyncSession, core: Core, user: CurrentUser, expected: DealItemCatalogContext,
) -> None:
    accounting = core.services.accounting
    if accounting is None:
        raise HTTPException(503, "Контекст организации недоступен")
    await accounting.source_member(session, expected.organization_id, user)
    installation = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != expected.organization_id
            or installation.revision != expected.installation_revision):
        raise HTTPException(409, "Организация изменилась. Обновите контекст и повторите добавление")
    explicit = "seller_unp" in core.config.model_fields_set
    current = await current_instance(
        session, user, accounting, core.config.seller_unp if explicit else None,
    )
    current_org = current["organization"]
    if (current_org["id"] != expected.organization_id
            or current_org["unp"] != installation.organization_unp
            or current.get("revision") != expected.installation_revision):
        raise HTTPException(409, "Организация изменилась. Обновите контекст и повторите добавление")


def _receipt_facts(row) -> dict | None:
    if row is None:
        return None
    return {
        "request_key": row.request_key,
        "deal_id": row.deal_id,
        "request_hash": row.request_hash,
        "result": deepcopy(row.result),
        "actor": row.actor,
        "created_at": row.created_at,
    }


def _receipt_origin_selection(result: object):
    """Decode only a stored, integrity-checked origin snapshot from a receipt result."""
    if not isinstance(result, dict):
        raise HTTPException(409, "Исторический результат требует сверки")
    if "origin_selection" not in result:
        return None
    raw_origin = result["origin_selection"]
    if raw_origin is None:
        raise HTTPException(409, "Исторический источник требует сверки")
    if not isinstance(raw_origin, dict):
        raise HTTPException(409, "Исторический источник требует сверки")
    historical = _historical_item_result(result)
    if historical is None or historical.origin_selection is None:
        raise HTTPException(409, "Исторический источник требует сверки")
    return historical.origin_selection


def _origin_organization_ids(origin) -> tuple[int, ...]:
    if origin is None:
        return ()
    return (origin.snapshot.organization_id,)


def _require_origin_organizations_locked(origin, organization_ids) -> None:
    if origin is None:
        return
    if not set(_origin_organization_ids(origin)).issubset(set(organization_ids)):
        raise HTTPException(409, "Сохранённый источник изменился; повторите команду")


def _origin_warehouse_pairs(origin) -> tuple[tuple[int, int], ...]:
    if origin is None:
        return ()
    organization_id = origin.snapshot.organization_id
    return tuple(sorted({
        (organization_id, group.warehouse_id)
        for group in origin.snapshot.warehouses
    }))


async def _prelock_item_origin(
    session: AsyncSession, item_id: int, deal_id: int | None = None,
    access: DealAccess | None = None,
):
    stmt = select(DealItem).join(Deal, Deal.id == DealItem.deal_id).where(DealItem.id == item_id)
    if deal_id is not None:
        stmt = stmt.where(DealItem.deal_id == deal_id)
    if access is not None:
        stmt = scope_deals(stmt, access)
    item = await session.scalar(stmt.execution_options(populate_existing=True))
    if item is None:
        return None, None
    facts = await _origin_read_facts(session, [item])
    return item, facts


async def _require_same_live_origin_facts(
    session: AsyncSession, expected: dict | None, item: DealItem,
) -> None:
    actual = await _origin_read_facts(session, [item])
    if expected is None:
        if actual is not None:
            raise HTTPException(409, "Сохранённый выбор источника изменился; повторите команду")
        return
    if actual is None or actual["items"] != expected["items"]:
        raise HTTPException(409, "Сохранённый выбор источника изменился; повторите команду")


async def _authorize_origin_command(
    session: AsyncSession,
    core: Core,
    user: CurrentUser,
    initial_access: DealAccess,
    deal_id: int,
    organization_ids,
    *,
    catalog_context: DealItemCatalogContext | None = None,
):
    """Use the command lock order: organizations, context, Deal UPDATE, fresh actor."""
    await lock_origin_command_organizations(
        session, core.services.accounting, user, organization_ids,
    )
    if catalog_context is not None:
        # The organization membership row is already held (including all historical
        # organizations) so this current-installation gate cannot invert lock order.
        await _verify_catalog_context(session, core, user, catalog_context)
    await visible_deal_or_404(session, deal_id, initial_access)
    await originals.lock_deal(session, deal_id)
    effective_user, employee_id, access, deals = await authorize_origin_command_actor(
        session, core, user, [deal_id],
    )
    return effective_user, employee_id, access, deals[deal_id]


async def _refresh_origin_command_actor(
    session: AsyncSession, core: Core, user: CurrentUser, deal_id: int,
    expected_employee_id: int, *, organization_id: int | None = None,
):
    """Recheck the locked actor/object after an authorization or warehouse wait."""
    effective_user, employee_id, access, deals = await authorize_origin_command_actor(
        session, core, user, [deal_id],
    )
    if employee_id != expected_employee_id:
        raise HTTPException(403, "Сотрудник изменился; повторите команду")
    if organization_id is not None:
        await _check_catalog_deal_owner(session, deal_id, organization_id)
    return effective_user, access, deals[deal_id]


async def _lock_new_origin_warehouses(session: AsyncSession, selection) -> None:
    if selection is None:
        return
    from modules.wms.origin_tracking import lock_warehouse_names

    await lock_warehouse_names(
        session, [group.warehouse for group in selection.warehouses],
    )


async def _catalog_warehouse_name_plan(
    session, *, selection=None, organization_id=None, origins=(), facts=(),
):
    """Complete union from validated captures and current Directory identities."""
    names, pairs = set(), set()
    if selection is not None:
        names.update(row.warehouse for row in selection.warehouses)
        pairs.update((organization_id, row.warehouse_id) for row in selection.warehouses)
    snapshots = [origin.snapshot for origin in origins if origin is not None]
    for hint in facts:
        if hint is not None:
            snapshots.extend(DealItemOriginSelectionOut.model_validate(value[0]).snapshot
                             for value in hint["items"].values())
    for snapshot in snapshots:
        names.update(row.warehouse for row in snapshot.warehouses)
        pairs.update((snapshot.organization_id, row.warehouse_id) for row in snapshot.warehouses)
    return await capture_warehouse_name_plan(session, names, pairs)


async def _prepare_new_origin_scopes(
    session: AsyncSession, core: Core, user: CurrentUser, organization_id: int, selection,
) -> dict[int, object]:
    reservations = core.services.wms_reservations
    if reservations is None:
        raise HTTPException(503, "Проверка складского источника недоступна")
    base_scope = await reservations.resolve_warehouse_access_scope(
        session, organization_id, user,
    )
    if base_scope is None:
        raise HTTPException(403, "Складской доступ требует активной записи сотрудника")
    scopes = {}
    for group in sorted(selection.warehouses, key=lambda row: (row.warehouse, row.warehouse_id)):
        selected_scope = await reservations.restrict_warehouse_access_scope(
            session, base_scope, [group.warehouse_id], "select",
        )
        if (selected_scope.warehouse_ids != (group.warehouse_id,)
                or selected_scope.warehouse_names != (group.warehouse,)):
            raise HTTPException(403, "Нет доступа к выбранному складу")
        scopes[group.warehouse_id] = selected_scope
    return scopes


async def _check_catalog_deal_owner(session: AsyncSession, deal_id: int, organization_id: int) -> None:
    owner = await session.get(DealOwnership, deal_id, populate_existing=True)
    if owner is not None and owner.organization_id != organization_id:
        raise HTTPException(409, "Сделка закреплена за другим юрлицом")


async def add_catalog_deal_item_v2(
    deal_id: str,
    payload: CatalogDealItemCreateV2,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    from modules.sales.catalog_item_context import add_catalog_item_v2

    return await add_catalog_item_v2(
        session, core, user, _ascii_integer(deal_id, "deal_id"), payload,
    )


router.add_api_route(
    "/deals/{deal_id}/items/catalog-v2", add_catalog_deal_item_v2,
    methods=["POST"], status_code=201, response_model=DealItemOut,
    name="add_catalog_deal_item_v2", route_class_override=PrivateNoStoreRoute,
)


@router.post("/deals/{deal_id}/items", response_model=DealItemOut, status_code=201)
async def add_deal_item(
    deal_id: int,
    payload: DealItemCreate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    try:
        return await _add_deal_item_command(deal_id, payload, core, session, _, access)
    except BaseException:
        if payload.repeat_context is not None:
            await session.rollback()
        raise


def _deal_item_add_fields(deal_id: int, payload: DealItemCreate) -> dict:
    """Absent opt-in preserves legacy hash/behavior; this is not a blanket repeat gate.

    Each opt-in row is atomic. A multi-row UI batch may still have partial success.
    """
    request_fields = {"deal_id": deal_id, "sku_id": payload.sku_id, "qty": format(payload.qty, ".2f")}
    if payload.catalog_context is not None:
        request_fields["catalog_context"] = payload.catalog_context.model_dump(mode="json")
    if payload.catalog_price_selection is not None:
        request_fields["operation"] = "catalog_selection_add_v1"
        request_fields["catalog_price_selection"] = payload.catalog_price_selection.model_dump(mode="json")
    if payload.origin_selection is not None:
        if "operation" not in request_fields:
            request_fields["operation"] = "origin_selection_add_v1"
        request_fields["origin_selection"] = payload.origin_selection.model_dump(mode="json")
    if "repeat_context" in payload.model_fields_set:
        request_fields["repeat_context"] = payload.repeat_context.model_dump(mode="json")
    if isinstance(payload, SavedCallDealItemCreate):
        request_fields["operation"] = "saved_call_combined_add_v1"
        request_fields["saved_call_context"] = payload.saved_call_context.model_dump(mode="json")
    return request_fields


async def _saved_call_item_principal(session, user, expected, *, write):
    from modules.sales.catalog_price_access import (
        CatalogPriceAuthorizationError,
        _current_sales_identity,
    )

    try:
        actor, _effective = await _current_sales_identity(
            session, user, auth_mode=get_settings().auth_mode, user_lock="update" if write else "share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
    if f"app_user:{actor.id}" != expected:
        raise HTTPException(409, "Учётная запись изменилась. Исходная команда требует сверки")


async def _lock_saved_call_item_context(session, core, user, access, deal_id, payload, organization_ids, prior_hint):
    """Never acquire a CallLog after a Deal, even when a concurrent receipt appears."""
    from modules.sales.models import CallLog

    context = payload.saved_call_context
    if context.target.id != deal_id:
        raise HTTPException(409, "Целевая сделка изменилась")
    receipt_only = prior_hint is not None
    if not receipt_only:
        candidate = await session.scalar(scope_calls(select(CallLog.id).where(CallLog.id == context.call_id), access))
        receipt_only = candidate is None
    await lock_origin_command_organizations(session, core.services.accounting, user, organization_ids)
    call = None
    if not receipt_only:
        call = await session.scalar(select(CallLog).where(CallLog.id == context.call_id)
            .with_for_update(of=CallLog).execution_options(populate_existing=True))
        if call is None:
            receipt_only = True
    # Only the intended target participates. A relink never authorizes locking a foreign Deal.
    await session.scalar(select(Deal).where(Deal.id == deal_id).order_by(Deal.id)
        .with_for_update(of=Deal).execution_options(populate_existing=True))
    effective, employee_id, current_access, deals = await authorize_origin_command_actor(session, core, user, [deal_id])
    await _saved_call_item_principal(session, user, context.expected_principal, write=True)
    await _verify_catalog_context(session, core, effective, payload.catalog_context)
    return effective, employee_id, current_access, deals[deal_id], call, receipt_only


async def _validate_saved_call_item_fresh(session, deal, call, payload):
    from modules.sales.models import CallDealCreationReceipt

    context = payload.saved_call_context
    receipt = await session.scalar(select(CallDealCreationReceipt).where(
        CallDealCreationReceipt.call_log_id == context.call_id,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if receipt is None:
        raise HTTPException(409, "Нет подтверждённой истории создания сделки по звонку")
    historical = call_deal_creation.receipt_out(receipt)
    if (historical.call_id != context.call_id or historical.original_result.id != deal.id
            or historical.organization_id != payload.catalog_context.organization_id
            or historical.request_key != context.creation_request_key
            or historical.request_hash != context.creation_request_hash
            or call is None or call.deal_id != deal.id or call_deal_creation.call_token(call) != context.call_token
            or _repeat_identity(deal) != context.target):
        raise HTTPException(409, "Звонок или идентичность созданной сделки изменились")
    # The historical creator/installation and original CRM bindings are not current authority.
    # Current principal, installation and expected target were independently checked under locks.


def _saved_call_item_response(result):
    """Materialize before commit; serialization failure must roll back all effects."""
    return JSONResponse(result.model_dump(mode="json"), status_code=201,
                        headers={"Cache-Control": "private, no-store"})


async def add_saved_call_deal_item(
    deal_id: int, payload: SavedCallDealItemCreate,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    try:
        response = await _add_deal_item_command(deal_id, payload, core, session, user, access)
        await session.rollback()  # Release read/replay locks; fresh writes already committed once.
        return response
    except BaseException:
        await session.rollback()
        raise


router.add_api_route("/deals/{deal_id}/items/from-saved-call", add_saved_call_deal_item,
    methods=["POST"], response_model=DealItemOut, status_code=201, route_class_override=PrivateNoStoreRoute)


async def get_saved_call_item_request(
    deal_id: int, request_key: UUID, request: Request,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    from modules.sales.access import get_deal_access_for_user
    from modules.sales.models import DealItemRequest

    try:
        names = {"expected_organization_id", "expected_installation_revision", "expected_principal", "expected_request_hash"}
        if set(request.query_params) != names or any(len(request.query_params.getlist(name)) != 1 for name in names):
            raise HTTPException(422, "Требуется точный контекст сверки сохранённой команды")
        principal, digest = request.query_params["expected_principal"], request.query_params["expected_request_hash"]
        if re.fullmatch(r"app_user:[1-9][0-9]*", principal, flags=re.ASCII) is None or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise HTTPException(422, "Некорректный principal или hash команды")
        expected = _repeat_catalog_query(request)
        access = await get_deal_access_for_user(session, user)
        await visible_deal_or_404(session, deal_id, access)
        hint = await session.scalar(select(DealItemRequest).where(
            DealItemRequest.deal_id == deal_id, DealItemRequest.request_key == str(request_key),
        ).execution_options(populate_existing=True))
        facts = _receipt_facts(hint)
        origin = _receipt_origin_selection(facts["result"]) if facts is not None else None
        core = request.app.state.core
        _, employee_id, _access, _deals = await _lock_repeat_read_context(
            session, core, user, expected, [deal_id], _origin_organization_ids(origin),
            live_ownership=False, require_employee=True,
        )
        await _saved_call_item_principal(session, user, principal, write=False)
        current = await session.scalar(select(DealItemRequest).where(
            DealItemRequest.deal_id == deal_id, DealItemRequest.request_key == str(request_key),
        ).with_for_update(read=True).execution_options(populate_existing=True))
        actual = _receipt_facts(current)
        if actual is None:
            raise HTTPException(404, "Item request receipt not found")
        if facts != actual:
            raise HTTPException(409, "Сохранённый результат изменился; повторите сверку")
        historical = _historical_item_result(actual["result"])
        if historical is None or historical.catalog_price is None or origin is None:
            raise HTTPException(409, "Исторический combined результат требует сверки")
        await authorize_origin_read_warehouses(session, employee_id, _origin_warehouse_pairs(origin))
        if actual["request_hash"] != digest:
            raise HTTPException(409, "UUID относится к другой команде")
        result = SavedCallItemRequestReceiptOut(deal_id=deal_id, request_key=request_key, request_hash=digest,
            status="recorded", result_kind="historical_original", original_result=historical)
        response = JSONResponse(result.model_dump(mode="json"), headers={"Cache-Control": "private, no-store"})
        await session.rollback()
        return response
    except BaseException:
        await session.rollback()
        raise


router.add_api_route("/deals/{deal_id}/items/from-saved-call/requests/{request_key}", get_saved_call_item_request,
    methods=["GET"], response_model=SavedCallItemRequestReceiptOut, route_class_override=PrivateNoStoreRoute)


async def _repeat_books_visible(session, user, organization_ids):
    """A non-locking admission check; locked current membership remains mandatory."""
    from modules.accounting.models import AccessGrant, Organization
    from modules.accounting.routes import subject

    expected = set(organization_ids)
    if not expected:
        return True
    visible = set((await session.scalars(select(Organization.id).join(
        AccessGrant, AccessGrant.organization_id == Organization.id,
    ).where(Organization.id.in_(expected), AccessGrant.subject == subject(user),
            AccessGrant.role.in_({"reader", "accountant", "chief"})))).all())
    return visible == expected


async def _lock_repeat_write_context(session, core, user, deal_id, payload, organization_ids,
                                     *, source_hint=None, receipt_only=False):
    from modules.accounting.models import Organization

    expected = payload.repeat_context
    if expected.target.id != deal_id:
        raise HTTPException(409, "Целевая сделка повторного заказа изменилась")
    deal_ids = [deal_id] if receipt_only else sorted({deal_id, expected.source.id})
    organizations = set(organization_ids)
    if source_hint is not None:
        organizations.update(source_hint["organization_ids"])
    # Source hints only determine lock order. Do not require live-source authority
    # before a concurrent, already-recorded exact command has been checked.
    (await session.scalars(select(Organization).where(Organization.id.in_(sorted(organizations)))
                           .order_by(Organization.id).with_for_update()
                           .execution_options(populate_existing=True))).all()
    await lock_origin_command_organizations(session, core.services.accounting, user, organization_ids)
    await _verify_catalog_context(session, core, user, payload.catalog_context)
    # Acquire every Deal before User/Employee, including the source with the lower ID.
    # Missing source is checked only after the exact-replay branch below.
    (await session.scalars(select(Deal).where(Deal.id.in_(deal_ids)).order_by(Deal.id)
                           .with_for_update(of=Deal).execution_options(populate_existing=True))).all()
    effective, employee_id, access, deals = await authorize_origin_command_actor(session, core, user, [deal_id])
    return effective, employee_id, access, deals[deal_id]


async def _lock_repeat_source(session, core, user, access, target, payload, origin_hint):
    expected = payload.repeat_context
    source = await session.get(Deal, expected.source.id, populate_existing=True)
    if source is None:
        raise HTTPException(409, "Исходная сделка удалена или изменилась")
    if not has_permission(core, user, "sales.deal.read"):
        raise HTTPException(403, "Недостаточно прав: sales.deal.read")
    if access.own_only and source.owner_id != access.employee_id:
        raise HTTPException(404, "Сделка не найдена")
    await _check_catalog_deal_owner(session, source.id, payload.catalog_context.organization_id)
    chosen_source = await _repeat_order_source_id(session, target.id)
    if chosen_source is not None:
        if chosen_source != source.id:
            raise HTTPException(409, "Выберите позиции из исходного заказа")
        await _require_confirmed_repeat_organization(session, source.id, payload.catalog_context.organization_id)
    related = (source.id < target.id and source.branch_id == target.branch_id and (
        source.crm_client_id == target.crm_client_id if target.crm_client_id is not None
        else target.counterparty_id is not None and source.crm_client_id is None
        and source.counterparty_id == target.counterparty_id
    ))
    if (not related or _repeat_identity(target) != expected.target or _repeat_identity(source) != expected.source
            or expected.source_item.deal_id != source.id or expected.source_item.sku_id != payload.sku_id):
        raise HTTPException(409, "Связь повторного заказа изменилась")
    item = await session.scalar(select(DealItem).where(DealItem.id == expected.source_item.id)
                                .with_for_update(read=True, of=DealItem).execution_options(populate_existing=True))
    if (item is None or item.deal_id != source.id or item.sku_id != expected.source_item.sku_id
            or format(item.qty, ".2f") != expected.source_item.qty):
        raise HTTPException(409, "Исходная позиция повторного заказа изменилась")
    await _require_same_live_origin_facts(session, origin_hint, item)
    if origin_hint is not None:
        for organization_id in sorted(origin_hint["organization_ids"]):
            # These books were all locked before installation/Deals/actor.
            await core.services.accounting.source_member(session, organization_id, user)
    return item


async def _add_deal_item_command(deal_id, payload, core, session, _, access):
    """Добавить позицию номенклатуры в сделку (подбор из SKU, sales-12)."""
    from core.services.shipping_payload import canonical_hash
    from modules.sales.models import DealItemRequest
    saved_call = isinstance(payload, SavedCallDealItemCreate)
    request_hash = canonical_hash(_deal_item_add_fields(deal_id, payload))
    await visible_deal_or_404(session, deal_id, access)
    prior_hint = None
    prior_origin_hint = None
    if payload.request_key is not None:
        prior_row = await session.scalar(select(DealItemRequest).where(
            DealItemRequest.request_key == str(payload.request_key),
            DealItemRequest.deal_id == deal_id,
        ).execution_options(populate_existing=True))
        prior_hint = _receipt_facts(prior_row)
        if prior_hint is not None and (saved_call or prior_hint["request_hash"] == request_hash):
            prior_origin_hint = _receipt_origin_selection(prior_hint["result"])

    organization_ids = set()
    employee_id = None
    if payload.catalog_context is not None:
        organization_ids.add(payload.catalog_context.organization_id)
    organization_ids.update(_origin_organization_ids(prior_origin_hint))
    repeat_origin_hint = None
    repeat_receipt_only = payload.repeat_context is not None and prior_hint is not None
    repeat_source_denied = None
    if payload.repeat_context is not None and prior_hint is None:
        if not has_permission(core, _, "sales.deal.read"):
            repeat_receipt_only = True
            repeat_source_denied = HTTPException(403, "Недостаточно прав: sales.deal.read")
        else:
            _source_candidate, repeat_origin_hint = await _prelock_item_origin(
                session, payload.repeat_context.source_item.id, payload.repeat_context.source.id,
                access=access,
            )
            if _source_candidate is None:
                repeat_receipt_only = True
                repeat_source_denied = HTTPException(404 if access.own_only else 409, "Исходная позиция не найдена или изменилась")
            elif repeat_origin_hint is not None and not await _repeat_books_visible(
                session, _, repeat_origin_hint["organization_ids"],
            ):
                repeat_receipt_only = True
                repeat_source_denied = HTTPException(403, "Нет доступа к организации повторного заказа")
                repeat_origin_hint = None
    has_origin = payload.origin_selection is not None or prior_origin_hint is not None
    saved_call_row = None
    saved_call_receipt_only = False
    if saved_call:
        effective_user, employee_id, current_access, deal, saved_call_row, saved_call_receipt_only = await _lock_saved_call_item_context(
            session, core, _, access, deal_id, payload, organization_ids, prior_hint,
        )
    elif payload.repeat_context is not None:
        effective_user, employee_id, current_access, deal = await _lock_repeat_write_context(
            session, core, _, deal_id, payload, organization_ids,
            source_hint=repeat_origin_hint, receipt_only=repeat_receipt_only,
        )
    elif has_origin:
        if payload.catalog_context is None:
            raise HTTPException(409, "Для источника требуется текущий контекст организации")
        effective_user, employee_id, current_access, deal = await _authorize_origin_command(
            session, core, _, access, deal_id, organization_ids,
            catalog_context=payload.catalog_context,
        )
    else:
        if payload.catalog_context is not None:
            await _verify_catalog_context(session, core, _, payload.catalog_context)
        await originals.lock_deal(session, deal_id)
        from modules.sales.access import get_deal_access_for_user, scope_deals

        current_access = await get_deal_access_for_user(session, _)
        deal = await session.scalar(scope_deals(select(Deal).where(Deal.id == deal_id), current_access)
                                    .execution_options(populate_existing=True))
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
    if payload.request_key is not None:
        prior_row = await session.scalar(select(DealItemRequest).where(
            DealItemRequest.request_key == str(payload.request_key),
        ).with_for_update(read=True, of=DealItemRequest)
          .execution_options(populate_existing=True))
        prior = _receipt_facts(prior_row)
        if prior is not None:
            if saved_call and prior["deal_id"] == deal_id:
                # Authorize the recorded warehouses before comparing its hash. No live call is needed.
                historical = _historical_item_result(prior["result"])
                recorded_origin = _receipt_origin_selection(prior["result"])
                if historical is None or historical.catalog_price is None or recorded_origin is None:
                    raise HTTPException(409, "Исторический combined результат требует сверки")
                _require_origin_organizations_locked(recorded_origin, organization_ids)
                await authorize_origin_command_warehouses(session, employee_id, _origin_warehouse_pairs(recorded_origin))
                await _refresh_origin_command_actor(session, core, _, deal_id, employee_id)
            if prior["deal_id"] != deal_id or prior["request_hash"] != request_hash:
                raise HTTPException(409, "Item request key is already used for another command")
            if prior_hint is not None and prior_hint != prior:
                raise HTTPException(409, "Item request result changed; reconcile before retrying")
            prior_result = prior["result"]
            prior_price = prior_result.get("unit_price")
            if ((Decimal(str(prior_price)) if prior_price is not None else None)
                    != payload.unit_price):
                raise HTTPException(409, "Item request key is already used with another price")
            prior_origin = _receipt_origin_selection(prior_result)
            if prior_origin is not None and not saved_call:
                _require_origin_organizations_locked(prior_origin, organization_ids)
                if employee_id is None:
                    if (payload.catalog_context is None
                            or not set(_origin_organization_ids(prior_origin)).issubset(organization_ids)):
                        raise HTTPException(409, "Исторический источник требует текущего контекста организации")
                    _effective_user, employee_id, current_access, deal = await authorize_origin_command_actor(
                        session, core, _, [deal_id],
                    )
                await authorize_origin_command_warehouses(
                    session, employee_id, _origin_warehouse_pairs(prior_origin),
                )
                await _refresh_origin_command_actor(
                    session, core, _, deal_id, employee_id,
                )
            result = DealItemOut.model_validate(prior_result)
            return _saved_call_item_response(result) if saved_call else result

    if saved_call_receipt_only:
        raise HTTPException(409, "Источник недоступен или результат команды требует сверки")

    if saved_call:
        await _validate_saved_call_item_fresh(session, deal, saved_call_row, payload)

    if repeat_receipt_only:
        # An absent/disappeared hint never authorizes a fresh write. An exact
        # concurrent receipt above can still replay under its current ACL.
        raise repeat_source_denied or HTTPException(409, "Результат команды требует сверки")

    if payload.catalog_price_selection is not None or payload.origin_selection is not None:
        await _check_catalog_deal_owner(
            session, deal_id, payload.catalog_context.organization_id,
        )

    repeat_source = None
    if payload.repeat_context is not None:
        repeat_source = await _lock_repeat_source(session, core, effective_user, current_access, deal, payload, repeat_origin_hint)

    name_plan = await _catalog_warehouse_name_plan(
        session, selection=payload.origin_selection,
        organization_id=payload.catalog_context.organization_id if payload.catalog_context else None,
        origins=(prior_origin_hint,), facts=(repeat_origin_hint,),
    )
    await lock_warehouse_name_plan(session, name_plan)
    if repeat_source is not None:
        await _require_same_live_origin_facts(session, repeat_origin_hint, repeat_source)
    if saved_call:
        await _validate_saved_call_item_fresh(session, deal, saved_call_row, payload)
    if employee_id is not None:
        await _refresh_origin_command_actor(session, core, _, deal_id, employee_id)
    if payload.catalog_context is not None:
        await _verify_catalog_context(session, core, _, payload.catalog_context)
    sku = (await session.execute(
        select(Sku).where(Sku.id == payload.sku_id).with_for_update()
        .execution_options(populate_existing=True)
    )).scalars().first()
    await verify_warehouse_name_plan(session, name_plan, lock=True)
    if sku is None:
        raise HTTPException(status_code=404, detail="Номенклатура не найдена")
    if not sku.is_active:
        raise HTTPException(409, "Номенклатура недоступна для новой позиции")
    if not sku_master.has_explicit_unit(sku.unit):
        raise HTTPException(
            status_code=409,
            detail=f"Товар {sku.code}: укажите единицу измерения в карточке SKU перед добавлением",
        )
    if repeat_source is not None and _repeat_source_item(repeat_source, sku) != payload.repeat_context.source_item:
        raise HTTPException(409, "Исходный SKU повторного заказа изменился")
    if payload.origin_selection is not None:
        selected_scopes = await _prepare_new_origin_scopes(
            session, core, effective_user, payload.catalog_context.organization_id,
            payload.origin_selection,
        )
        require_warehouse_names(name_plan, (row.warehouse for row in payload.origin_selection.warehouses))
        effective_user, _current_access, _current_deal = await _refresh_origin_command_actor(
            session, core, _, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )
        await authorize_origin_command_warehouses(
            session, employee_id,
            repeat_origin_hint["warehouse_pairs"] if repeat_origin_hint is not None else (),
            selected_scopes,
        )
    else:
        selected_scopes = {}
        if repeat_origin_hint is not None:
            await authorize_origin_command_warehouses(session, employee_id, repeat_origin_hint["warehouse_pairs"])
            await _refresh_origin_command_actor(session, core, _, deal_id, employee_id,
                                                 organization_id=payload.catalog_context.organization_id)
    selected_version = None
    selected_output = None
    if payload.catalog_price_selection is not None:
        selection = payload.catalog_price_selection
        try:
            selected_version = await current_price(
                session, organization_id=payload.catalog_context.organization_id,
                sku_id=payload.sku_id, currency=selection.currency, on=selection.selected_on,
            )
        except PriceContractError as exc:
            raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна") from exc
        if selected_version is None or selected_version.state != "active":
            raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна")
        try:
            selected_version = bind_price_version(
                selected_version, version_id=selection.version_id,
                content_digest=selection.content_digest,
            )
        except PriceContractError as exc:
            raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна") from exc
        try:
            selected_output = _catalog_price_projection(
                selected_version, organization_id=payload.catalog_context.organization_id,
                sku_id=payload.sku_id, selected_on=selection.selected_on, qty=payload.qty,
            )
        except PriceContractError as exc:
            raise HTTPException(422, "Количество превышает поддерживаемую точность каталожной цены") from exc
    origin_selection = None
    if payload.origin_selection is not None:
        origin_selection = await _capture_origin_selection(
            session, core, payload.catalog_context.organization_id,
            payload.catalog_context.installation_revision, sku, Decimal(str(payload.qty)),
            payload.origin_selection, selected_scopes, name_plan=name_plan,
        )
        await _refresh_origin_command_actor(
            session, core, _, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )
    item = DealItem(deal_id=deal_id, sku_id=payload.sku_id,
                    qty=Decimal(str(payload.qty)), unit_price=payload.unit_price,
                    catalog_price_version_id=selected_version.id if selected_version else None,
                    catalog_price_selected_on=(payload.catalog_price_selection.selected_on
                                               if payload.catalog_price_selection else None),
                    origin_selection=origin_selection)
    session.add(item)
    await session.flush()
    result = await _build_item_out(session, item, deal.counterparty, selected_output)
    await _record_item_change(session, deal, item, _.username, "added",
                              None, _item_values(item), sku)
    if payload.request_key is not None:
        session.add(DealItemRequest(request_key=str(payload.request_key), deal_id=deal_id,
                                    request_hash=request_hash, result=result.model_dump(mode="json"),
                                    actor=_.username))
        try:
            await session.flush()
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(409, "Item request key conflict") from exc
    core.event_bus.emit(
        session,
        "sales.item.changed",
        {"deal_id": deal_id, "action": "added", "entity_ref": f"deal:{deal_id}"},
    )
    response = _saved_call_item_response(result) if saved_call else result
    await session.commit()
    return response


@router.post(
    "/deals/{deal_id}/items/{item_id}/catalog-price",
    response_model=DealItemOut,
    name="reselect_deal_item_catalog_price",
)
async def reselect_deal_item_catalog_price(
    deal_id: int,
    item_id: int,
    payload: DealItemCatalogReselect,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Explicitly bind one current catalog version to an existing deal item."""
    from core.services.shipping_payload import canonical_hash
    from modules.sales.models import DealItemRequest

    request_fields = {
        "operation": "catalog_selection_reselect_v1",
        "deal_id": deal_id,
        "item_id": item_id,
        "catalog_context": payload.catalog_context.model_dump(mode="json"),
        "catalog_price_selection": payload.catalog_price_selection.model_dump(mode="json"),
        "expected_edit_token": payload.expected_edit_token,
    }
    request_hash = canonical_hash(request_fields)
    await visible_deal_or_404(session, deal_id, access)
    prior_hint_row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.request_key == str(payload.request_key),
        DealItemRequest.deal_id == deal_id,
    ).execution_options(populate_existing=True))
    prior_hint = _receipt_facts(prior_hint_row)
    exact_prior_hint = bool(prior_hint is not None and prior_hint["request_hash"] == request_hash)
    prior_origin_hint = _receipt_origin_selection(prior_hint["result"]) if exact_prior_hint else None
    pre_item = pre_facts = None
    if not exact_prior_hint:
        pre_item, pre_facts = await _prelock_item_origin(session, item_id, deal_id, access)

    organization_ids = {payload.catalog_context.organization_id}
    organization_ids.update(_origin_organization_ids(prior_origin_hint))
    if not exact_prior_hint and pre_facts is not None:
        organization_ids.update(pre_facts["organization_ids"])
    has_origin = prior_origin_hint is not None or pre_facts is not None
    if has_origin:
        effective_user, employee_id, _fresh_access, deal = await _authorize_origin_command(
            session, core, user, access, deal_id, organization_ids,
            catalog_context=payload.catalog_context,
        )
    else:
        await _verify_catalog_context(session, core, user, payload.catalog_context)
        await originals.lock_deal(session, deal_id)
        from modules.sales.access import get_deal_access_for_user

        _fresh_access = await get_deal_access_for_user(session, user)
        deal = await session.scalar(scope_deals(select(Deal).where(Deal.id == deal_id), _fresh_access)
                                    .execution_options(populate_existing=True))
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        employee_id = None

    prior_row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.request_key == str(payload.request_key),
    ).with_for_update(read=True, of=DealItemRequest)
      .execution_options(populate_existing=True))
    prior = _receipt_facts(prior_row)
    if prior is not None:
        if prior["deal_id"] != deal_id or prior["request_hash"] != request_hash:
            raise HTTPException(409, "Item request key is already used for another command")
        if prior_hint is not None and prior_hint != prior:
            raise HTTPException(409, "Item request result changed; reconcile before retrying")
        prior_result = prior["result"]
        prior_origin = _receipt_origin_selection(prior_result)
        if prior_origin is not None:
            _require_origin_organizations_locked(prior_origin, organization_ids)
            if employee_id is None:
                effective_user, employee_id, _fresh_access, deal_map = await authorize_origin_command_actor(
                    session, core, user, [deal_id],
                )
                deal = deal_map[deal_id]
            await authorize_origin_command_warehouses(
                session, employee_id, _origin_warehouse_pairs(prior_origin),
            )
            await _refresh_origin_command_actor(
                session, core, user, deal_id, employee_id,
            )
        return DealItemOut.model_validate(prior_result)

    await _check_catalog_deal_owner(session, deal_id, payload.catalog_context.organization_id)

    item = await session.scalar(select(DealItem).where(
        DealItem.id == item_id, DealItem.deal_id == deal_id,
    ).with_for_update().execution_options(populate_existing=True))
    if item is None:
        raise HTTPException(404, "Позиция не найдена")
    await _require_same_live_origin_facts(session, pre_facts, item)
    if payload.expected_edit_token != _current_item_edit_token(item):
        raise HTTPException(409, "Позиция изменилась; обновите сделку перед выбором цены")
    name_plan = await _catalog_warehouse_name_plan(
        session, origins=(prior_origin_hint,), facts=(pre_facts,),
    )
    await lock_warehouse_name_plan(session, name_plan)
    await _require_same_live_origin_facts(session, pre_facts, item)
    if employee_id is not None:
        await _refresh_origin_command_actor(session, core, user, deal_id, employee_id)
    sku = await session.scalar(select(Sku).where(Sku.id == item.sku_id).with_for_update()
                               .execution_options(populate_existing=True))
    await verify_warehouse_name_plan(session, name_plan, lock=True)
    if sku is None or not sku.is_active:
        raise HTTPException(409, "Номенклатура недоступна для выбора цены")
    current_origin = _origin_selection_view(item)
    if current_origin is not None:
        await authorize_origin_command_warehouses(
            session, employee_id, _origin_warehouse_pairs(current_origin),
        )
        await _refresh_origin_command_actor(
            session, core, user, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )

    selection = payload.catalog_price_selection
    try:
        version = await current_price(
            session, organization_id=payload.catalog_context.organization_id,
            sku_id=item.sku_id, currency=selection.currency, on=selection.selected_on,
        )
    except PriceContractError as exc:
        raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна") from exc
    if version is None or version.state != "active":
        raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна")
    try:
        version = bind_price_version(
            version, version_id=selection.version_id, content_digest=selection.content_digest,
        )
    except PriceContractError as exc:
        raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна") from exc
    try:
        catalog_price = _catalog_price_projection(
            version, organization_id=payload.catalog_context.organization_id,
            sku_id=item.sku_id, selected_on=selection.selected_on, qty=item.qty,
        )
    except PriceContractError as exc:
        raise HTTPException(422, "Количество превышает поддерживаемую точность каталожной цены") from exc

    before = _item_values(item)
    item.catalog_price_version_id = version.id
    item.catalog_price_selected_on = selection.selected_on
    item.unit_price = None
    await session.flush()
    result = await _build_item_out(session, item, deal.counterparty, catalog_price)
    await _record_item_change(session, deal, item, user.username, "catalog_price_reselected",
                              before, _item_values(item), sku)
    session.add(DealItemRequest(
        request_key=str(payload.request_key), deal_id=deal_id, request_hash=request_hash,
        result=result.model_dump(mode="json"), actor=user.username,
    ))
    try:
        await session.flush()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Item request key conflict") from exc
    core.event_bus.emit(
        session, "sales.item.changed",
        {"deal_id": deal_id, "action": "catalog_price_reselected", "entity_ref": f"deal:{deal_id}"},
    )
    await session.commit()
    return result


@router.post(
    "/deals/{deal_id}/items/{item_id}/origin-selection",
    response_model=DealItemOut,
    name="reselect_deal_item_origin_selection",
)
async def reselect_deal_item_origin_selection(
    deal_id: int,
    item_id: int,
    payload: DealItemOriginReselect,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Explicitly replace or clear the draft receipt-bound source selection; never reserve stock."""
    from core.services.shipping_payload import canonical_hash
    from modules.sales.models import DealItemRequest

    request_fields = {
        "operation": "origin_selection_reselect_v1",
        "deal_id": deal_id,
        "item_id": item_id,
        "catalog_context": payload.catalog_context.model_dump(mode="json"),
        "origin_selection": (payload.origin_selection.model_dump(mode="json")
                             if payload.origin_selection is not None else None),
        "expected_edit_token": payload.expected_edit_token,
    }
    request_hash = canonical_hash(request_fields)
    await visible_deal_or_404(session, deal_id, access)
    prior_hint_row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.request_key == str(payload.request_key),
        DealItemRequest.deal_id == deal_id,
    ).execution_options(populate_existing=True))
    prior_hint = _receipt_facts(prior_hint_row)
    exact_prior_hint = bool(prior_hint is not None and prior_hint["request_hash"] == request_hash)
    prior_origin_hint = _receipt_origin_selection(prior_hint["result"]) if exact_prior_hint else None
    pre_item = pre_facts = None
    if not exact_prior_hint:
        pre_item, pre_facts = await _prelock_item_origin(session, item_id, deal_id, access)

    organization_ids = {payload.catalog_context.organization_id}
    organization_ids.update(_origin_organization_ids(prior_origin_hint))
    if not exact_prior_hint and pre_facts is not None:
        organization_ids.update(pre_facts["organization_ids"])
    has_origin = (payload.origin_selection is not None or prior_origin_hint is not None
                  or pre_facts is not None)
    if has_origin:
        effective_user, employee_id, _fresh_access, deal = await _authorize_origin_command(
            session, core, user, access, deal_id, organization_ids,
            catalog_context=payload.catalog_context,
        )
    else:
        await _verify_catalog_context(session, core, user, payload.catalog_context)
        await originals.lock_deal(session, deal_id)
        from modules.sales.access import get_deal_access_for_user

        _fresh_access = await get_deal_access_for_user(session, user)
        deal = await session.scalar(scope_deals(select(Deal).where(Deal.id == deal_id), _fresh_access)
                                    .execution_options(populate_existing=True))
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        employee_id = None
    await _check_catalog_deal_owner(session, deal_id, payload.catalog_context.organization_id)
    prior_row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.request_key == str(payload.request_key),
    ).with_for_update(read=True, of=DealItemRequest)
      .execution_options(populate_existing=True))
    prior = _receipt_facts(prior_row)
    if prior is not None:
        if prior["deal_id"] != deal_id or prior["request_hash"] != request_hash:
            raise HTTPException(409, "Item request key is already used for another command")
        if prior_hint is not None and prior_hint != prior:
            raise HTTPException(409, "Item request result changed; reconcile before retrying")
        prior_result = prior["result"]
        prior_origin = _receipt_origin_selection(prior_result)
        if prior_origin is not None:
            _require_origin_organizations_locked(prior_origin, organization_ids)
            if employee_id is None:
                effective_user, employee_id, _fresh_access, deal_map = await authorize_origin_command_actor(
                    session, core, user, [deal_id],
                )
                deal = deal_map[deal_id]
                await _check_catalog_deal_owner(session, deal_id, payload.catalog_context.organization_id)
            await authorize_origin_command_warehouses(
                session, employee_id, _origin_warehouse_pairs(prior_origin),
            )
            await _refresh_origin_command_actor(
                session, core, user, deal_id, employee_id,
                organization_id=payload.catalog_context.organization_id,
            )
        return DealItemOut.model_validate(prior_result)

    item = await session.scalar(select(DealItem).where(
        DealItem.id == item_id, DealItem.deal_id == deal_id,
    ).with_for_update().execution_options(populate_existing=True))
    if item is None:
        raise HTTPException(404, "Позиция не найдена")
    await _require_same_live_origin_facts(session, pre_facts, item)
    if payload.expected_edit_token != _current_item_edit_token(item):
        raise HTTPException(409, "Позиция изменилась; обновите сделку перед выбором источника")
    name_plan = await _catalog_warehouse_name_plan(
        session, selection=payload.origin_selection,
        organization_id=payload.catalog_context.organization_id,
        origins=(prior_origin_hint,), facts=(pre_facts,),
    )
    await lock_warehouse_name_plan(session, name_plan)
    await _require_same_live_origin_facts(session, pre_facts, item)
    if employee_id is not None:
        await _refresh_origin_command_actor(session, core, user, deal_id, employee_id)
    sku = await session.scalar(select(Sku).where(Sku.id == item.sku_id)
                               .with_for_update().execution_options(populate_existing=True))
    await verify_warehouse_name_plan(session, name_plan, lock=True)
    if sku is None or not sku.is_active:
        raise HTTPException(409, "Номенклатура недоступна для выбора источника")
    if not sku_master.has_explicit_unit(sku.unit):
        raise HTTPException(409, "Укажите единицу измерения SKU перед выбором источника")

    current_origin = _origin_selection_view(item)
    selected_scopes = (
        await _prepare_new_origin_scopes(
            session, core, effective_user, payload.catalog_context.organization_id,
            payload.origin_selection,
        ) if payload.origin_selection is not None else {}
    )
    require_warehouse_names(name_plan, (
        row.warehouse for row in payload.origin_selection.warehouses
    ) if payload.origin_selection is not None else ())
    if current_origin is not None or payload.origin_selection is not None:
        effective_user, _current_access, _current_deal = await _refresh_origin_command_actor(
            session, core, user, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )
        await authorize_origin_command_warehouses(
            session, employee_id, _origin_warehouse_pairs(current_origin), selected_scopes,
        )
        await _refresh_origin_command_actor(
            session, core, user, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )

    before = _item_values(item)
    if payload.origin_selection is None:
        item.origin_selection = None
        action = "origin_selection_cleared"
    else:
        selected_origin = await _capture_origin_selection(
            session, core, payload.catalog_context.organization_id,
            payload.catalog_context.installation_revision, sku, item.qty,
            payload.origin_selection, selected_scopes, name_plan=name_plan,
        )
        await _refresh_origin_command_actor(
            session, core, user, deal_id, employee_id,
            organization_id=payload.catalog_context.organization_id,
        )
        item.origin_selection = selected_origin
        action = "origin_selection_reselected"
    await session.flush()
    catalog_prices = await _saved_catalog_price_map(session, [item])
    result = await _build_item_out(session, item, deal.counterparty, catalog_prices.get(item.id))
    await _record_item_change(session, deal, item, user.username, action,
                              before, _item_values(item), sku)
    session.add(DealItemRequest(
        request_key=str(payload.request_key), deal_id=deal_id, request_hash=request_hash,
        result=result.model_dump(mode="json"), actor=user.username,
    ))
    try:
        await session.flush()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Item request key conflict") from exc
    core.event_bus.emit(
        session, "sales.item.changed",
        {"deal_id": deal_id, "action": action, "entity_ref": f"deal:{deal_id}"},
    )
    await session.commit()
    return result


async def _locked_visible_item(session: AsyncSession, item_id: int,
                               user: CurrentUser, access: DealAccess) -> tuple[Deal, DealItem]:
    item = await session.get(DealItem, item_id)
    if item is None:
        raise HTTPException(404, "Позиция не найдена")
    deal_id = item.deal_id
    await visible_deal_or_404(session, deal_id, access)
    await originals.lock_deal(session, deal_id)
    from modules.sales.access import get_deal_access_for_user, scope_deals

    current_access = await get_deal_access_for_user(session, user)
    deal = await session.scalar(scope_deals(select(Deal).where(Deal.id == deal_id), current_access)
                                .execution_options(populate_existing=True))
    item = await session.scalar(select(DealItem).where(
        DealItem.id == item_id, DealItem.deal_id == deal_id,
    ).execution_options(populate_existing=True))
    if deal is None or item is None:
        raise HTTPException(404, "Позиция не найдена")
    return deal, item


@router.patch("/deal-items/{item_id}", response_model=DealItemOut)
async def update_deal_item(
    item_id: int,
    payload: DealItemUpdate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Изменить количество/подтверждённую цену; пропущенные поля сохраняются."""
    preliminary = await session.scalar(scope_deals(
        select(DealItem).join(Deal, Deal.id == DealItem.deal_id)
        .where(DealItem.id == item_id), access,
    ).execution_options(populate_existing=True))
    if preliminary is None:
        raise HTTPException(404, "Позиция не найдена")
    preliminary_facts = await _origin_read_facts(session, [preliminary])
    employee_id = None
    if preliminary_facts is None:
        deal, item = await _locked_visible_item(session, item_id, _, access)
    else:
        effective_user, employee_id, _fresh_access, deal = await _authorize_origin_command(
            session, core, _, access, preliminary.deal_id,
            preliminary_facts["organization_ids"],
        )
        item = await session.scalar(select(DealItem).where(
            DealItem.id == item_id, DealItem.deal_id == preliminary.deal_id,
        ).with_for_update().execution_options(populate_existing=True))
        if item is None:
            raise HTTPException(404, "Позиция не найдена")
        await _require_same_live_origin_facts(session, preliminary_facts, item)
    origin_selection = _origin_selection_view(item)
    requires_item_token = item.catalog_price_version_id is not None or origin_selection is not None
    if item.catalog_price_version_id is not None and "unit_price" in payload.model_fields_set:
        raise HTTPException(409, "Для каталожной цены NET-цена не изменяется")
    if requires_item_token and ("qty" in payload.model_fields_set
                               or "expected_edit_token" in payload.model_fields_set):
        if payload.expected_edit_token != _current_item_edit_token(item):
            raise HTTPException(409, "Позиция изменилась; обновите сделку перед сохранением")
    elif "expected_edit_token" in payload.model_fields_set:
        if payload.expected_edit_token != _current_item_edit_token(item):
            raise HTTPException(409, "Позиция изменилась; обновите сделку перед сохранением")
    if origin_selection is not None:
        name_plan = await _catalog_warehouse_name_plan(
            session, origins=(origin_selection,), facts=(preliminary_facts,),
        )
        await lock_warehouse_name_plan(session, name_plan)
        await _require_same_live_origin_facts(session, preliminary_facts, item)
        await _refresh_origin_command_actor(session, core, _, deal.id, employee_id)
        sku_for_lock = await session.scalar(select(Sku).where(
            Sku.id == item.sku_id,
        ).with_for_update().execution_options(populate_existing=True))
        await verify_warehouse_name_plan(session, name_plan, lock=True)
        if sku_for_lock is None:
            raise HTTPException(409, "Номенклатура требует повторной сверки")
        await authorize_origin_command_warehouses(
            session, employee_id, _origin_warehouse_pairs(origin_selection),
        )
        await _refresh_origin_command_actor(
            session, core, _, deal.id, employee_id,
        )
    before = _item_values(item)
    catalog_prices = await _saved_catalog_price_map(session, [item])
    catalog_price = catalog_prices.get(item.id)
    if "qty" in payload.model_fields_set:
        quantity = Decimal(str(payload.qty))
        if catalog_price is not None:
            try:
                gross = calculate_gross_line(quantity=format(quantity, ".2f"),
                    gross_unit=catalog_price.gross_unit, vat_rate=catalog_price.vat_rate)
            except PriceContractError as exc:
                raise HTTPException(422, "Количество превышает поддерживаемую точность каталожной цены") from exc
            catalog_price = catalog_price.model_copy(update={
                "net": gross.net_line, "tax": gross.tax_line, "total": gross.gross_line,
            })
        if origin_selection is not None and quantity != item.qty:
            item.origin_selection = {
                "snapshot": origin_selection.snapshot.model_dump(mode="json"),
                "selection_digest": origin_selection.selection_digest,
                "state": "stale_quantity",
            }
        item.qty = quantity
    if "unit_price" in payload.model_fields_set:
        item.unit_price = payload.unit_price
    await session.flush()
    result = await _build_item_out(session, item, deal.counterparty, catalog_price)
    await _record_item_change(session, deal, item, _.username, "updated",
                              before, _item_values(item), await session.get(Sku, item.sku_id))
    await session.commit()
    return result


@router.delete("/deal-items/{item_id}", status_code=204)
async def delete_deal_item(
    item_id: int,
    if_match: str | None = Header(default=None),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Удалить позицию номенклатуры из сделки."""
    deal, item = await _locked_visible_item(session, item_id, _, access)
    origin_selection = _origin_selection_view(item)
    if (item.catalog_price_version_id is not None or origin_selection is not None) and if_match is None:
        raise HTTPException(409, "Для удаления привязанной позиции требуется актуальный edit token")
    if if_match is not None and if_match != _current_item_edit_token(item):
        raise HTTPException(409, "Позиция изменилась; обновите сделку перед удалением")
    await _record_item_change(session, deal, item, _.username, "deleted",
                              _item_values(item), None, await session.get(Sku, item.sku_id))
    await session.delete(item)
    await session.commit()


def _directory_deal_id(access: DealAccess):
    return scope_deals(select(func.min(Deal.id)).where(
        Deal.crm_client_id.is_(None), counterparty_matches_legacy_deal(),
    ), access).correlate(Counterparty).scalar_subquery().label("deal_id")


@router.get("/clients")
async def list_crm_clients(
    q: str = Query(default="", max_length=120),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
) -> dict:
    legacy = scope_counterparties(select(
        Counterparty.id, Counterparty.name, Counterparty.unp, Counterparty.is_active,
        _directory_deal_id(access), literal("mdm").label("source"),
    ), access)
    combined = legacy.union_all(crm_clients.client_rows(access)).subquery()
    stmt = select(combined)
    if query := q.strip():
        stmt = stmt.where(or_(
            combined.c.name.icontains(query, autoescape=True),
            combined.c.unp.icontains(query, autoescape=True),
        ))
    total = await session.scalar(select(func.count()).select_from(stmt.subquery()))
    rows = (await session.execute(stmt.order_by(combined.c.name, combined.c.source, combined.c.id)
                                  .offset(offset).limit(limit))).mappings().all()
    enriched = await crm_clients.enrich_client_managers(session, rows)
    return {"rows": [{k: v for k, v in row.items() if k != "source" or v != "mdm"} for row in enriched], "total": total}


@router.get("/contacts")
async def list_crm_contacts(
    q: str = Query(default="", max_length=120),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
) -> dict:
    legacy = scope_counterparties(select(
        Contact.id, Contact.full_name, Contact.phone, Contact.email, Contact.is_primary,
        Counterparty.id.label("counterparty_id"), Counterparty.name.label("counterparty_name"),
        _directory_deal_id(access), literal("mdm").label("source"), literal(None).label("crm_client_id"),
    ).join(Counterparty, Counterparty.id == Contact.counterparty_id), access)
    client = crm_clients.client_rows(access).subquery()
    contact = crm_contacts.CrmClientContact
    owned = select(contact.id, contact.full_name, contact.phone, contact.email, contact.is_primary,
                   literal(None).label("counterparty_id"), client.c.name.label("counterparty_name"),
                   client.c.deal_id, literal("crm").label("source"), contact.crm_client_id
                   ).join(client, client.c.id == contact.crm_client_id)
    combined = legacy.union_all(owned).subquery()
    stmt = select(combined)
    if query := q.strip():
        stmt = stmt.where(or_(*(combined.c[name].icontains(query, autoescape=True)
                               for name in ("full_name", "phone", "email", "counterparty_name"))))
    total = await session.scalar(select(func.count()).select_from(stmt.subquery()))
    rows = (await session.execute(stmt.order_by(combined.c.full_name, combined.c.source, combined.c.id)
                                  .offset(offset).limit(limit))).mappings().all()
    return {"rows": [{k: v for k, v in row.items() if row["source"] == "crm" or k not in {"source", "crm_client_id"}}
                     for row in rows], "total": total}


@router.get(
    "/deals/{deal_id}/contacts",
    response_model=list[DealCrmContactOut | CrmContactOut | ContactOut],
)
async def list_contacts(
    deal_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Контакты контрагента сделки (основной — первым), sales-13."""
    deal = await visible_deal_or_none(session, deal_id, access)
    if deal is None:
        if access.own_only:
            raise HTTPException(status_code=404, detail="Сделка не найдена")
        return []
    if deal.crm_client_id is not None:
        contacts = await crm_contacts.contact_list(session, deal.crm_client_id, access)
        if not contacts:
            return contacts
        links = (await session.execute(scope_deals(
            select(BitrixCardContactLink.crm_contact_id, BitrixCardContactLink.position, BitrixCardContactLink.is_primary)
            .join(Deal, Deal.id == BitrixCardContactLink.deal_id)
            .where(
                Deal.id == deal.id,
                Deal.crm_client_id == deal.crm_client_id,
                BitrixCardContactLink.crm_contact_id.in_([contact["id"] for contact in contacts]),
            ),
            access,
        ))).all()
        assignments = {
            contact_id: {"deal_position": position, "deal_is_primary": is_primary}
            for contact_id, position, is_primary in links
        }
        return [{**contact, **assignments.get(contact["id"], {})} for contact in contacts]
    cp = await _counterparty_for_deal(session, deal)
    if cp is None:
        return []
    return (
        await session.execute(
            select(Contact)
            .where(Contact.counterparty_id == cp.id, Contact.branch_id == deal.branch_id)
            .order_by(Contact.is_primary.desc(), Contact.id)
        )
    ).scalars().all()


@router.post("/deals/{deal_id}/contacts", response_model=CrmContactOut | ContactOut, status_code=201)
async def add_contact(
    deal_id: int,
    payload: ContactCreate,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Добавить контакт контрагенту сделки (контрагент создаётся по имени при нужде)."""
    deal = await visible_deal_or_404(session, deal_id, access)
    if deal.crm_client_id is not None:
        from pydantic import ValidationError
        try:
            contact_payload = crm_contacts.CrmContactCreate.model_validate(payload.model_dump())
        except ValidationError:
            raise HTTPException(422, "Проверьте данные контакта и ключ повторного сохранения") from None
        return await crm_contacts.create_contact(session, deal.crm_client_id, access, contact_payload)
    if deal.branch_id is not None:
        raise HTTPException(status_code=422, detail="Добавьте контакт в карточке выбранного филиала: там проверяются версии и принадлежность")
    cp = await _counterparty_for_deal(session, deal, create=True)
    assert cp is not None
    if payload.is_primary:
        await _clear_primary(session, cp.id)
    contact = Contact(
        counterparty_id=cp.id,
        full_name=payload.full_name,
        phone=payload.phone,
        email=payload.email,
        is_primary=payload.is_primary,
    )
    session.add(contact)
    await session.flush()
    await session.commit()
    return contact


@router.get("/chats", response_model=list[ChatOut])
async def list_chats(
    response: Response,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Диалоги для панели «Чаты и дела»: сделки с последним сообщением переписки.

    При ошибке чтения БД возвращаем 503. Недоступность данных не означает,
    что у пользователя нет диалогов.
    """
    from sqlalchemy.exc import OperationalError, ProgrammingError

    visible = scope_chat_deals(select(Deal.id, Deal.number, Deal.counterparty), access).cte("visible_chat_deals")
    unread = and_(Message.direction == "in", Message.read_at.is_(None))
    stats = (
        select(
            Message.deal_id,
            func.max(Message.id).label("latest_id"),
            func.count().filter(unread).label("unread"),
            func.min(Message.created_at).filter(unread).label("waiting_since"),
        )
        .join(visible, visible.c.id == Message.deal_id)
        .group_by(Message.deal_id)
        .cte("visible_chat_stats")
    )
    recent = select(stats.c.latest_id).order_by(stats.c.latest_id.desc()).limit(20)
    query = (
        select(Message, visible.c.number, visible.c.counterparty, stats.c.unread, stats.c.waiting_since)
        .join(stats, stats.c.latest_id == Message.id)
        .join(visible, visible.c.id == stats.c.deal_id)
        .where(or_(stats.c.latest_id.in_(recent), stats.c.unread > 0))
        .order_by(stats.c.latest_id.desc())
    )
    try:
        rows = (await session.execute(query)).all()
    except (OperationalError, ProgrammingError):
        await session.rollback()
        raise HTTPException(
            status_code=503, detail="Не удалось загрузить диалоги. Повторите позже.",
        ) from None
    response.headers["Cache-Control"] = "private, no-store"
    return [
        ChatOut(
            deal_id=message.deal_id, number=number, company=company, last_text=message.text,
            message_id=message.id, channel=message.channel, direction=message.direction, unread=count, waiting_since=oldest,
            created_at=message.created_at,
        )
        for message, number, company, count, oldest in rows
    ]


async def search_chats(
    q: str = Query(min_length=1, max_length=240),
    limit: int = Query(default=20, ge=1, le=50),
    cursor: str | None = Query(default=None, pattern=r"^[01]:[1-9][0-9]{0,9}$"),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
) -> ChatSearchPage:
    from sqlalchemy.exc import OperationalError, ProgrammingError

    try:
        return await search_chat_archive(session, access, q, limit, cursor)
    except (OperationalError, ProgrammingError):
        await session.rollback()
        raise HTTPException(503, "Не удалось выполнить поиск. Повторите позже.") from None


router.add_api_route(
    "/chats/search", search_chats, methods=["GET"], name="search_chats",
    response_model=ChatSearchPage, route_class_override=PrivateNoStoreRoute,
)


@router.patch("/contacts/{contact_id}/primary", response_model=ContactOut)
async def set_primary_contact(
    contact_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Назначить контакт основным (снимая признак с остальных контактов контрагента)."""
    contact = await session.get(Contact, contact_id)
    if contact is None:
        raise HTTPException(status_code=404, detail="Контакт не найден")
    if access.own_only:
        deal = (await session.execute(
            scope_deals(
                select(Deal).where(
                    Deal.counterparty_id == contact.counterparty_id, Deal.crm_client_id.is_(None),
                ), access,
            ).limit(1)
        )).scalars().first()
        if deal is None:
            raise HTTPException(status_code=404, detail="Контакт не найден")
        counterparty = await _counterparty_for_deal(session, deal)
        if counterparty is None or counterparty.id != contact.counterparty_id:
            raise HTTPException(status_code=404, detail="Контакт не найден")
    if contact.branch_id is not None:
        raise HTTPException(status_code=422, detail="Основной контакт филиала меняется в карточке филиала с проверкой версии")
    if contact.counterparty_id is not None:
        await _clear_primary(session, contact.counterparty_id)
    contact.is_primary = True
    await session.commit()
    return contact


@router.get("/deals/{deal_id}/documents", response_model=list[DealDocumentListOut])
async def list_documents(
    deal_id: int,
    response: Response,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Документы сделки и доступность согласования для текущего сотрудника."""
    await visible_deal_or_404(session, deal_id, access)
    response.headers["Cache-Control"] = "private, no-store"
    can_decide = literal(False)
    if has_permission(core, user, "sales.deal.approve"):
        can_decide = and_(
            DealDocument.status == "pending_approval",
            select(Approval.id).where(
                Approval.entity_ref == literal("document:") + cast(DealDocument.id, String),
                Approval.status == "pending",
            ).exists(),
        )
    statement = select(DealDocument, can_decide).where(DealDocument.deal_id == deal_id).order_by(DealDocument.id)
    return [
        DealDocumentListOut.model_validate(doc).model_copy(update={"can_decide": allowed})
        for doc, allowed in (await session.execute(statement)).all()
    ]


async def list_contract_invoice_options(
    deal_id: int, session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    deal = await visible_deal_or_404(session, deal_id, access)
    return await originals.contract_invoice_options(session, deal)


router.add_api_route(
    "/deals/{deal_id}/contract/invoice-options", list_contract_invoice_options,
    methods=["GET"], response_model=ContractInvoiceOptions, route_class_override=PrivateNoStoreRoute,
)


async def _issue_original(core, session, doc, actor):
    if doc.kind == "invoice":
        raise HTTPException(409, "Invoices require explicit ERP preview and issuance payload")
    if not doc.original_html:
        if doc.kind in RESERVES_STOCK:
            doc.valid_until = _utcnow().date() + timedelta(days=int(os.getenv("AIOS_INVOICE_VALID_DAYS", "5")))
        await originals.capture(session, core, doc)
    reserves_stock = doc.kind in RESERVES_STOCK and doc.reserve_mode == "stock"
    if reserves_stock and core.services.stock is None and any(
        line.get("sku_code") for line in doc.snapshot_json["items"]
    ):
        await session.rollback()
        raise HTTPException(503, "Для резервирования товара нужен складской шлюз")
    if doc.supersedes_id and core.services.stock is not None:
        old = await session.get(DealDocument, doc.supersedes_id)
        if old is not None and old.reserve_status == "reserved":
            # Ordering each call separately is insufficient: release(HIGH), then
            # reserve(LOW) can deadlock another invoice reserving LOW + HIGH.
            snapshots = [old.snapshot_json]
            if reserves_stock:
                snapshots.append(doc.snapshot_json)
            await core.services.stock.lock_reservation_items(session, [
                {"sku_code": line["sku_code"], "qty": line["qty"]}
                for snapshot in snapshots for line in ((snapshot or {}).get("items") or [])
                if line.get("sku_code")
            ])
    await originals.mark_issued(session, core, doc, actor)
    if doc.reserve_mode == "on_order":
        doc.reserve_status = "unreserved"
        doc.reserved_at = None
    elif reserves_stock and core.services.stock is not None:
        try:
            reserved = await core.services.stock.reserve(session, [
                {"sku_code": line["sku_code"], "qty": Decimal(line["qty"])}
                for line in doc.snapshot_json["items"] if line.get("sku_code")
            ])
        except ValueError as exc:
            # Replacement may already have released the old reserve. Restore it,
            # the document and its outbox together, before any external posting.
            await session.rollback()
            raise HTTPException(409, str(exc)) from None
        if reserved:
            doc.reserve_status = "reserved"
            doc.reserved_at = _utcnow()
            core.event_bus.emit(session, "sales.stock.reserved", {
                "document_id": doc.id, "deal_id": doc.deal_id, "items": reserved,
                "valid_until": doc.valid_until.isoformat(), "entity_ref": f"deal:{doc.deal_id}",
            })
    await _post_document_to_1c(core, session, doc, doc.snapshot_json["buyer"].get("name", ""))


@router.post("/deals/{deal_id}/invoice-preview")
async def preview_invoice(
    deal_id: int, payload: InvoicePreviewInput,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.preview(session, core, user, access, deal_id, payload)


async def reconcile_invoice_issuance(
    deal_id: int,
    payload: InvoiceIssuanceReconcileIn,
    session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.reconcile(session, core, user, access, deal_id, payload)


router.add_api_route(
    "/deals/{deal_id}/invoice-issuance/reconcile",
    reconcile_invoice_issuance,
    methods=["POST"],
    response_model=InvoiceIssuanceReconcileOut,
    route_class_override=PrivateNoStoreRoute,
    name="reconcile_invoice_issuance",
)


async def preview_invoice_v2(
    deal_id: int, payload: InvoicePreviewV2In,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.preview(
        session, core, user, access, deal_id, payload.command, owner_context=payload.context,
    )


async def issue_invoice_v2(
    deal_id: int, payload: InvoiceIssuanceV2In,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.issue(
        session, core, user, access, deal_id, payload.command, payload.document_id,
        owner_context=payload.context,
    )


async def reconcile_invoice_issuance_v2(
    deal_id: int, payload: InvoiceIssuanceV2In,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.reconcile(
        session, core, user, access, deal_id, payload, owner_context=payload.context,
    )


router.add_api_route(
    "/deals/{deal_id}/invoice-preview-v2", preview_invoice_v2, methods=["POST"],
    route_class_override=PrivateNoStoreRoute, name="preview_invoice_v2",
)
router.add_api_route(
    "/deals/{deal_id}/invoice-issuance-v2", issue_invoice_v2, methods=["POST"],
    route_class_override=PrivateNoStoreRoute, name="issue_invoice_v2",
)
router.add_api_route(
    "/deals/{deal_id}/invoice-issuance-v2/reconcile", reconcile_invoice_issuance_v2, methods=["POST"],
    route_class_override=PrivateNoStoreRoute, name="reconcile_invoice_issuance_v2",
)


async def issue_invoice_v3(
    deal_id: int, payload: InvoiceIssuanceV3In,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.issue(
        session, core, user, access, deal_id, payload.command, payload.document_id,
        owner_context=payload.context, protocol_version=3, follow_up=payload.follow_up,
    )


async def reconcile_invoice_issuance_v3(
    deal_id: int, payload: InvoiceIssuanceV3In,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    return await erp_issuance.reconcile_v3(session, core, user, access, deal_id, payload)


router.add_api_route(
    "/deals/{deal_id}/invoice-issuance-v3", issue_invoice_v3, methods=["POST"],
    response_model=InvoiceIssuanceV3Out, status_code=201,
    route_class_override=PrivateNoStoreRoute, name="issue_invoice_v3",
)
router.add_api_route(
    "/deals/{deal_id}/invoice-issuance-v3/reconcile", reconcile_invoice_issuance_v3, methods=["POST"],
    response_model=InvoiceIssuanceV3ReconcileOut,
    route_class_override=PrivateNoStoreRoute, name="reconcile_invoice_issuance_v3",
)


@router.post("/deals/{deal_id}/documents/{document_id}/reservation", status_code=201)
async def reserve_issued_invoice(
    deal_id: int, document_id: int, payload: LateReservationInput,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    try:
        result = await reserve_later(session, core, user, access, deal_id, document_id, payload)
        await session.commit()
    except Exception as exc:
        await session.rollback()
        if is_retryable_transaction_error(exc):
            raise HTTPException(409, TRANSACTION_RETRY_DETAIL.copy()) from exc
        raise
    return JSONResponse(result, status_code=200 if result["replayed"] else 201)


async def reconcile_issued_invoice_reservation(
    deal_id: int, document_id: int, payload: LateReservationInput, request: Request,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    if request.query_params:
        await session.rollback()
        raise HTTPException(422, "Reservation reconciliation does not accept query parameters")
    return await reconcile_later(session, core, user, access, deal_id, document_id, payload)


router.add_api_route(
    "/deals/{deal_id}/documents/{document_id}/reservation/reconcile",
    reconcile_issued_invoice_reservation,
    methods=["POST"],
    response_model=LateReservationReconcileOut,
    route_class_override=PrivateNoStoreRoute,
    name="reconcile_late_reservation",
)


@router.post("/deals/{deal_id}/documents/{document_id}/reservation-preview")
async def preview_issued_invoice_reservation(
    deal_id: int, document_id: int, payload: LateReservationPreviewInput,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    result = await preview_later(session, core, user, access, deal_id, document_id, payload)
    return JSONResponse(result, headers={"Cache-Control": "private, no-store"})


@router.post("/deals/{deal_id}/documents", response_model=DocumentOut | dict, status_code=201)
async def create_document(
    deal_id: int, payload: InvoiceCreate | DocumentCreate,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Invoices use explicit ERP issue; other document kinds retain their contract."""
    if isinstance(payload, InvoiceCreate):
        result = await erp_issuance.issue(session, core, user, access, deal_id, payload)
        return JSONResponse(result, status_code=200 if result["replayed"] else 201)
    deal = await visible_deal_or_404(session, deal_id, access)
    await originals.lock_deal(session, deal_id)
    # Omit default stock from the key hash to preserve pre-mode request replays.
    request = {"deal_id": deal_id, "operation": "create", **payload.model_dump(mode="json", exclude={"reserve_mode"})}
    if payload.expected_invoice_review is None:
        request.pop("expected_invoice_review")
    if request["contract_invoice"] is None:
        request.pop("contract_invoice")
    if request["contract_date"] is None:
        request.pop("contract_date")
    if payload.reserve_mode != "stock":
        request["reserve_mode"] = payload.reserve_mode
    repeated = await originals.retry_document(session, payload.request_key, request)
    if repeated:
        return repeated
    existing = (await session.execute(select(DealDocument).where(
        DealDocument.deal_id == deal_id, DealDocument.kind == payload.kind,
    ))).scalars().first()
    if existing:
        raise HTTPException(409, "Документ уже существует; используйте явную новую версию")
    doc = DealDocument(deal_id=deal_id, kind=payload.kind,
                       number=f"{DOC_NUMBER_PREFIX[payload.kind]}-{deal.number}",
                       terms_json={"reserve_mode": payload.reserve_mode,
                                   **({"contract_invoice": request["contract_invoice"]}
                                      if payload.contract_invoice else {}),
                                   **({"contract_date": request["contract_date"]} if payload.contract_date else {})},
                       request_key=payload.request_key, request_hash=originals.digest(request))
    session.add(doc)
    await originals.flush_document(session)
    if payload.kind in REQUIRES_APPROVAL:
        await _submit_contract_for_approval(
            core, session, doc, deal, user.username, expected_invoice_review=payload.expected_invoice_review,
        )
    else:
        await _issue_original(core, session, doc, user.username)
    await session.commit()
    return doc


@router.post("/documents/{doc_id}/revision", response_model=DocumentOut, status_code=201)
async def revise_document(
    doc_id: int, payload: DocumentRevision,
    session: AsyncSession = Depends(get_session), core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    old = await originals.locked_document(session, doc_id, access)
    if payload.reserve_mode == "on_order" and old.kind != "invoice":
        raise HTTPException(422, "Режим «под заказ» доступен только для счёта")
    if payload.contract_invoice is not None and old.kind != "contract":
        raise HTTPException(422, "Счёт как основание выбирается только для договора")
    if payload.contract_date is not None and old.kind != "contract":
        raise HTTPException(422, "Дата договора доступна только для договора")
    request = {"document_id": doc_id, "operation": "revision", **payload.model_dump(mode="json", exclude={"reserve_mode"})}
    if request["contract_invoice"] is None:
        request.pop("contract_invoice")
    if request["contract_date"] is None:
        request.pop("contract_date")
    if payload.reserve_mode is not None:
        request["reserve_mode"] = payload.reserve_mode
    repeated = await originals.retry_document(session, payload.request_key, request)
    if repeated:
        return repeated
    if old.status not in {"issued", "posted", "paid", "cancelled", "rejected"} or old.superseded_by_id:
        raise HTTPException(409, "Новая версия доступна для последнего выпущенного или отклонённого документа")
    target = old
    if old.status == "rejected" and old.supersedes_id:
        target = await session.get(DealDocument, old.supersedes_id)
        if target.superseded_by_id:
            raise HTTPException(409, "Исходная версия уже заменена")
    children = (await session.execute(select(DealDocument).where(
        DealDocument.supersedes_id == target.id, DealDocument.status != "rejected",
    ))).scalars().all()
    if children:
        raise HTTPException(409, "Новая версия уже подготовлена")
    version = (await session.scalar(select(func.max(DealDocument.version)).where(
        DealDocument.deal_id == old.deal_id, DealDocument.kind == old.kind,
    ))) + 1
    doc = DealDocument(deal_id=old.deal_id, kind=old.kind, version=version,
        number=old.number, amount=old.amount, supersedes_id=target.id,
        template_id=old.template_id, payment_terms=old.payment_terms, delivery_terms=old.delivery_terms,
        terms_json={"custom": (old.terms_json or {}).get("custom", {}),
                    "reserve_mode": payload.reserve_mode if payload.reserve_mode is not None else old.reserve_mode,
                    **({"contract_invoice": request["contract_invoice"]} if payload.contract_invoice else {}),
                    **({"contract_date": request["contract_date"]} if payload.contract_date else {})},
        replacement_reason=payload.reason.strip(), request_key=payload.request_key,
        request_hash=originals.digest(request))
    session.add(doc)
    await originals.flush_document(session)
    doc.number = f"{old.number.split('-v')[0][:42]}-v{version}-{doc.id}"
    core.event_bus.emit(session, "sales.document.revision_created", {
        "document_id": doc.id, "supersedes_id": old.id, "version": doc.version,
        "reason": doc.replacement_reason, "by": user.username, "entity_ref": f"deal:{doc.deal_id}",
    })
    await session.commit()
    return doc


@router.patch("/documents/{doc_id}/draft", response_model=DocumentOut)
async def update_document_draft(
    doc_id: int, payload: DocumentDraftUpdate, session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    doc = await originals.locked_document(session, doc_id, access)
    if doc.status != "draft" or doc.original_html:
        raise HTTPException(409, "Редактируется только черновик; для выпущенного документа нужна новая версия")
    data = payload.model_dump(mode="json", exclude_unset=True)
    expected = data.pop("expected_edit_token", None)
    if expected is None:
        raise HTTPException(428, "Откройте актуальную версию черновика перед сохранением")
    from modules.sales.schemas import document_draft_token
    if expected != document_draft_token(doc.id, doc.payment_terms, doc.delivery_terms, doc.contract_invoice,
                                        doc.contract_date):
        raise HTTPException(409, "Условия черновика изменились; обновите документ")
    if "contract_invoice" in data and doc.kind != "contract":
        raise HTTPException(422, "Счёт как основание выбирается только для договора")
    if "contract_date" in data and doc.kind != "contract":
        raise HTTPException(422, "Дата договора доступна только для договора")
    changes = {key: {"before": getattr(doc, key), "after": value}
               for key, value in data.items() if getattr(doc, key) != value}
    for key, change in changes.items():
        if key in {"contract_invoice", "contract_date"}:
            terms = dict(doc.terms_json or {})
            if change["after"] is None:
                terms.pop(key, None)
            else:
                terms[key] = change["after"]
            doc.terms_json = terms
        else:
            setattr(doc, key, change["after"])
    if changes:
        ownership = await session.get(DealOwnership, doc.deal_id)
        session.add(AuditLog(actor=user.username, action="sales.document.draft_updated",
                             entity_ref=f"sales:document:{doc.id}", detail={"schema_version": 1,
                             "deal_id": doc.deal_id, "document_number": doc.number,
                             "document_version": doc.version,
                             "organization_id": ownership.organization_id if ownership else None,
                             "changes": changes}))
    await session.commit()
    return doc


@router.get("/documents/{doc_id}/field-history")
async def document_field_history(
    doc_id: int, response: Response, before_id: int | None = Query(default=None, ge=1),
    limit: int = Query(default=50, ge=1, le=100),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    audit_match = [
        AuditLog.action == "sales.document.draft_updated",
        AuditLog.entity_ref == f"sales:document:{doc_id}",
    ]
    if before_id is not None:
        audit_match.append(AuditLog.id < before_id)
    # Read ownership and audit rows together. The outer join keeps an accessible
    # document with no history distinct from an inaccessible document.
    query = scope_deals(
        select(DealDocument.id, AuditLog)
        .join(Deal, Deal.id == DealDocument.deal_id)
        .outerjoin(AuditLog, and_(*audit_match))
        .where(DealDocument.id == doc_id),
        access,
    )
    history = (await session.execute(query.order_by(AuditLog.id.desc()).limit(limit + 1))).all()
    if not history:
        raise HTTPException(404, "Документ не найден")
    rows = [row for _, row in history if row is not None]
    page = rows[:limit]
    response.headers["Cache-Control"] = "private, no-store"
    return {"document_id": doc_id, "items": [{"id": row.id, "actor": row.actor,
            "changed_at": row.ts, "document_number": row.detail.get("document_number"),
            "document_version": row.detail.get("document_version"),
            "organization_id": row.detail.get("organization_id"),
            "changes": row.detail.get("changes", {})} for row in page],
            "next_before_id": page[-1].id if len(rows) > limit else None}


@router.post("/documents/{doc_id}/issue", response_model=DocumentOut | dict)
async def issue_document(
    doc_id: int, payload: dict | None = None,
    session: AsyncSession = Depends(get_session), core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    # Discover without a row lock: ERP issue acquires org before deal/document.
    discovered = await session.get(DealDocument, doc_id)
    if discovered is None:
        raise HTTPException(404, "Документ не найден")
    await visible_deal_or_404(session, discovered.deal_id, access)
    if discovered.kind == "invoice":
        try:
            command = InvoiceIssueInput.model_validate(payload or {})
        except ValidationError as exc:
            raise HTTPException(422, exc.errors(include_context=False)) from exc
        result = await erp_issuance.issue(session, core, user, access, discovered.deal_id, command, doc_id)
        return JSONResponse(result)
    doc = await originals.locked_document(session, doc_id, access)
    if doc.original_html and doc.status in {"posted", "paid", "pending_approval"}:
        return doc
    if doc.status != "draft":
        raise HTTPException(409, "Документ не является черновиком")
    if doc.kind == "contract":
        deal = await session.get(Deal, doc.deal_id)
        await _submit_contract_for_approval(core, session, doc, deal, user.username)
    else:
        await _issue_original(core, session, doc, user.username)
    await session.commit()
    return doc


@router.post("/documents/{doc_id}/decide", response_model=DocumentOut)
async def decide_document(
    doc_id: int, payload: DocumentDecision,
    core: Core = Depends(get_core), session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.approve")),
    access: DealAccess = Depends(get_deal_access),
):
    doc = await originals.locked_document(session, doc_id, access)
    if doc.status != "pending_approval":
        raise HTTPException(409, "Документ не на согласовании")
    approval = (await session.execute(select(Approval).where(
        Approval.entity_ref == f"document:{doc_id}", Approval.status == "pending",
    ))).scalars().first()
    if approval is None:
        raise HTTPException(409, "Нет действующего согласования документа")
    if payload.approved:
        foreign_invoice = None
        originals.original(doc)  # A legacy candidate must be prepared again explicitly.
        if doc.kind == "contract":
            from modules.sales.party_identity import party_for_contract

            selection = doc.contract_invoice
            try:
                pair = originals.contract_invoice_reference(doc)
                party = doc.snapshot_json.get("party")
                if selection is not None and pair != (selection["document_id"], selection["version"]):
                    raise ValueError("Contract invoice pair does not match the selected version")
                if pair is not None and (not isinstance(party, dict) or type(party.get("legal_entity_id")) is not int):
                    raise ValueError("The bound contract has no buyer identity")
            except (KeyError, TypeError, ValueError) as exc:
                raise HTTPException(409, "Основание согласованной версии договора повреждено") from exc
            if pair is not None:
                deal = await session.get(Deal, doc.deal_id, populate_existing=True)
                buyer = await party_for_contract(session, deal)
                if buyer.id != party.get("legal_entity_id") or deal.branch_id != party.get("branch_id"):
                    raise HTTPException(409, "Покупатель сделки изменился; подготовьте новую редакцию договора")
                if (buyer.unp or None) != (party.get("legal_entity_unp") or None):
                    raise HTTPException(409, "УНП покупателя изменился. Проверьте счёт и подготовьте новую редакцию договора")
                invoice_snapshot = await originals.contract_erp_invoice_snapshot(
                    session, deal, buyer, selection, reviewed_pair=pair,
                )
                if originals.foreign_service_invoice(invoice_snapshot):
                    if (doc.snapshot_json.get("currency") != invoice_snapshot["currency"]
                            or doc.amount != Decimal(invoice_snapshot["amount"])):
                        raise HTTPException(409, "Сумма или валюта договора изменились. Подготовьте новую редакцию.")
                    foreign_invoice = await session.get(DealDocument, pair[0])
                    try:
                        originals.require_same_package_parties(foreign_invoice, doc)
                    except (ValueError, KeyError, TypeError, AttributeError) as exc:
                        raise HTTPException(409, "Стороны договора отличаются от оригинала счёта") from exc
        await _issue_original(core, session, doc, user.username)
        if foreign_invoice is not None:
            await _save_document_package(session, foreign_invoice, doc, user.username, core.event_bus)
    else:
        doc.status = "rejected"
        core.event_bus.emit(session, "sales.document.rejected", {
            "document_id": doc.id, "deal_id": doc.deal_id, "kind": doc.kind,
            "number": doc.number, "entity_ref": f"deal:{doc.deal_id}",
        })
    await core.services.approvals.decide(session, approval, payload.approved, user.username)
    await session.commit()
    return doc


# ──────────────────────── Договор по шаблону (SALES-53) ────────────────────────

# Плейсхолдеры тела шаблона: {{seller.name}}, {{buyer.unp}}, {{items}}, {{total}}, …
_PLACEHOLDER = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")


def _seller_requisites(core: Core) -> dict[str, str]:
    """Реквизиты своей организации (продавца) из конфига (ТЗ C.5, не shared-схема)."""
    c = core.config
    return {
        "name": c.seller_name, "unp": c.seller_unp, "address": c.seller_address,
        "director": c.seller_director, "phone": c.seller_phone, "email": c.seller_email,
        # банковские реквизиты продавца → строка «р/с … в банке …» в счёте (_req_line)
        "account": c.seller_account, "bank": c.seller_bank, "bik": c.seller_bik,
    }


# Лого — предел размера data-URI (~1.4МБ base64 ≈ 1МБ исходного файла): печатная форма
# должна оставаться лёгкой (лого встраивается в HTML целиком, без диска/CDN).
_LOGO_MAX_LEN = 1_400_000


async def _current_branding(session: AsyncSession) -> CompanyBranding | None:
    """Текущий блок факсимиле продавца (лого/печать/подпись) — singleton-строка id=1."""
    return await session.get(CompanyBranding, 1)


def _branding_out(row: CompanyBranding | None) -> BrandingOut:
    return BrandingOut(logo_data_url=row.logo_data_url if row else None)


def _seller_with_facsimile(core: Core, branding: CompanyBranding | None) -> dict:
    """Реквизиты продавца + факсимиле (лого/печать/подпись) для печатных форм."""
    seller = _seller_requisites(core)
    seller["logo_data_url"] = (branding.logo_data_url if branding else None) or ""
    seller["stamp_data_url"] = None
    seller["signature_data_url"] = None
    return seller


@router.get("/branding", response_model=BrandingOut)
async def get_branding(
    session: AsyncSession = Depends(get_session),
    _: object = Depends(require_permission("sales.deal.read")),
):
    """Факсимиле продавца для печатных форм: лого/печать/подпись (honest-empty — None, не 404)."""
    return _branding_out(await _current_branding(session))


@router.put("/branding", response_model=BrandingOut)
async def put_branding(
    payload: BrandingIn,
    session: AsyncSession = Depends(get_session),
    _: object = Depends(require_permission("sales.deal.write")),
):
    """Загрузить/заменить факсимиле продавца (лого/печать/подпись) — частичное обновление.
    Клиент кодирует файл в data-URI (FileReader) — сервер multipart не принимает (в проекте
    нет паттерна загрузки бинарных файлов). Обновляются только переданные (не None) поля.
    """
    if payload.stamp_data_url is not None or payload.signature_data_url is not None:
        raise HTTPException(403, "Подпись и печать настраивает директор выбранного юрлица.")
    updates = {"logo_data_url": payload.logo_data_url}
    for value in updates.values():
        if not value.startswith("data:image/"):
            raise HTTPException(status_code=422, detail="Ожидается data-URI изображения (data:image/...)")
        if len(value) > _LOGO_MAX_LEN:
            raise HTTPException(status_code=422, detail="Файл слишком большой (лимит ~1 МБ)")
    row = await session.get(CompanyBranding, 1)
    if row is None:
        row = CompanyBranding(id=1, **updates)
        session.add(row)
    else:
        for k, v in updates.items():
            setattr(row, k, v)
    await session.commit()
    return _branding_out(row)


async def _buyer_requisites(
    session: AsyncSession, core: Core, deal: Deal, unp: str
) -> dict[str, str]:
    """Реквизиты покупателя: из ЕГР по УНП (graceful) + обогащение Counterparty.unp.

    Реестр выключен или УНП не найден → минимум из сделки (вводится вручную). Имя
    контрагента в Counterparty не перезатираем (связь сделки — по имени). Внешний
    вызов реестра делаем ДО создания контрагента, чтобы не держать открытую запись/блок
    в БД на время сетевого запроса в ЕГР.
    """
    if deal.crm_client_id is not None and deal.counterparty_id is None:
        confirmed = await party_for_contract(session, deal)
        if unp and unp != confirmed.unp:
            raise HTTPException(409, "УНП расходится с подтверждённым покупателем сделки")
        return {"name": confirmed.legal_name or confirmed.name, "unp": confirmed.unp or ""}
    info = None
    if unp and core.services.registry is not None:
        info = await core.services.registry.lookup(unp)
    cp = await _counterparty_for_deal(session, deal, create=True)
    buyer = {"name": deal.counterparty, "unp": unp or (cp.unp if cp else "") or ""}
    if info:
        buyer.update({k: str(v) for k, v in info.items() if v})
    if cp is not None and unp:
        cp.unp = cp.unp or unp
    return buyer


async def _contract_items(session: AsyncSession, deal_id: int) -> list[str]:
    """Строки спецификации договора из позиций сделки (title — qty unit)."""
    rows = (
        await session.execute(
            select(DealItem, Sku)
            .join(Sku, Sku.id == DealItem.sku_id, isouter=True)
            .where(DealItem.deal_id == deal_id)
            .order_by(DealItem.id)
        )
    ).all()
    lines = []
    for item, sku in rows:
        title = sku.title if sku else f"позиция #{item.sku_id}"
        unit = sku.unit if sku else "шт"
        lines.append(f"{title} — {item.qty} {unit}")
    return lines


def _render_contract(body: str, ctx: dict[str, str], facsimile: str = "") -> str:
    """Подставить плейсхолдеры {{key}} (плоские ключи seller.name/buyer.unp/…).

    ``facsimile`` — хвостовой блок подписей/печати, добавляется ПОСЛЕ тела договора
    (пусто, если факсимиле не загружено) — единый источник факсимиле на договоре.

    Значения ctx (реквизиты покупателя, условия оплаты/доставки, наименования) —
    недоверенный свободный текст → экранируем через _esc (как все прочие печатные формы),
    иначе stored-XSS: `<script>` в payment_terms/counterparty исполнится в сессии
    согласующего при открытии договора (PLATFORM #2). Тело шаблона (body) доверенное.
    """
    return _PLACEHOLDER.sub(lambda m: _esc(ctx.get(m.group(1), "")), body) + facsimile


def _contract_facsimile_block(seller: dict) -> str:
    """Стандартный хвост договора «Поставщик [подпись][печать] / Покупатель [подпись]».

    Рисуется только если у продавца есть подпись или печать — иначе честно пусто
    (живые подписи ставят вручную). Стили инлайновые: тело договора — произвольный шаблон.
    """
    sig, stamp = seller.get("signature_data_url"), seller.get("stamp_data_url")
    if not sig and not stamp:
        return ""
    sig_img = (
        f'<img src="{_esc(sig)}" alt="подпись" style="max-height:44px;max-width:150px">' if sig else ""
    )
    stamp_img = (
        f'<img src="{_esc(stamp)}" alt="печать" '
        'style="max-height:120px;max-width:150px;opacity:.85;margin-left:8px">'
        if stamp
        else ""
    )
    director = _esc(seller.get("director", ""))
    position = _esc(seller.get("signature_position", ""))
    return (
        '<div style="display:flex;gap:60px;margin-top:36px;font-family:Arial,sans-serif;font-size:13px">'
        '<div><div style="font-weight:700;margin-bottom:4px">Поставщик</div>'
        f'<div style="height:78px;display:flex;align-items:flex-end">{sig_img}{stamp_img}</div>'
        f'<div style="border-top:1px solid #000;padding-top:3px;width:220px">{position} {director}</div></div>'
        '<div><div style="font-weight:700;margin-bottom:4px">Покупатель</div>'
        '<div style="height:78px"></div>'
        '<div style="border-top:1px solid #000;padding-top:3px;width:220px">&nbsp;</div></div>'
        "</div>"
    )


# ──────────────────────── Счёт по шаблону (печатная форма sales-invoice-template.html) ────────────────────────

_INVOICE_VAT_RATE = Decimal("20")  # % — как в шаблоне (vatRate=20)


def _invoice_line(qty: Decimal, price: Decimal) -> tuple[Decimal, Decimal, Decimal]:
    """Построчный расчёт счёта → (нетто, НДС, всего-с-НДС), округление по копейке.

    Единый источник истины для печатной формы (``_render_invoice``) и суммы документа
    (``_invoice_gross``) — чтобы дебиторка/1С совпадали со счётом клиента до копейки.
    """
    net = (qty * price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    vat = (net * _INVOICE_VAT_RATE / 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    total = (net + vat).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return net, vat, total


def _invoice_gross(items: list[dict]) -> Decimal:
    """Сумма счёта С НДС (грандтотал) — построчно, идентично печатной форме."""
    return sum(
        (_invoice_line(Decimal(str(it["qty"])), Decimal(str(it["price"])))[2] for it in items),
        Decimal("0"),
    )


async def _invoice_items(session: AsyncSession, deal_id: int) -> list[dict]:
    """Позиции счёта с подтверждённой ценой строки; история клиента её не меняет."""
    rows = (
        await session.execute(
            select(DealItem, Sku)
            .join(Sku, Sku.id == DealItem.sku_id, isouter=True)
            .where(DealItem.deal_id == deal_id)
            .order_by(DealItem.id)
        )
    ).all()
    items = []
    for item, sku in rows:
        name = sku.title if sku else f"позиция #{item.sku_id}"
        unit = sku.unit if sku else "шт"
        price = item.unit_price
        if price is None or not price.is_finite() or price < 0:
            raise HTTPException(422, "Для счёта подтвердите неотрицательную цену каждой позиции")
        items.append({"name": name, "qty": item.qty, "unit": unit, "price": price})
    return items


def _money(n: Decimal) -> str:
    return f"{n:,.2f}".replace(",", " ")


def _esc(v: object) -> str:
    """HTML-экранирование значения для печатных форм (счёт/договор): наименования SKU,
    реквизиты покупателя из ЕГР/terms_json, номер документа — недоверенные данные,
    попадают в HTMLResponse под сессией → без escape это stored XSS."""
    return html.escape(str(v))


def _req_line(p: dict) -> str:
    """Строка реквизитов «Наименование, УНП …, адрес, тел., р/с … в банке … БИК …» (честный минимум при пропусках)."""
    parts = [f"<b>{_esc(p.get('name', ''))}</b>"]
    if p.get("unp"):
        parts.append(f"УНП {_esc(p['unp'])}")
    if p.get("address"):
        parts.append(_esc(p["address"]))
    if p.get("phone"):
        parts.append(f"тел.: {_esc(p['phone'])}")
    if p.get("account"):
        bank = f" в банке {_esc(p['bank'])}" if p.get("bank") else ""
        bik = f" БИК {_esc(p['bik'])}" if p.get("bik") else ""
        parts.append(f"р/с {_esc(p['account'])}{bank}{bik}")
    return ", ".join(parts)


def _facsimile_sig(seller: dict) -> str:
    """Факсимиле подписи руководителя над линией «подпись» — пусто, если не загружено."""
    url = seller.get("signature_data_url")
    return f'<img class="sig" src="{_esc(url)}" alt="подпись">' if url else ""


def _facsimile_stamp(seller: dict) -> str:
    """Полупрозрачный overlay печати возле блока подписей — пусто, если не загружено."""
    url = seller.get("stamp_data_url")
    return f'<img class="stamp" src="{_esc(url)}" alt="печать">' if url else ""


def _render_invoice(
    doc: DealDocument, deal: Deal | None, seller: dict, buyer: dict, items: list[dict]
) -> str:
    """Печатная форма «Счёт-протокол на оплату» — вёрстка 1:1 с sales-invoice-template.html."""
    date_str = doc.created_at.strftime("%d.%m.%Y") if doc.created_at else ""
    rows_html, grand, vat_sum = [], Decimal("0"), Decimal("0")
    for i, it in enumerate(items, start=1):
        qty, price = Decimal(str(it["qty"])), Decimal(str(it["price"]))
        if it.get("total") is not None:
            net, vat, total = (Decimal(it[key]) for key in ("net", "tax", "total"))
        else:
            net, vat, total = _invoice_line(qty, price)
        grand += total
        vat_sum += vat
        rows_html.append(
            "<tr>"
            f'<td class="c">{i}</td><td>{_esc(it["name"])}</td><td class="c">{qty}</td>'
            f'<td class="c">{_esc(it["unit"])}</td><td class="r">{_money(price)}</td><td class="r">{_money(net)}</td>'
            f'<td class="c">{_INVOICE_VAT_RATE}%</td><td class="r">{_money(vat)}</td><td class="r">{_money(total)}</td>'
            "</tr>"
        )
    validity_text = (
        f"Счёт действителен до {doc.valid_until:%d.%m.%Y} включительно."
        if doc.valid_until else "Срок действия счёта не указан."
    )
    order_no = deal.number if deal else ""
    return f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<title>Счёт-протокол на оплату № {_esc(doc.number)}</title>
<style>
  :root{{--ink:#0f172a;--muted:#475569;--line:#0f172a;--soft:#64748b;--paper:#fff;--font:"Arial","Segoe UI",system-ui,sans-serif;}}
  *{{box-sizing:border-box;margin:0;padding:0}}
  body{{font-family:var(--font);background:#fff;color:var(--ink);font-size:13px;line-height:1.35}}
  .sheet{{background:var(--paper);max-width:820px;margin:0 auto;padding:34px 40px 40px}}
  h1{{text-align:center;font-size:16px;font-weight:800;margin:6px 0 16px}}
  .party{{display:flex;gap:10px;font-size:12px;margin-bottom:9px;line-height:1.4}}
  .party .lbl{{font-weight:700;flex-shrink:0;width:78px}}
  table.doc{{width:100%;border-collapse:collapse;margin:14px 0 4px;font-size:12px}}
  table.doc th,table.doc td{{border:1px solid var(--line);padding:5px 7px;vertical-align:middle}}
  table.doc th{{font-weight:700;text-align:center;font-size:11px;background:#f3f5f8}}
  table.doc td.c{{text-align:center}}table.doc td.r{{text-align:right;white-space:nowrap}}
  table.doc tfoot td{{font-weight:800;border:none;text-align:right;padding-top:7px}}
  table.doc tfoot td.lbl{{text-align:right}}
  .sums{{margin:8px 0 4px;font-size:12.5px}}
  .sums .row{{margin:3px 0}}
  .order{{margin:12px 0;font-size:12.5px}}
  .sign{{display:flex;gap:50px;margin-top:26px;font-size:12px;position:relative}}
  .sign .role{{font-weight:700;width:110px}}
  .sign .line{{flex:1;max-width:230px}}
  .sign .ln{{border-bottom:1px solid var(--ink);height:20px;position:relative}}
  .sign .ln .nm{{position:absolute;right:6px;bottom:2px;font-weight:700}}
  .sign .ln .sig{{position:absolute;left:8px;bottom:1px;max-height:42px;max-width:150px}}
  .sign .cap{{font-size:9.5px;color:var(--soft);text-align:center;margin-top:2px}}
  .stamp{{position:absolute;left:150px;top:-18px;opacity:.85;max-width:150px;max-height:150px;pointer-events:none}}
  .terms{{margin-top:20px;font-size:11px;line-height:1.5}}
  .terms .b{{font-weight:700}}
  .logo{{margin-bottom:14px}}
  .logo img{{max-height:60px;max-width:260px}}
  @media print{{@page{{size:A4;margin:14mm}}}}
</style>
</head>
<body>
<div class="sheet">
  {f'<div class="logo"><img src="{_esc(seller.get("logo_data_url"))}" alt="{_esc(seller.get("name", ""))}"></div>' if seller.get("logo_data_url") else ""}
  <h1>Счёт-протокол на оплату № {_esc(doc.number)} от {date_str}</h1>
  {'<div class="order"><b>Под заказ — товар не зарезервирован</b></div>' if doc.reserve_mode == "on_order" else ""}
  <div class="party"><div class="lbl">Поставщик:</div><div class="body">{_req_line(seller)}</div></div>
  <div class="party"><div class="lbl">Покупатель:</div><div class="body">{_req_line(buyer)}</div></div>
  <table class="doc">
    <thead><tr>
      <th style="width:26px">№</th><th>Товары (работы, услуги)</th><th style="width:62px">Кол-во</th>
      <th style="width:52px">Ед. изм.</th><th style="width:70px">Цена</th><th style="width:80px">Стоимость</th>
      <th style="width:54px">Ставка НДС</th><th style="width:74px">Сумма НДС</th><th style="width:84px">Всего с НДС</th>
    </tr></thead>
    <tbody>{"".join(rows_html)}</tbody>
    <tfoot><tr><td colspan="8" class="lbl">Итого с НДС:</td><td class="r">{_money(grand)}</td></tr></tfoot>
  </table>
  <div class="sums">
    <div class="row">Сумма НДС: <b>{money_words(vat_sum)}</b></div>
    <div class="row">Всего к оплате сумма с НДС: <b>{money_words(grand)}</b></div>
  </div>
  <div class="order">Оплата по заказу клиента № {_esc(order_no)}</div>
  <div class="sign">
    <div class="role">Руководитель</div>
    <div class="line"><div class="ln">{_facsimile_sig(seller)}</div><div class="cap">подпись</div></div>
    <div class="line"><div class="ln"><span class="nm">{_esc(seller.get("director", ""))}</span></div><div class="cap">расшифровка подписи</div></div>
    {_facsimile_stamp(seller)}
  </div>
  <div class="sign">
    <div class="role">Бухгалтер</div>
    <div class="line"><div class="ln"></div><div class="cap">подпись</div></div>
    <div class="line"><div class="ln"></div><div class="cap">расшифровка подписи</div></div>
  </div>
  <div class="terms">
    <div class="b">{validity_text}</div>
    Отгрузка товара клиенту при самовывозе осуществляется только при наличии следующих документов:<br>
    1. Подписанный Счёт-протокол с синей печатью<br>
    2. — если товар получает ИП — копия свидетельства о регистрации<br>
    &nbsp;&nbsp;&nbsp;— если товар получает Директор — копия приказа о назначении<br>
    &nbsp;&nbsp;&nbsp;— если товар получает доверенное лицо — доверенность на получение ТМЦ и путевой лист (при необходимости).<br>
    <span class="b">Без документов товар со склада не выдаётся!</span>
  </div>
</div>
</body>
</html>"""


async def _submit_contract_for_approval(
    core: Core,
    session: AsyncSession,
    doc: DealDocument,
    deal: Deal,
    requested_by: str,
    extra_event: dict | None = None,
    *,
    expected_invoice_review: str | None = None,
) -> None:
    """Договор → на согласование юристу (ч.4) + событие ``sales.document.created``.

    Общий путь для обоих способов создания договора: универсального
    ``POST /documents`` и ``POST /deals/{id}/contract`` (SALES-53) — чтобы маршрут
    согласования и форма события не разъезжались.
    """
    await originals.capture(session, core, doc, expected_invoice_review=expected_invoice_review)
    doc.status = "pending_approval"
    await core.services.approvals.request(
        session,
        "deal.contract",
        f"document:{doc.id}",
        f"{deal.number} — {DOC_TITLES['contract']} ({deal.counterparty})",
        requested_by,
    )
    payload = {
        "document_id": doc.id,
        "deal_id": deal.id,
        "kind": "contract",
        "number": doc.number,
        "entity_ref": f"deal:{deal.id}",
    }
    if extra_event:
        payload.update(extra_event)
    core.event_bus.emit(session, "sales.document.created", payload)


@router.get("/contract-templates", response_model=list[ContractTemplateOut])
async def list_contract_templates(
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Активные шаблоны договора для окна «Подготовить договор» (SALES-53)."""
    return (
        await session.execute(
            select(ContractTemplate)
            .where(ContractTemplate.is_active.is_(True))
            .order_by(ContractTemplate.name)
        )
    ).scalars().all()


@router.post("/contract-templates", response_model=ContractTemplateOut, status_code=201)
async def create_contract_template(
    payload: ContractTemplateCreate,
    session: AsyncSession = Depends(get_session),
    _: object = Depends(require_permission("sales.deal.write")),
):
    """Завести/сидировать шаблон договора (SALES-53)."""
    tpl = ContractTemplate(code=payload.code, name=payload.name, body=payload.body)
    session.add(tpl)
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        raise HTTPException(status_code=409, detail="Шаблон с таким кодом уже есть")
    return tpl


@router.post("/deals/{deal_id}/contract", response_model=DocumentOut, status_code=201)
async def prepare_contract(
    deal_id: int,
    payload: ContractPrepareIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """SALES-53: подготовить договор по шаблону + реквизиты покупателя по УНП.

    Реквизиты покупателя подтягиваются из ЕГР по УНП (graceful при выкл реестра),
    Counterparty обогащается УНП, условия частично предзаполнены из сделки. Договор
    создаётся как DealDocument(kind=contract) и уходит на согласование; локальный выпуск
    выполняется после одобрения (/documents/{id}/decide), поэтому шлюз 1С здесь не требуется.
    """
    deal = await visible_deal_or_404(session, deal_id, access)
    await originals.lock_deal(session, deal_id)
    request = {"deal_id": deal_id, "operation": "contract", **payload.model_dump(mode="json")}
    if payload.expected_invoice_review is None:
        request.pop("expected_invoice_review")
    if request["contract_invoice"] is None:
        request.pop("contract_invoice")
    if request["contract_date"] is None:
        request.pop("contract_date")
    repeated = await originals.retry_document(session, payload.request_key, request)
    if repeated:
        return repeated
    tpl = (
        await session.execute(
            select(ContractTemplate).where(
                ContractTemplate.code == payload.template_code,
                ContractTemplate.is_active.is_(True),
            )
        )
    ).scalars().first()
    if tpl is None:
        raise HTTPException(status_code=404, detail="Шаблон договора не найден")
    # один активный договор на сделку: номер ДГ-{deal} не уникален в БД, дубль создал бы
    # два договора с одинаковым номером (отклонённый можно перевыставить).
    existing = (
        await session.execute(
            select(DealDocument).where(
                DealDocument.deal_id == deal_id,
                DealDocument.kind == "contract",
            )
        )
    ).scalars().first()
    if existing is not None:
        raise HTTPException(status_code=409, detail="Договор по сделке уже подготовлен")

    buyer = await _buyer_requisites(session, core, deal, payload.unp.strip())
    doc = DealDocument(
        deal_id=deal_id,
        kind="contract",
        number=f"{DOC_NUMBER_PREFIX['contract']}-{deal.number}",
        amount=deal.amount,
        request_key=payload.request_key, request_hash=originals.digest(request),
        template_id=tpl.id,
        payment_terms=payload.payment_terms or None,
        delivery_terms=payload.delivery_terms or None,
        terms_json={"buyer": buyer, "custom": payload.terms or {},
                    **({"contract_invoice": request["contract_invoice"]} if payload.contract_invoice else {}),
                    **({"contract_date": request["contract_date"]} if payload.contract_date else {})},
    )
    session.add(doc)
    await originals.flush_document(session)
    await _submit_contract_for_approval(
        core, session, doc, deal, user.username,
        extra_event={"template": tpl.code, "buyer_unp": buyer.get("unp", "")},
        expected_invoice_review=payload.expected_invoice_review,
    )
    await session.commit()
    return doc


async def _invoice_html(session: AsyncSession, doc: DealDocument, seller: dict) -> str:
    return originals.original(doc)


async def _contract_html(session: AsyncSession, core: Core, doc: DealDocument, seller: dict) -> str:
    return originals.original(doc)


def _contract_cover_html(doc: DealDocument, seller: dict, buyer: dict, items: str, *, currency="BYN") -> str:
    """Обложка договора «по форме клиента» (шаблон не задан): реквизиты + предмет + сумма +
    факсимиле продавца. Сам договор — бумага клиента; это подписанная обложка поставщика."""
    logo = seller.get("logo_data_url")
    rows = [
        ("Поставщик:", _req_line(seller)),
        ("Покупатель:", _req_line(buyer)),
        ("Предмет:", _esc(items)),
        ("Сумма:", f"{doc.amount:.2f} {_esc(currency)}"),
    ]
    if doc.payment_terms:
        rows.append(("Оплата:", _esc(doc.payment_terms)))
    if doc.delivery_terms:
        rows.append(("Поставка:", _esc(doc.delivery_terms)))
    body = "".join(
        f'<div style="margin:6px 0"><b>{lbl}</b> {val}</div>' for lbl, val in rows
    )
    return (
        f'<!DOCTYPE html><html lang="ru"><head><meta charset="UTF-8">'
        f"<title>Договор № {_esc(doc.number)}</title></head>"
        '<body style="font-family:Arial,sans-serif;font-size:13px;color:#0f172a">'
        '<div style="max-width:820px;margin:0 auto;padding:34px 40px">'
        + (
            f'<div style="margin-bottom:14px"><img src="{_esc(logo)}" style="max-height:60px"></div>'
            if logo
            else ""
        )
        + f'<h1 style="text-align:center;font-size:16px;margin:6px 0 2px">Договор № {_esc(doc.number)}</h1>'
        '<div style="text-align:center;color:#64748b;margin-bottom:16px">Оформлен по форме клиента</div>'
        + body
        + _contract_facsimile_block(seller)
        + "</div></body></html>"
    )


@router.get("/documents/{doc_id}/render", response_class=HTMLResponse)
async def render_document(
    doc_id: int, session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    doc = await session.get(DealDocument, doc_id)
    if doc is None:
        raise HTTPException(404, "Документ не найден")
    await visible_deal_or_404(session, doc.deal_id, access)
    if doc.kind not in {"invoice", "contract"}:
        raise HTTPException(400, "Печатная форма доступна для счёта и договора")
    return HTMLResponse(originals.original(doc), headers={
        "ETag": f'"{doc.content_sha256}"', "Cache-Control": "private, no-store",
        "X-Document-State": doc.original_state,
    })


@router.get("/documents/{doc_id}/preview", response_class=HTMLResponse)
async def preview_document(
    doc_id: int, session: AsyncSession = Depends(get_session), core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    doc = await session.get(DealDocument, doc_id)
    if doc is None:
        raise HTTPException(404, "Документ не найден")
    await visible_deal_or_404(session, doc.deal_id, access)
    if doc.status != "draft":
        raise HTTPException(409, "Предпросмотр доступен только для черновика")
    if doc.kind == "invoice":
        raise HTTPException(409, "Invoice preview requires explicit ERP pricing and organization payload")
    preview = DealDocument(**{col.name: getattr(doc, col.name) for col in DealDocument.__table__.columns})
    if preview.kind in RESERVES_STOCK:
        preview.valid_until = _utcnow().date() + timedelta(days=int(os.getenv("AIOS_INVOICE_VALID_DAYS", "5")))
    await originals.capture(session, core, preview, apply_branding=False)
    caption = "ЧЕРНОВИК — НЕ ВЫПУЩЕН"
    if preview.kind == "contract":
        caption += f" · Сумма договора {preview.amount:.2f} {_esc(preview.currency)}"
    return HTMLResponse(f'<p style="color:#b45309;font-weight:bold">{caption}</p>' + preview.original_html,
        headers={"Cache-Control": "private, no-store", "X-Document-State": "draft"})


@router.get("/documents/{doc_id}/snapshot")
async def document_snapshot(
    doc_id: int, session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    doc = await session.get(DealDocument, doc_id)
    if doc is None:
        raise HTTPException(404, "Документ не найден")
    await visible_deal_or_404(session, doc.deal_id, access)
    originals.original(doc)
    snapshot = doc.snapshot_json
    seller = snapshot.get("seller")
    if isinstance(seller, dict):
        protected = {key: None for key in ("signature_data_url", "stamp_data_url") if seller.get(key) is not None}
        if protected:
            return {**snapshot, "seller": {**seller, **protected}}
    return snapshot


async def _package_docs(session, deal_id, selection=None):
    docs = (await session.execute(select(DealDocument).where(
        DealDocument.deal_id == deal_id,
        or_(DealDocument.status.in_(("posted", "paid")),
            (DealDocument.kind == "invoice") & (DealDocument.status == "issued")),
        DealDocument.superseded_by_id.is_(None),
        DealDocument.cancelled_at.is_(None),
    ).order_by(DealDocument.id.desc()))).scalars().all()
    requested_contract_id = selection.contract_id if selection else None
    contracts = [
        doc for doc in docs if doc.kind == "contract"
        and (requested_contract_id is None or doc.id == requested_contract_id)
    ]
    if not contracts:
        raise HTTPException(409, "Нужны действующие выпущенные версии счёта и договора")
    if len(contracts) > 1:
        raise HTTPException(409, "В сделке несколько действующих договоров. Укажите конкретный договор для комплекта.")
    contract = contracts[0]
    requested_invoice_id = selection.invoice_id if selection else None
    try:
        pair = originals.contract_invoice_reference(contract)
    except ValueError as exc:
        raise HTTPException(409, "Не удалось подтвердить связь договора со счётом") from exc
    if pair is not None:
        linked_id, _ = pair
        if requested_invoice_id is not None and requested_invoice_id != linked_id:
            raise HTTPException(409, "Договор связан с другим счётом. Выберите связанный счёт.")
        requested_invoice_id = linked_id
    invoices = [doc for doc in docs if doc.kind == "invoice"]
    if requested_invoice_id is None and len(invoices) > 1:
        raise HTTPException(409, "В сделке несколько действующих счетов. Укажите конкретный счёт для комплекта.")
    invoice = next((doc for doc in invoices if requested_invoice_id is None or doc.id == requested_invoice_id), None)
    if pair is not None and (invoice is None or (invoice.id, invoice.version) != pair):
        raise HTTPException(409, "Связанная версия счёта недоступна. Проверьте основание договора.")
    if invoice is None:
        raise HTTPException(409, "Нужны действующие выпущенные версии счёта и договора")
    if await erp_issuance.is_erp_invoice(session, invoice):
        ownership = await session.get(DealOwnership, deal_id)
        try:
            if ownership is None:
                raise ValueError("Invoice organization is not confirmed")
            receipt = await erp_issuance.verified_receipt(session, invoice, ownership.organization_id)
            if receipt is None:
                raise ValueError("Invoice issuance receipt is missing")
            originals.require_same_package_parties(invoice, contract)
        except (ValueError, TypeError, KeyError, InvalidOperation) as exc:
            raise HTTPException(409, "Контроль подтверждённого выпуска счёта не пройден") from exc
    originals.original(invoice, issued_only=True)
    originals.original(contract, issued_only=True)
    return invoice, contract


@router.get("/deals/{deal_id}/package/render", response_class=HTMLResponse)
async def render_package(
    deal_id: int, session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    await visible_deal_or_404(session, deal_id, access)
    package = (await session.execute(select(DocumentPackage).where(
        DocumentPackage.deal_id == deal_id,
    ).order_by(DocumentPackage.id.desc()))).scalars().first()
    if package is None:
        raise HTTPException(409, "Сначала подготовьте пакет с конкретными версиями документов")
    if originals.digest(package.original_html) != package.content_sha256:
        raise HTTPException(409, "Контроль целостности пакета не пройден")
    return HTMLResponse(package.original_html, headers={"Cache-Control": "private, no-store"})


@router.get("/packages/{package_id}/render", response_class=HTMLResponse)
async def render_saved_package(
    package_id: int, session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    package = await session.get(DocumentPackage, package_id)
    if package is None:
        raise HTTPException(404, "Пакет не найден")
    await visible_deal_or_404(session, package.deal_id, access)
    if originals.digest(package.original_html) != package.content_sha256:
        raise HTTPException(409, "Контроль целостности пакета не пройден")
    return HTMLResponse(package.original_html, headers={"Cache-Control": "private, no-store"})


async def _save_document_package(session, invoice, contract, actor, event_bus):
    if originals.foreign_service_invoice(invoice.snapshot_json):
        try:
            originals.require_exact_service_package(invoice, contract)
        except (ValueError, KeyError, TypeError) as exc:
            raise HTTPException(409, "В комплекте нужен договор по этому счёту в той же валюте и на ту же сумму") from exc
        if await session.scalar(select(DocumentPackage.id).where(
            DocumentPackage.invoice_id == invoice.id, DocumentPackage.contract_id != contract.id,
        ).limit(1)) is not None:
            raise HTTPException(409, "У валютного счёта уже сохранён комплект с другим договором")
    package = await session.scalar(select(DocumentPackage).where(
        DocumentPackage.invoice_id == invoice.id, DocumentPackage.contract_id == contract.id,
    ))
    if package is not None:
        return package, False
    rendered = originals.package_html(invoice, contract)
    package = DocumentPackage(deal_id=invoice.deal_id, invoice_id=invoice.id, contract_id=contract.id,
        original_html=rendered, content_sha256=originals.digest(rendered), created_by=actor)
    session.add(package)
    await session.flush()
    event_bus.emit(session, "sales.package.prepared", {
        "package_id": package.id, "deal_id": invoice.deal_id, "invoice_id": invoice.id,
        "contract_id": contract.id, "invoice_sha256": invoice.content_sha256,
        "contract_sha256": contract.content_sha256, "content_sha256": package.content_sha256,
        "render_url": f"/sales/packages/{package.id}/render", "entity_ref": f"deal:{invoice.deal_id}",
    })
    return package, True


@router.post("/deals/{deal_id}/send-package", response_model=PackageSentOut)
async def send_package(
    deal_id: int, payload: PackagePrepare | None = None,
    session: AsyncSession = Depends(get_session), core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Prepare a pinned outgoing package. Delivery belongs to the mail integration."""
    await visible_deal_or_404(session, deal_id, access)
    await originals.lock_deal(session, deal_id)
    invoice, contract = await _package_docs(session, deal_id, payload)
    package, created = await _save_document_package(session, invoice, contract, user.username, core.event_bus)
    if created:
        url = f"/sales/packages/{package.id}/render"
        session.add(Message(deal_id=deal_id, channel="email", direction="out", author=user.username,
            text=f"Подготовлен пакет #{package.id}: счёт {invoice.number} (ID {invoice.id}) + договор {contract.number} (ID {contract.id}). {url}"))
        await session.commit()
    return PackageSentOut(deal_id=deal_id, invoice_number=invoice.number,
        contract_number=contract.number, channel="email", package_id=package.id,
        invoice_id=invoice.id, contract_id=contract.id,
        render_url=f"/sales/packages/{package.id}/render", content_sha256=package.content_sha256)


@router.get("/deals/{deal_id}/messages", response_model=list[MessageOut] | MessageHistoryOut)
async def list_messages(
    deal_id: int,
    response: Response,
    with_context: bool = False,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """Омниканальная история переписки по сделке (часть 10)."""
    headers = {"Cache-Control": "private, no-store"}
    visible = scope_chat_deals(select(Deal.id).where(Deal.id == deal_id), access).cte("visible_history_deal")
    organization = select(PlatformInstallation.organization_id).where(PlatformInstallation.id == 1).scalar_subquery()
    revision = select(PlatformInstallation.revision).where(PlatformInstallation.id == 1).scalar_subquery()
    rows = (await session.execute(
        select(Message, organization, revision).select_from(visible)
        .outerjoin(Message, Message.deal_id == visible.c.id).order_by(Message.id)
    )).all()
    if not rows and (access.own_only or with_context):
        raise HTTPException(status_code=404, detail="Сделка не найдена", headers=headers)
    response.headers.update(headers)
    messages = [message for message, _organization, _revision in rows if message is not None]
    if not with_context:
        return messages
    _, organization_id, installation_revision = rows[0]
    return {"messages": messages, "book": _chat_book(organization_id, installation_revision)}


def _chat_book(organization_id: int | None, revision: int | None) -> str:
    return f"{organization_id or 0}:{revision or 0}"


async def _lock_chat_deal(
    session: AsyncSession, deal_id: int, access: DealAccess, expected_book: str | None = None,
) -> None:
    lock_installation = select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True)
    installation = await session.scalar(lock_installation)
    if installation is None and expected_book is not None and session.get_bind().dialect.name == "postgresql":
        # A row lock cannot serialize an unconfigured installation with its first INSERT.
        await session.execute(text("LOCK TABLE platform_installation IN SHARE MODE"))
        installation = await session.scalar(lock_installation)
    await visible_deal_or_404(session, deal_id, access, lock=True)
    # Ownership can be attached while the deal lock is being acquired.
    visible = scope_chat_deals(select(Deal.id).where(Deal.id == deal_id), access)
    if await session.scalar(visible) is None:
        raise HTTPException(404, "Сделка не найдена")
    current_book = _chat_book(installation.organization_id, installation.revision) if installation else "0:0"
    if expected_book is not None and expected_book != current_book:
        raise HTTPException(409, "Организация изменилась. Откройте переписку заново.")


@router.post("/deals/{deal_id}/messages", response_model=MessageOut, status_code=201)
async def create_message(
    deal_id: int,
    payload: MessageCreate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Записать историю; тот же ключ не создаёт второе сообщение или событие."""
    await _lock_chat_deal(session, deal_id, access, payload.expected_book)
    outgoing = payload.direction == "out"
    author = user.username if outgoing else payload.author
    principal = None
    if outgoing and payload.request_key:
        if user.keycloak_user_id:
            principal = f"oidc:{user.keycloak_user_id}"
        else:
            account_id = await session.scalar(select(User.id).where(User.username == user.username))
            principal = f"account:{account_id}" if account_id is not None else f"dev:{user.username}"
    if payload.request_key:
        existing = await session.scalar(select(Message).where(
            Message.deal_id == deal_id, Message.request_key == payload.request_key))
        if existing is not None:
            stored_principal = await session.scalar(select(OutboxEvent.payload["author_principal"].as_string()).where(
                OutboxEvent.event_type == "sales.message.sent",
                cast(OutboxEvent.payload["message_id"].as_string(), String) == str(existing.id),
            )) if existing.direction == "out" else None
            same_author = stored_principal == principal if stored_principal is not None else existing.author == payload.author
            if not same_author or (existing.channel, existing.direction, existing.text) != (
                payload.channel, payload.direction, payload.text,
            ):
                raise HTTPException(409, "Ключ запроса уже использован с другой записью")
            return existing
    msg = Message(
        deal_id=deal_id,
        channel=payload.channel,
        direction=payload.direction,
        author=author,
        text=payload.text,
        request_key=payload.request_key,
    )
    session.add(msg)
    await session.flush()
    core.event_bus.emit(
        session,
        "sales.message.sent",
        {
            "message_id": msg.id,
            "deal_id": deal_id,
            "channel": payload.channel,
            "direction": payload.direction,
            "entity_ref": f"deal:{deal_id}",
            **({"author_principal": principal} if principal is not None else {}),
        },
    )
    await session.commit()
    return msg


@router.post("/deals/{deal_id}/messages/read")
async def mark_messages_read(
    deal_id: int,
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    """Пометить входящие сообщения сделки прочитанными (обнуляет счётчик, SALES-49)."""
    await _lock_chat_deal(session, deal_id, access)
    rows = (
        await session.execute(
            select(Message).where(
                Message.deal_id == deal_id,
                Message.direction == "in",
                Message.read_at.is_(None),
            )
        )
    ).scalars().all()
    now = _utcnow()
    for m in rows:
        m.read_at = now
    await session.commit()
    return {"ok": True, "read": len(rows)}


@router.get("/prices/{sku_code}", response_model=PriceInfo)
async def price_info(
    sku_code: str, counterparty: str = "", session: AsyncSession = Depends(get_session)
):
    """История цен по SKU → последняя и минимальная цена клиенту (Price Engine, sales-22)."""
    return await _price_summary(session, sku_code, counterparty)


@router.post("/prices", status_code=201)
async def create_price_quote(
    payload: PriceQuoteCreate,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Зафиксировать котировку цены SKU клиенту (пополняет историю Price Engine)."""
    from core.services.shipping_payload import canonical_hash
    from modules.sales.models import PriceQuoteRequest

    request_hash = canonical_hash({"sku_code": payload.sku_code, "counterparty": payload.counterparty,
                                   "price": format(payload.price, ".2f")})
    key = str(payload.request_key) if payload.request_key else None
    if key:
        previous = await session.get(PriceQuoteRequest, key, populate_existing=True)
        if previous:
            if previous.request_hash != request_hash:
                raise HTTPException(409, "Price quote request key conflict")
            return previous.result
    quote = PriceQuote(sku_code=payload.sku_code, counterparty=payload.counterparty, price=payload.price)
    session.add(quote)
    await session.flush()
    result = {"ok": True}
    if key:
        result = {"ok": True, "request_key": key, "quote": {"id": quote.id,
            "sku_code": quote.sku_code, "counterparty": quote.counterparty, "price": format(quote.price, ".2f")}}
        session.add(PriceQuoteRequest(request_key=key, request_hash=request_hash, result=result, actor=user.username))
        try:
            await session.flush()
        except IntegrityError as exc:
            # A concurrent identical command may have committed while the unique key waited.
            # Roll back our provisional quote before returning the winner's acknowledgement.
            await session.rollback()
            previous = await session.get(PriceQuoteRequest, key, populate_existing=True)
            if previous and previous.request_hash == request_hash:
                return previous.result
            raise HTTPException(409, "Price quote request key conflict") from exc
    core.event_bus.emit(
        session,
        "sales.price.quoted",
        {"sku_code": payload.sku_code, "counterparty": payload.counterparty, "price": float(payload.price)},
    )
    await session.commit()
    return result


@router.get("/price-requests/{request_key}")
async def price_quote_request(request_key: str, session: AsyncSession = Depends(get_session),
                              user: CurrentUser = Depends(require_permission("sales.deal.read"))):
    from uuid import UUID

    from modules.sales.models import PriceQuoteRequest

    try:
        key = str(UUID(request_key))
    except ValueError as exc:
        raise HTTPException(422, "A UUID price request key is required") from exc
    row = await session.get(PriceQuoteRequest, key, populate_existing=True)
    if row is None:
        raise HTTPException(404, "Price quote request not found")
    return row.result


@router.post("/deals/{deal_id}/ai/draft-reply", response_model=AiDraftOut)
async def ai_draft_reply(
    deal_id: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """AI-черновик ответа клиенту по истории переписки (AI-слой, Итерация 1).

    Под-фича модуля за feature-flag: при выключенном AI — 503. Генерация идёт
    через общий шлюз ``core.services.llm``; AI-действие фиксируется событием
    ``ai.draft.generated`` (→ audit, трассировка §3.3).
    """
    if not core.services.llm.enabled:
        raise HTTPException(status_code=503, detail="AI-слой выключен (feature-flag)")
    rows = (await session.execute(scope_chat_deals(
        select(Deal, Message).outerjoin(Message, Message.deal_id == Deal.id)
        .where(Deal.id == deal_id).order_by(Message.id),
        access,
    ))).all()
    if not rows:
        raise HTTPException(404, "Сделка не найдена")
    deal = rows[0][0]
    messages = [message for _deal, message in rows if message is not None]
    text = await draft_reply(core.services.llm, deal, messages)
    model = core.services.llm.model or "mock"

    core.event_bus.emit(
        session,
        "ai.draft.generated",
        {"deal_id": deal_id, "model": model, "actor": "AI", "entity_ref": f"deal:{deal_id}"},
    )
    await session.commit()
    return AiDraftOut(text=text, model=model)


@router.post("/deals/{deal_id}/ai/assist", response_model=AiTextOut)
async def ai_assist(
    deal_id: int,
    payload: AiAssistRequest,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    """AI-ассистент сделки: резюме или следующий шаг (AI-слой, Итерация 1).

    Под-фича модуля за feature-flag (503 если AI выкл). Контекст сделки (позиции,
    документы, переписка) идёт в общий шлюз ``core.services.llm``; AI-действие
    фиксируется событием ``ai.<kind>.generated`` (→ audit, §3.3).
    """
    if not core.services.llm.enabled:
        raise HTTPException(status_code=503, detail="AI-слой выключен (feature-flag)")
    deal = await visible_deal_or_404(session, deal_id, access)

    async def _count(model, deal_col) -> int:
        return (
            await session.execute(select(func.count()).select_from(model).where(deal_col == deal_id))
        ).scalar() or 0

    context = (
        f"Позиций: {await _count(DealItem, DealItem.deal_id)}, "
        f"документов: {await _count(DealDocument, DealDocument.deal_id)}, "
        f"сообщений: {await _count(Message, Message.deal_id)}."
    )

    gateway = core.services.llm
    kind = "next_step" if payload.kind == "next_step" else "summary"
    text = await (next_step if kind == "next_step" else summarize)(gateway, deal, context)
    model = gateway.model or "mock"

    core.event_bus.emit(
        session,
        f"ai.{kind}.generated",
        {"deal_id": deal_id, "model": model, "actor": "AI", "entity_ref": f"deal:{deal_id}"},
    )
    await session.commit()
    return AiTextOut(kind=kind, text=text, model=model)


@router.post("/calls/{cid}/ai/script", response_model=CallScriptOut)
async def call_ai_script(
    cid: int,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """SALES-54: скрипт результативного звонка по стадии сделки (со-пилот продавца).

    Каркас (цель/целевое действие/тезисы/вопросы) детерминирован по стадии — работает
    и при ВЫКЛЮЧЕННОМ AI (не 503, продавцу всегда нужен скрипт). Включённый AI добавляет
    контекстную подсказку ``ai_hint`` (событие ``ai.call_script.generated`` → audit).
    Звонок не привязан к сделке → плейбук входа воронки.
    """
    from modules.sales.models import CallLog

    call = await session.get(CallLog, cid)
    if call is None:
        raise HTTPException(status_code=404, detail="Звонок не найден")
    deal = await session.get(Deal, call.deal_id) if call.deal_id else None
    stage = deal.stage if deal else None
    play = static_call_script(stage)

    llm = core.services.llm
    ai_hint, model = None, "static"
    if llm.enabled:
        ai_hint = await call_script_hint(llm, deal, play)
        model = llm.model or "mock"
        core.event_bus.emit(
            session,
            "ai.call_script.generated",
            {
                "call_id": cid,
                "deal_id": call.deal_id,
                "stage": stage or "",
                "model": model,
                "actor": "AI",
                "entity_ref": f"call:{cid}",
            },
        )
        await session.commit()
    return CallScriptOut(
        stage=stage or "new",
        goal=play["goal"],
        target_action=play["target_action"],
        talking_points=play["talking_points"],
        questions=play["questions"],
        ai_hint=ai_hint,
        model=model,
    )


@router.post("/calls/{cid}/ai/objection", response_model=ObjectionReplyOut)
async def call_ai_objection(
    cid: int,
    payload: ObjectionReplyIn,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """SALES-54: подсказка ответа на возражение клиента (со-пилот продавца).

    Категория и базовый ответ — детерминированные (работают без AI); включённый AI
    добавляет ``ai_hint`` (событие ``ai.objection.suggested`` → audit).
    """
    from modules.sales.models import CallLog

    call = await session.get(CallLog, cid)
    if call is None:
        raise HTTPException(status_code=404, detail="Звонок не найден")
    if not payload.objection.strip():
        raise HTTPException(status_code=422, detail="Пустое возражение")
    category, reply = classify_objection(payload.objection)

    llm = core.services.llm
    ai_hint, model = None, "static"
    if llm.enabled:
        deal = await session.get(Deal, call.deal_id) if call.deal_id else None
        ai_hint = await objection_hint(llm, payload.objection, deal)
        model = llm.model or "mock"
        core.event_bus.emit(
            session,
            "ai.objection.suggested",
            {
                "call_id": cid,
                "category": category,
                "model": model,
                "actor": "AI",
                "entity_ref": f"call:{cid}",
            },
        )
        await session.commit()
    return ObjectionReplyOut(category=category, reply=reply, ai_hint=ai_hint, model=model)


# --- Окно входящего звонка (SALES-50): SSE-поток, журнал, действия --------------------
@router.get("/calls/stream")
async def calls_stream(
    owner: str | None = None,
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
    session: AsyncSession = Depends(get_session),
):
    """SSE-поток карточек звонков продавца (всплывающее окно входящего звонка).

    Подписка привязана к числовому ID сотрудника из текущего CRM-доступа.
    """
    import asyncio
    import json

    from fastapi.responses import StreamingResponse

    from modules.sales import calls as calls_mod

    if owner is not None:
        raise HTTPException(status_code=400, detail="Параметр owner для потока звонков не поддерживается")
    if access.employee_id is None:
        raise HTTPException(status_code=403, detail="Для потока звонков нужна связанная учётная запись сотрудника")

    employee_id = access.employee_id
    # The router guard shares this request-scoped session.  The streaming
    # generator needs only the resolved employee ID; release its connection.
    await session.close()
    queue = calls_mod.subscribe(employee_id)

    async def _gen():
        try:
            yield ": connected\n\n"
            while True:
                try:
                    card = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(card, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"  # heartbeat против обрыва простаивающего соединения
        finally:
            calls_mod.unsubscribe(employee_id, queue)

    return StreamingResponse(_gen(), media_type="text/event-stream")


@router.get("/calls", response_model=list[CallOut])
async def list_calls(
    status: str | None = None,
    owner: str | None = None,
    date: str | None = None,
    deal_id: int | None = None,
    counterparty_id: int | None = Query(default=None, gt=0, le=2_147_483_647),
    unlinked: bool = False,
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Журнал звонков, в том числе звонки контрагента и очередь без сделки."""
    from modules.sales.models import CallLog

    stmt = scope_calls(select(CallLog), access).order_by(CallLog.started_at.desc())
    if status:
        stmt = stmt.where(CallLog.status == status)
    if owner:
        stmt = stmt.where(CallLog.owner == owner)
    if counterparty_id is not None:
        stmt = stmt.where(CallLog.counterparty_id == counterparty_id)
    if unlinked:
        stmt = stmt.where(CallLog.deal_id.is_(None))
    if deal_id is not None:
        if access.own_only:
            await visible_deal_or_404(session, deal_id, access)
        stmt = stmt.where(CallLog.deal_id == deal_id)
    if date:
        try:
            day = datetime.fromisoformat(date)  # param `date` затеняет datetime.date — берём datetime
        except ValueError:
            raise HTTPException(status_code=400, detail="date: ожидается YYYY-MM-DD")
        start = datetime(day.year, day.month, day.day)
        stmt = stmt.where(CallLog.started_at >= start, CallLog.started_at < start + timedelta(days=1))
    calls = (await session.execute(stmt)).scalars().all()
    counterparty_ids = {call.counterparty_id for call in calls if call.counterparty_id is not None}
    contact_ids = {call.contact_id for call in calls if call.contact_id is not None}
    valid_contact_links = set()
    if contact_ids and counterparty_ids:
        from core.domain.models import Contact

        valid_contact_links = {
            (contact_id, linked_counterparty_id)
            for contact_id, linked_counterparty_id in (await session.execute(select(Contact.id, Contact.counterparty_id).where(
            Contact.id.in_(contact_ids), Contact.counterparty_id.in_(counterparty_ids),
            ))).all()
        }
    client_ids_by_counterparty: dict[int, set[int]] = defaultdict(set)
    if counterparty_ids:
        visible_clients = await session.execute(crm_clients.scope_clients(
            select(crm_clients.CrmClient.id, crm_clients.CrmClient.counterparty_id).where(
                crm_clients.CrmClient.counterparty_id.in_(counterparty_ids)
            ), access
        ))
        for client_id, linked_counterparty_id in visible_clients:
            client_ids_by_counterparty[linked_counterparty_id].add(client_id)
    return [
        CallOut.model_validate(call).model_copy(update={
            "crm_client_id": next(iter(client_ids_by_counterparty[call.counterparty_id]))
            if call.counterparty_id is not None
            and len(client_ids_by_counterparty[call.counterparty_id]) == 1 else None,
            "contact_id": call.contact_id
            if call.counterparty_id is not None and (call.contact_id, call.counterparty_id) in valid_contact_links
            else None,
        })
        for call in calls
    ]


class CallCommentContextRoute(PrivateNoStoreRoute):
    def get_route_handler(self):
        legacy = APIRoute.get_route_handler(self)
        private = super().get_route_handler()

        async def handler(request: Request):
            return await (private if "comment_context_version" in request.query_params else legacy)(request)

        return handler


async def get_call(
    cid: int,
    request: Request,
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Карточка одного звонка."""
    if "comment_context_version" in request.query_params:
        try:
            allowed = {"comment_context_version", "expected_organization_id", "expected_installation_revision", "request_key"}
            if set(request.query_params) - allowed or any(len(request.query_params.getlist(key)) != 1 for key in request.query_params):
                raise HTTPException(422, "Неизвестные или повторяющиеся параметры заметки")
            if request.query_params.get("comment_context_version") != "1":
                raise HTTPException(422, "Версия контекста заметки должна быть 1")
            key = request.query_params.get("request_key")
            if key is not None:
                try:
                    if str(UUID(key)) != key:
                        raise ValueError("Non-canonical UUID")
                except ValueError as exc:
                    raise HTTPException(422, "Некорректный ключ заметки") from exc
            result = await call_notes.read_comment_context(session, core, user, access, call_id=cid,
                organization_id=_ascii_integer(request.query_params.get("expected_organization_id", ""), "expected_organization_id"),
                installation_revision=_ascii_integer(request.query_params.get("expected_installation_revision", ""), "expected_installation_revision"),
                request_key=key)
            response = JSONResponse(result.model_dump(mode="json"), headers={"Cache-Control": "private, no-store"})
            await session.rollback()
            return response
        except BaseException:
            await session.rollback()
            raise
    return await visible_call_or_404(session, cid, access)


router.add_api_route("/calls/{cid}", get_call, methods=["GET"], response_model=CallOut,
                     route_class_override=CallCommentContextRoute)


async def call_comment(
    cid: int,
    payload: CallCommentIn | StrictCallCommentIn,
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Заметка по звонку."""
    if isinstance(payload, StrictCallCommentIn):
        try:
            result = await call_notes.save_comment_command(session, core, user, access,
                call_id=cid, command=payload.comment_command)
            response = JSONResponse(result.model_dump(mode="json"), status_code=201,
                                    headers={"Cache-Control": "private, no-store"})
            await session.commit()
            return response
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(409, "Конфликт записи заметки; требуется сверка") from exc
        except BaseException:
            await session.rollback()
            raise
    call = await locked_call_for_write(session, cid, access)
    call.comment = payload.comment
    await session.commit()
    return call


router.add_api_route("/calls/{cid}/comment", call_comment, methods=["POST"], response_model=CallOut,
                     route_class_override=PrivateNoStoreRoute)


@router.post("/calls/{cid}/result", response_model=CallOut)
async def call_result(
    cid: int,
    payload: CallResultIn,
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Отметить итог/классификацию звонка."""
    call = await locked_call_for_write(session, cid, access)
    call.result = payload.result
    await session.commit()
    return call



async def call_link_deal(
    cid: int,
    payload: CallLinkDealIn,
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Привязать звонок к существующей сделке (``deal_id``) или создать новую (``create``)."""
    if payload.creation_command is not None:
        try:
            result = await call_deal_creation.create_from_call(session, core, user, access,
                call_id=cid, command=payload.creation_command)
            response = JSONResponse(result.model_dump(mode="json"), status_code=201,
                                    headers={"Cache-Control": "private, no-store"})
            await session.commit()
            return response
        except IntegrityError as exc:
            await session.rollback()
            raise HTTPException(409, "Конфликт создания сделки по звонку; требуется сверка") from exc
        except BaseException:
            await session.rollback()
            raise
    call = await locked_call_for_write(session, cid, access, payload.deal_id)
    if payload.deal_id is not None:
        deal = await visible_deal_or_404(session, payload.deal_id, access)
        call.deal_id = deal.id
    elif payload.create:
        owner_id, owner_name = await resolve_owner_assignment(
            session, access, access.employee_id if access.own_only else call.owner_id
        )
        cp_name = ""
        if call.counterparty_id is not None:
            cp = await session.get(Counterparty, call.counterparty_id)
            cp_name = cp.name if cp is not None else ""
        await require_incoming_deal_stage(session)
        deal = Deal(
            number=f"CRM-CALL-{call.id}",
            title=f"Звонок {call.phone_e164 or call.call_id}",
            counterparty=cp_name or (call.phone_e164 or "Неизвестный номер"),
            owner=owner_name if owner_name is not None else call.owner,
            owner_id=owner_id,
            stage=INCOMING_DEAL_STAGE,
        )
        session.add(deal)
        try:
            await session.flush()
        except IntegrityError:
            await session.rollback()
            raise HTTPException(status_code=409, detail="Сделка по этому звонку уже создана")
        call.deal_id = deal.id
        core.event_bus.emit(session, "sales.deal.created", {"number": deal.number, "title": deal.title})
    else:
        raise HTTPException(status_code=400, detail="Укажите deal_id или create=true")
    await session.commit()
    return call


router.add_api_route("/calls/{cid}/link-deal", call_link_deal, methods=["POST"], response_model=CallOut,
                     route_class_override=PrivateNoStoreRoute)


async def call_deal_creation_context(
    cid: int,
    request: Request,
    expected_organization_id: str = Query(...),
    expected_installation_revision: str = Query(...),
    version: str = Query("1"),
    session: AsyncSession = Depends(get_session),
    access: DealAccess = Depends(get_deal_access),
    core: Core = Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    try:
        if set(request.query_params) - {"expected_organization_id", "expected_installation_revision", "version"}:
            raise HTTPException(422, "Неизвестные параметры контекста звонка")
        if any(len(request.query_params.getlist(key)) != 1 for key in request.query_params):
            raise HTTPException(422, "Параметры контекста звонка не должны повторяться")
        if version not in {"1", "2"}:
            raise HTTPException(422, "Версия контекста звонка должна быть 1 или 2")
        result = await call_deal_creation.read_creation_context(session, core, user, access, call_id=cid,
            organization_id=_ascii_integer(expected_organization_id, "expected_organization_id"),
            installation_revision=_ascii_integer(expected_installation_revision, "expected_installation_revision"), version=int(version))
        response = JSONResponse(result.model_dump(mode="json"), headers={"Cache-Control": "private, no-store"})
        await session.rollback()
        return response
    except BaseException:
        await session.rollback()
        raise


router.add_api_route("/calls/{cid}/deal-creation-context", call_deal_creation_context, methods=["GET"],
    response_model=CallDealCreationContextOut | CallDealCreationContextV2Out, route_class_override=PrivateNoStoreRoute)


@router.post("/telephony/incoming")
async def telephony_incoming(
    payload: TelephonyEventIn,
    session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
    _: CurrentUser = Depends(require_permission("sales.deal.write")),
):
    """Прямой приём нормализованного события звонка (fallback/тест, если не через шину).

    Обрабатывает синхронно (апсерт записи + push карточки), минуя задержку relay.
    Тело строго валидируется (``TelephonyEventIn``: только известные поля, проверенные
    типы) — недоверенный вызов не может фабриковать ``CallLog`` (security-review HIGH).
    """
    from core.services.eventbus import EventContext
    from modules.sales import calls as calls_mod

    event_type = payload.event_type
    handler = calls_mod.EVENT_HANDLERS.get(event_type)
    if handler is None:
        raise HTTPException(status_code=400, detail=f"Неизвестный тип события: {event_type}")
    data = payload.model_dump()
    await handler(data, EventContext(session=session, services=core.services))
    await session.commit()
    return {"ok": True, "event_type": event_type, "call_id": payload.call_id}


# ── ROP план/факт менеджеров ───────────────────────────────────────────────
@router.get("/rop/plan-fact", tags=["sales"])
async def rop_plan_fact(
    period: str = "",
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
):
    """Plan/Fact по менеджерам за месяц (YYYY-MM). Demo-план, если KpiTarget пуст."""
    import calendar

    from modules.sales.models import Deal, KpiTarget

    if not period:
        today = date.today()
        period = today.strftime("%Y-%m")

    try:
        year, month = int(period[:4]), int(period[5:7])
    except (ValueError, IndexError):
        raise HTTPException(status_code=400, detail="period must be YYYY-MM")

    first_day = date(year, month, 1)
    last_day = date(year, month, calendar.monthrange(year, month)[1])

    catalog = await active_stage_catalog(session)
    won_pairs = [pair for pair, stage in catalog.items() if stage["kind"] == "won"]
    # Old deals can carry the shared code from before the stages were split by funnel.
    stage_exists = select(Stage.id).where(Stage.funnel == Deal.funnel, Stage.code == Deal.stage).exists()
    legacy_won = and_(Deal.stage == "won", ~stage_exists)
    rows = (await session.execute(
        select(Deal.owner, func.count(Deal.id), func.sum(Deal.amount))
        .where(or_(tuple_(Deal.funnel, Deal.stage).in_(won_pairs), legacy_won))
        .where(func.date(Deal.stage_changed_at) >= first_day)
        .where(func.date(Deal.stage_changed_at) <= last_day)
        .group_by(Deal.owner)
    )).all()

    # Попробуем взять планы из KpiTarget (поле revenue_plan на менеджера)
    targets_row = (await session.execute(
        select(KpiTarget).where(KpiTarget.key == "plan_revenue_per_manager")
    )).scalars().first()
    plan_revenue_default = float(targets_row.target) if targets_row else 5000000.0
    plan_deals_default = 5

    managers = [
        {
            "name": owner or "Менеджер",
            "plan_deals": plan_deals_default,
            "fact_deals": int(cnt),
            "plan_revenue": plan_revenue_default,
            "fact_revenue": float(total or 0),
            "conversion_pct": round(int(cnt) / plan_deals_default * 100, 1),
        }
        for owner, cnt, total in rows
    ]

    return {"period": period, "managers": managers, "demo_plans": targets_row is None}
