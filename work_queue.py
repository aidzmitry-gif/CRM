"""The authenticated seller's contact queue and saved results."""

import json
import re
from datetime import date, datetime, time, timedelta, timezone
from typing import Annotated, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import Depends, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, NaiveDatetime, StrictBool
from sqlalchemy import (
    ARRAY,
    String,
    and_,
    any_,
    bindparam,
    case,
    cast,
    false,
    func,
    literal,
    or_,
    select,
    true,
    tuple_,
    union_all,
)
from sqlalchemy.ext.asyncio import AsyncSession

from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import OutboxEvent
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, has_permission, require_permission
from core.services.crm_work_intake import deal_intake_sources
from core.services.logistics import snapshot_hash
from modules.hr.models import Employee
from modules.sales.access import get_deal_access_for_user, scope_deals
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.current_step import current_step_task_id, step_sources_available
from modules.sales.deal_loss import (
    DealLossRequest,
    DealLossResolution,
    request_digest,
    resolution_output,
)
from modules.sales.models import (
    Deal,
    DealDocument,
    DealMeetingStep,
    DealNextStepTaskReceipt,
    DealTask,
    LossReason,
    SalesWorkContactReversal,
)
from modules.sales.next_step_command import verify_next_step_task_receipt
from modules.sales.schemas import (
    CurrentStepTaskOut,
    FixedInvoicePaymentTerm,
    SalesWorkContactReceiptOut,
    SalesWorkPaymentPromise,
    SalesWorkResult,
)
from modules.sales.stages import ORGANIZATION_STAGE_PREFIX, active_stage_catalog
from modules.sales.work_intake import has_book_ownership, in_work_scope
from modules.sales.work_refusal import SalesWorkRefusalReversal, refusal_undo_available
from modules.sales.work_undo import (
    active_work_contact,
    latest_work_action_event_id,
    work_undo_available,
)

_MINSK = ZoneInfo("Europe/Minsk")
_PAGE_SIZE = 50
_CYRILLIC_UPPER = "АБВГДЕЁЖЗІИЙКЛМНОПРСТУЎФХЦЧШЩЪЫЬЭЮЯЄЇҐ"
QueueView = Literal["todo", "planned"]
StepStatus = Literal["missing", "unverified", "overdue", "today", "future"]
QueueDealId = Annotated[int, Field(strict=True, ge=1, le=2_147_483_647)]


class SalesWorkRecordedPromise(BaseModel):
    amount: str
    promised_on: date


class SalesWorkOpenInvoice(BaseModel):
    document_id: int
    document_version: int
    number: str
    currency: str
    amount: str
    original_amount: str
    fixed_payment_term: FixedInvoicePaymentTerm | None
    overdue_days: int | None
    last_own_promise: SalesWorkRecordedPromise | None = None


class SalesWorkQueueRow(BaseModel):
    deal_id: int
    deal_number: str
    title: str
    client: str
    funnel: str
    stage: str
    stage_title: str
    new_deal: bool
    next_step: str | None
    next_step_due: datetime | None
    next_step_task: CurrentStepTaskOut | None = None
    step_status: StepStatus
    handled_today: bool
    draft_outcome: Literal["no_answer", "quote", "agreed", "promise", "refusal"] | None = None
    open_invoices: list[SalesWorkOpenInvoice]
    book_bound: bool = True


class SalesWorkAlternateLocation(BaseModel):
    view: QueueView
    page: int


class SalesWorkSuccessor(BaseModel):
    deal_id: int
    page: int
    wrapped: bool


class SalesWorkOrderKey(BaseModel):
    model_config = ConfigDict(extra="forbid")
    priority: int = Field(strict=True, ge=-1, le=3)
    due: NaiveDatetime | None


class SalesWorkContinuationInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    current_deal_id: QueueDealId
    view: QueueView = "todo"
    search: str = Field(default="", max_length=120)
    page: int = Field(default=1, strict=True, ge=1, le=100_000)
    visited_deal_ids: list[QueueDealId] = Field(default_factory=list, max_length=10000)
    replace_missing: StrictBool = False
    successor_order: SalesWorkOrderKey | None = None


class SalesWorkQueuePage(BaseModel):
    date: date
    organization_id: int
    installation_revision: int
    employee_id: int
    view: QueueView
    page: int
    page_size: int = _PAGE_SIZE
    total: int
    todo: int
    planned: int
    planned_today: int
    handled_today: int
    located_deal_id: int | None = None
    alternate_location: SalesWorkAlternateLocation | None = None
    successor: SalesWorkSuccessor | None = None
    successor_order: SalesWorkOrderKey | None = None
    invoice_balance_access: Literal["available", "unavailable"]
    payment_due_status: Literal["unverified", "partial", "confirmed"]
    rows: list[SalesWorkQueueRow]


class SalesWorkHistoryRefusal(BaseModel):
    outcome: Literal["refusal"] = "refusal"
    reason: str
    note: str | None


class SalesWorkHistoryRow(BaseModel):
    request_key: UUID
    deal_id: int
    deal_number: str
    client: str
    deal_url: str
    saved_by: str
    saved_at: datetime
    contact: SalesWorkResult | SalesWorkHistoryRefusal
    next_step: str | None
    next_step_due: datetime | None
    can_undo: bool = Field(default=False, exclude_if=lambda value: not value)
    undone_at: datetime | None = Field(default=None, exclude_if=lambda value: value is None)
    work_day: date | None = Field(default=None, exclude_if=lambda value: value is None)


class SalesWorkHistoryPage(BaseModel):
    organization_id: int
    installation_revision: int
    page: int
    page_size: int = _PAGE_SIZE
    total: int
    rows: list[SalesWorkHistoryRow]
    principal: str | None = Field(default=None, exclude_if=lambda value: value is None)


def _contains(column, term, *, sqlite):
    if sqlite:
        return column.regexp_match("(?i)" + re.escape(term))
    # The default PostgreSQL collation can be C. Fold the catalog's Cyrillic
    # alphabet explicitly and leave other letters to the database's lower().
    folded = func.lower(func.translate(column, _CYRILLIC_UPPER, _CYRILLIC_UPPER.lower()))
    return folded.contains(term.lower(), autoescape=True)


async def _work_read_context(session, core, claimed):
    installation = await session.scalar(
        select(PlatformInstallation).where(PlatformInstallation.id == 1).with_for_update(read=True)
    )
    if installation is None:
        raise HTTPException(409, "Сначала выберите организацию в настройках")
    try:
        actor, effective = await _current_sales_identity(
            session, claimed, auth_mode=get_settings().auth_mode, user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
    if not has_permission(core, effective, "sales.deal.read"):
        raise HTTPException(403, "Требуется право просмотра сделок")
    return installation, actor, effective


def _work_refusal_scope(installation, actor_id):
    return (
        DealLossRequest.organization_id == installation.organization_id,
        DealLossRequest.state == "finalized",
        DealLossResolution.action == "finalized",
        DealLossRequest.command["work"]["installation_revision"].as_integer() == installation.revision,
        DealLossRequest.command["work"]["principal"].as_string() == f"app_user:{actor_id}",
    )


def _contains_id(session, column, ids, parameter):
    if not ids:
        return false()
    if session.get_bind().dialect.name == "sqlite":
        keys = func.json_each(json.dumps(ids)).table_valued("value")
        return column.in_(select(cast(keys.c.value, Deal.id.type)))
    return column == any_(bindparam(parameter, ids, type_=ARRAY(Deal.id.type)))


async def _open_invoices_by_deal(session, core, organization_id, user, employee_id, today):
    from modules.sales.invoice_issuance import InvoiceIssuanceReceipt
    from modules.sales.invoice_settlements import (
        collectible_receivable,
        foreign_receivable_dimensions,
    )

    # Read lightweight identities first; load original HTML only for positive positions.
    invoices = (await session.execute(select(
        DealDocument.id, DealDocument.snapshot_json["currency"].as_string(),
    ).join(Deal, Deal.id == DealDocument.deal_id).join(DealOwnership, DealOwnership.deal_id == Deal.id)
      .where(DealOwnership.organization_id == organization_id, Deal.owner_id == employee_id,
             Deal.created_at <= func.now(), DealDocument.created_at <= func.now(),
             DealDocument.kind == "invoice", DealDocument.status.in_(("issued", "posted")),
             DealDocument.superseded_by_id.is_(None)).order_by(DealDocument.id))).all()
    result = {}
    for offset in range(0, len(invoices), 200):
        currencies = dict(invoices[offset:offset + 200])
        balances = await core.services.accounting.invoice_receivables(session, organization_id, user, currencies, today)
        positive = [key for key, value in balances.items() if value["status"] == "open"]
        if not positive:
            continue
        originals = (await session.execute(select(DealDocument, InvoiceIssuanceReceipt)
            .join(InvoiceIssuanceReceipt, InvoiceIssuanceReceipt.document_id == DealDocument.id)
            .where(DealDocument.id.in_(positive), InvoiceIssuanceReceipt.organization_id == organization_id)
            .order_by(DealDocument.id))).all()
        verified = []
        dimensions = {}
        for doc, receipt in originals:
            try:
                source = core.services.sales_source.financial_source_values(doc, organization_id, receipt)
            except (ValueError, KeyError, TypeError, ArithmeticError):
                continue
            if collectible_receivable(source, balances[doc.id])["status"] == "open" and source["currency"] == currencies[doc.id]:
                verified.append((doc, source))
                if source["currency"] in {"USD", "EUR"}:
                    dimensions[doc.id] = await foreign_receivable_dimensions(session, doc)
        if dimensions:
            exact = await core.services.accounting.invoice_receivables(
                session, organization_id, user, {doc_id: currencies[doc_id] for doc_id in dimensions}, today,
                exact_dimensions=dimensions,
            )
            balances.update(exact)
        for doc, source in verified:
            basis = collectible_receivable(source, balances[doc.id])
            if basis["status"] == "open":
                term_data = source.get("fixed_payment_term")
                term = FixedInvoicePaymentTerm.model_validate(term_data) if term_data else None
                result.setdefault(doc.deal_id, []).append(SalesWorkOpenInvoice(
                    document_id=doc.id, document_version=source["version"], number=doc.number,
                    currency=source["currency"], amount=basis["amount"], original_amount=source["amount"],
                    fixed_payment_term=term,
                    overdue_days=max(0, (today - term.due_on).days) if term else None,
                ))
    return result


async def _attach_own_promises(session, rows, installation, actor_id, undo_available):
    by_doc = {invoice.document_id: (row.deal_id, invoice)
              for row in rows for invoice in row.open_invoices}
    if not by_doc:
        return
    receipt = DealNextStepTaskReceipt
    contact = receipt.command["contact"]
    doc_id = contact["document_id"].as_integer()
    # Writes serialize on the deal; the task id breaks equal timestamp ties in commit order.
    ranked = select(receipt.request_key, func.row_number().over(
        partition_by=(receipt.deal_id, doc_id, contact["document_version"].as_integer(),
                      contact["currency"].as_string()), order_by=receipt.task_id.desc(),
    ).label("rank")).where(
        receipt.organization_id == installation.organization_id,
        receipt.installation_revision == installation.revision, receipt.actor_user_id == actor_id,
        receipt.command["version"].as_integer() == 4, contact["outcome"].as_string() == "promise",
        receipt.deal_id.in_([row.deal_id for row in rows]),
        _contains_id(session, doc_id, list(by_doc), "promise_document_ids"),
        active_work_contact(receipt, undo_available),
    ).subquery()
    verified = (await session.execute(select(receipt, OutboxEvent)
        .join(ranked, ranked.c.request_key == receipt.request_key)
        .outerjoin(OutboxEvent, OutboxEvent.id == receipt.event_id)
        .where(ranked.c.rank == 1))).all()
    for stored, event in verified:
        result = verify_next_step_task_receipt(stored, event)
        if not isinstance(result, SalesWorkContactReceiptOut) or not isinstance(result.contact, SalesWorkPaymentPromise):
            raise HTTPException(409, "Сохранённое обещание требует сверки")
        promise = result.contact
        bound = by_doc.get(promise.document_id)
        if bound and (result.deal_id, promise.document_version, promise.currency) == (
                bound[0], bound[1].document_version, bound[1].currency):
            bound[1].last_own_promise = SalesWorkRecordedPromise(amount=promise.amount, promised_on=promise.promised_on)


async def get_sales_work_queue(
    view: QueueView = "todo",
    search: Annotated[str, Query(max_length=120)] = "",
    page: Annotated[int, Query(ge=1, le=100_000)] = 1,
    locate_deal_id: Annotated[int | None, Query(ge=1, le=2_147_483_647)] = None,
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    claimed: CurrentUser = Depends(require_permission("sales.deal.read")),
) -> SalesWorkQueuePage:
    return await _read_sales_work_queue(session, core, claimed, view, search, page, locate_deal_id)


async def preview_sales_work_continuation(
    data: SalesWorkContinuationInput,
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    claimed: CurrentUser = Depends(require_permission("sales.deal.read")),
) -> SalesWorkQueuePage:
    """Locate the next deal before saving or replace an unavailable target after saving."""
    return await _read_sales_work_queue(
        session, core, claimed, data.view, data.search, data.page,
        data.current_deal_id, visited_deal_ids=list(dict.fromkeys(data.visited_deal_ids)),
        replace_missing=data.replace_missing, successor_order=data.successor_order,
    )


async def _read_sales_work_queue(
    session, core, claimed, view, search, page, locate_deal_id, *, visited_deal_ids=None,
    replace_missing=False, successor_order: SalesWorkOrderKey | None = None,
) -> SalesWorkQueuePage:
    # Book writers take the organization lock before installation and user locks.
    observed = (await session.execute(select(PlatformInstallation.organization_id, PlatformInstallation.revision)
                                      .where(PlatformInstallation.id == 1))).one_or_none()
    can_read_book = False
    accounting = core.services.accounting
    if observed is not None and accounting is not None:
        try:
            await accounting.source_member(session, observed.organization_id, claimed)
            can_read_book = True
        except HTTPException as exc:
            if exc.status_code != 403:
                raise
    installation, actor, effective = await _work_read_context(session, core, claimed)
    if observed is None or tuple(observed) != (installation.organization_id, installation.revision):
        raise HTTPException(409, "Организация изменилась. Обновите очередь")
    employee_id = await session.scalar(select(Employee.id).where(
        Employee.id == actor.employee_id, Employee.status == "active",
    ))
    if employee_id is None:
        raise HTTPException(403, "Учётная запись не связана с действующим сотрудником")

    now = datetime.now(timezone.utc)
    today = now.astimezone(_MINSK).date()
    start = datetime.combine(today, time.min, _MINSK).astimezone(timezone.utc)
    tomorrow = start + timedelta(days=1)
    active_stages = await active_stage_catalog(session, organization_id=installation.organization_id)
    ordinary = [key for key, stage in active_stages.items() if stage["kind"] in {"normal", "cond_lost"}]
    terminal = [key for key, stage in active_stages.items() if stage["kind"] in {"won", "lost"}]
    balances = await _open_invoices_by_deal(session, core, installation.organization_id, effective, employee_id,
                                            today) if can_read_book else {}
    admitted = and_(or_(Deal.closed_date.is_(None), Deal.closed_date == ""), tuple_(Deal.funnel, Deal.stage).in_(ordinary))
    if balances:
        owes = _contains_id(session, Deal.id, list(balances), "open_balance_deals")
        admitted = or_(admitted, and_(tuple_(Deal.funnel, Deal.stage).in_(terminal), owes))
    new_deal = and_(Deal.funnel == "new_clients", Deal.stage == "new")

    receipt = DealNextStepTaskReceipt
    receipt_scope = (
        receipt.deal_id == Deal.id,
        receipt.organization_id == installation.organization_id,
        receipt.installation_revision == installation.revision,
    )
    version = receipt.command["version"].as_integer()
    undo_available = await work_undo_available(session)
    receipt_time = receipt.created_at
    start_bound, end_bound = start, tomorrow
    sqlite = session.get_bind().dialect.name == "sqlite"
    if sqlite:
        # SQLite's server default has no fractional part, unlike bound datetimes.
        receipt_time = func.datetime(receipt_time)
        start_bound = start.strftime("%Y-%m-%d %H:%M:%S")
        end_bound = tomorrow.strftime("%Y-%m-%d %H:%M:%S")
    handled = select(receipt.request_key).where(
        *receipt_scope, receipt.command["expected_owner_id"].as_integer() == employee_id, version == 4,
        receipt_time >= start_bound, receipt_time < end_bound,
        active_work_contact(receipt, undo_available),
    ).exists()
    # SQLite CURRENT_TIMESTAMP drops fractions, while Deal stores microseconds.
    created_cutoff = now.replace(tzinfo=None) if sqlite else func.now()
    atomic, meeting = await step_sources_available(session)
    is_bound_meeting = select(DealMeetingStep.task_id).where(
        DealMeetingStep.deal_id == Deal.id, DealMeetingStep.task_id == DealTask.id,
    ).correlate(Deal, DealTask).exists() if meeting else false()
    personal_due = case(
        (or_(DealTask.assignee_id == employee_id, is_bound_meeting), DealTask.due_at)
    )
    if not atomic:
        # Historical queues retain their deadline classification. This fallback never identifies a task.
        current_due = (func.replace(cast(Deal.next_step_at, String), " ", "T") if sqlite
                       else func.to_char(Deal.next_step_at, 'YYYY-MM-DD"T"HH24:MI:SS.US'))
        has_contact_due = select(receipt.request_key).select_from(receipt).join(
            DealTask, DealTask.id == receipt.task_id,
        ).where(
            *receipt_scope, version.in_((3, 4)), receipt.command["next_step"].as_string() == Deal.next_step,
            DealTask.deal_id == Deal.id, DealTask.assignee_id == employee_id, DealTask.status == "open",
            DealTask.due_at == Deal.next_step_at,
            receipt.original_result["after"]["next_step_at"].as_string() == current_due,
        ).correlate(Deal).exists()
        personal_due = case((has_contact_due, Deal.next_step_at), else_=personal_due)
    pending_loss = select(DealLossRequest.deal_id).where(
        DealLossRequest.deal_id == Deal.id, DealLossRequest.state == "pending",
    ).exists()
    intake_enabled = await deal_intake_sources(session)
    eligible = select(
        Deal.id.label("deal_id"), Deal.number.label("deal_number"), Deal.title,
        Deal.counterparty.label("client"), Deal.funnel, Deal.stage, Deal.next_step,
        new_deal.label("new_deal"), handled.label("handled_today"),
        personal_due.label("due"),
        DealTask.id.label("task_id"), DealTask.assignee_id.label("task_assignee_id"),
        Employee.full_name.label("task_assignee_name"), DealTask.due_at.label("task_due_at"),
        DealTask.kind.label("task_kind"),
        has_book_ownership(installation.organization_id).label("book_bound"),
    ).select_from(Deal).outerjoin(DealTask, DealTask.id == current_step_task_id(
        atomic, meeting, intake_enabled=intake_enabled,
    )
    ).outerjoin(Employee, Employee.id == DealTask.assignee_id).where(
        in_work_scope(installation.organization_id, employee_id, intake_enabled),
        # These legacy columns have a database-local, timezone-free default.
        Deal.owner_id == employee_id, Deal.created_at <= created_cutoff,
        ~pending_loss, admitted,
    ).cte("eligible_sales_work")
    step_status = case(
        (eligible.c.due < start.replace(tzinfo=None), "overdue"),
        (eligible.c.due >= tomorrow.replace(tzinfo=None), "future"),
        (eligible.c.due.is_not(None), "today"),
        (func.coalesce(func.trim(eligible.c.next_step), "") == "", "missing"),
        else_="unverified",
    )
    scheduled = or_(eligible.c.handled_today, step_status == "future")
    # Keep urgent scheduled actions above future ones, even if a future deal is new.
    past_due = [key for key, invoices in balances.items() if any(item.overdue_days for item in invoices)]
    priority = case(
        (and_(scheduled, step_status == "future"), 3),
        (_contains_id(session, eligible.c.deal_id, past_due, "past_due_deals"), -1),
        (eligible.c.new_deal, 0), (step_status == "overdue", 1), else_=2,
    )
    queue = select(
        *eligible.c, step_status.label("step_status"), scheduled.label("planned"), priority.label("priority"),
    ).cte("sales_work_queue")
    filtered = select(queue)
    term = search.strip()
    if term:
        invoice_matches = select(DealDocument.id).where(
            DealDocument.deal_id == queue.c.deal_id, DealDocument.kind == "invoice",
            DealDocument.created_at <= func.now(), _contains(DealDocument.number, term, sqlite=sqlite),
        ).exists()
        filtered = filtered.where(or_(
            _contains(queue.c.client, term, sqlite=sqlite),
            _contains(queue.c.deal_number, term, sqlite=sqlite),
            _contains(queue.c.title, term, sqlite=sqlite),
            _contains(cast(queue.c.deal_id, String), term, sqlite=sqlite), invoice_matches,
        ))
    filtered = filtered.cte("filtered_sales_work")
    matches = select(filtered).where(filtered.c.planned.is_(view == "planned")).cte("matched_sales_work")
    order = (matches.c.priority, matches.c.due.nulls_first(), matches.c.deal_id)
    offset = (page - 1) * _PAGE_SIZE
    requested_position = offset + 1
    located_position = None
    alternate_position = None
    next_choice = None
    if locate_deal_id is not None:
        # Rank only authorized rows matching the same search, once for each view.
        ranked = select(filtered.c.deal_id, filtered.c.planned, filtered.c.priority, filtered.c.due, func.row_number().over(
            partition_by=filtered.c.planned,
            order_by=(filtered.c.priority, filtered.c.due.nulls_first(), filtered.c.deal_id),
        ).label("position")).cte("ranked_sales_work")
        target = select(ranked.c.position).where(ranked.c.deal_id == locate_deal_id)
        located_position = target.where(ranked.c.planned.is_(view == "planned")).scalar_subquery()
        alternate_position = target.where(ranked.c.planned.is_(view == "todo")).scalar_subquery()
        selection_position = func.coalesce(located_position, requested_position)
        if visited_deal_ids is not None:
            candidate = ranked.alias("work_successor_candidate")
            anchor = requested_position - 1 if replace_missing else located_position
            needs_candidate = located_position.is_(None) if replace_missing else located_position.is_not(None)
            later = candidate.c.position > anchor
            if replace_missing and successor_order is not None:
                # The old row may have changed lists and now sort by a different deadline.
                due = successor_order.due
                later_due = (
                    or_(candidate.c.due.is_not(None), candidate.c.deal_id > locate_deal_id)
                    if due is None else
                    or_(candidate.c.due > due, and_(candidate.c.due == due, candidate.c.deal_id > locate_deal_id))
                )
                later = or_(
                    candidate.c.priority > successor_order.priority,
                    and_(candidate.c.priority == successor_order.priority, later_due),
                )
            wrapped = case((later, 0), else_=1)
            next_choice = select(
                candidate.c.deal_id, candidate.c.position, candidate.c.priority, candidate.c.due,
                wrapped.label("wrapped"),
            ).where(
                needs_candidate, candidate.c.planned.is_(view == "planned"),
                candidate.c.deal_id != locate_deal_id,
                ~_contains_id(session, candidate.c.deal_id, visited_deal_ids, "visited_work_deals"),
            ).order_by(wrapped, candidate.c.position).limit(1).cte("work_successor")
            if replace_missing:
                selection_position = func.coalesce(
                    located_position, select(next_choice.c.position).scalar_subquery(), requested_position,
                )
        offset = ((selection_position - 1) // _PAGE_SIZE) * _PAGE_SIZE
    selected = select(matches).order_by(*order).offset(offset).limit(_PAGE_SIZE).subquery()
    known = [key for key, invoices in balances.items() if any(item.fixed_payment_term for item in invoices)]
    unknown = [key for key, invoices in balances.items() if any(item.fixed_payment_term is None for item in invoices)]
    loss_time = DealLossResolution.created_at
    if sqlite:
        loss_time = func.datetime(loss_time)
    active_refusal = ~select(SalesWorkRefusalReversal.request_id).where(
        SalesWorkRefusalReversal.request_id == DealLossRequest.id,
        SalesWorkRefusalReversal.undone_at.is_not(None),
    ).exists() if await refusal_undo_available(session) else True
    closed_today = select(func.count(func.distinct(DealLossRequest.deal_id))).join(
        DealLossResolution, DealLossResolution.request_id == DealLossRequest.id,
    ).join(Deal, Deal.id == DealLossRequest.deal_id).join(DealOwnership, DealOwnership.deal_id == Deal.id).where(
        *_work_refusal_scope(installation, actor.id), DealOwnership.organization_id == installation.organization_id,
        Deal.owner_id == employee_id, loss_time >= start_bound, loss_time < end_bound,
        active_refusal,
        ~select(queue.c.deal_id).where(queue.c.deal_id == Deal.id, queue.c.handled_today).correlate(Deal).exists(),
    ).scalar_subquery()
    counts = select(
        func.count().filter(_contains_id(session, queue.c.deal_id, known, "known_due_deals")).label("known_count"),
        func.count().filter(_contains_id(session, queue.c.deal_id, unknown, "unknown_due_deals")).label("unknown_count"),
        func.count().filter(~queue.c.planned).label("todo"),
        func.count().filter(queue.c.planned).label("planned"),
        func.count().filter(queue.c.planned, queue.c.step_status == "today").label("planned_today"),
        (func.count().filter(queue.c.handled_today) + closed_today).label("handled_count"),
        select(func.count()).select_from(matches).scalar_subquery().label("total"),
    ).select_from(queue)
    if located_position is not None:
        counts = counts.add_columns(
            located_position.label("located_position"), alternate_position.label("alternate_position"),
        )
    if next_choice is not None:
        counts = counts.add_columns(
            select(next_choice.c.deal_id).scalar_subquery().label("successor_id"),
            select(next_choice.c.position).scalar_subquery().label("successor_position"),
            select(next_choice.c.priority).scalar_subquery().label("successor_priority"),
            select(next_choice.c.due).scalar_subquery().label("successor_due"),
            select(next_choice.c.wrapped).scalar_subquery().label("successor_wrapped"),
        )
    counts = counts.subquery()
    records = (await session.execute(
        select(counts, selected).select_from(counts.outerjoin(selected, true())).order_by(
            selected.c.priority, selected.c.due.nulls_first(), selected.c.deal_id,
        )
    )).mappings().all()
    counts_row = records[0]
    private_funnels = {row["funnel"] for row in records if row["deal_id"] is not None
                       and row["stage"].startswith(ORGANIZATION_STAGE_PREFIX)}
    private_titles = {}
    if private_funnels:
        from modules.sales.crm_board_columns import organization_stage_columns

        for funnel in private_funnels:
            columns = await organization_stage_columns(session, installation.organization_id, funnel)
            private_titles.update({(funnel, code): column.title for code, column in columns.items()})
    rows = [SalesWorkQueueRow(
        **row, stage_title=private_titles.get(
            (row["funnel"], row["stage"]), active_stages[row["funnel"], row["stage"]]["title"],
        ),
        open_invoices=balances.get(row["deal_id"], []),
        next_step_due=row["due"].replace(tzinfo=timezone.utc) if row["due"] else None,
        next_step_task=CurrentStepTaskOut(
            id=row["task_id"], assignee_id=row["task_assignee_id"],
            assignee_name=(row["task_assignee_name"] or "").strip() or None,
            due_at=row["task_due_at"], kind=row["task_kind"],
        ) if row["task_id"] is not None else None,
    ) for row in records if row["deal_id"] is not None]
    if has_permission(core, effective, "sales.deal.write"):
        from modules.sales.work_drafts import visible_draft_outcomes

        outcomes = await visible_draft_outcomes(
            session, installation.organization_id, installation.revision, actor.id, today, [row.deal_id for row in rows],
        )
        for row in rows:
            row.draft_outcome = outcomes.get(row.deal_id)
        if can_read_book:
            await _attach_own_promises(session, rows, installation, actor.id, undo_available)
    position = counts_row.get("located_position")
    if position is not None:
        page = (position - 1) // _PAGE_SIZE + 1
    alternate_position = counts_row.get("alternate_position")
    alternate_location = None
    if alternate_position is not None:
        alternate_location = SalesWorkAlternateLocation(
            view="todo" if view == "planned" else "planned", page=(alternate_position - 1) // _PAGE_SIZE + 1,
        )
    successor_position = counts_row.get("successor_position")
    successor = None
    next_order = None
    if successor_position is not None:
        successor_page = (successor_position - 1) // _PAGE_SIZE + 1
        successor = SalesWorkSuccessor(
            deal_id=counts_row["successor_id"], page=successor_page,
            wrapped=bool(counts_row["successor_wrapped"]),
        )
        next_order = SalesWorkOrderKey(priority=counts_row["successor_priority"], due=counts_row["successor_due"])
        if replace_missing:
            page = successor_page
    due_status = "unverified" if not counts_row["known_count"] else "partial" if counts_row["unknown_count"] else "confirmed"
    return SalesWorkQueuePage(
        date=today, organization_id=installation.organization_id,
        installation_revision=installation.revision, employee_id=employee_id, view=view, page=page,
        located_deal_id=locate_deal_id if position is not None else None,
        alternate_location=alternate_location, successor=successor, successor_order=next_order,
        payment_due_status=due_status, invoice_balance_access="available" if can_read_book else "unavailable",
        total=counts_row["total"], todo=counts_row["todo"], planned=counts_row["planned"],
        planned_today=counts_row["planned_today"], handled_today=counts_row["handled_count"], rows=rows,
    )


async def get_sales_work_history(
    deal_id: Annotated[int | None, Query(ge=1)] = None,
    page: Annotated[int, Query(ge=1, le=100_000)] = 1,
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    claimed: CurrentUser = Depends(require_permission("sales.deal.read")),
) -> SalesWorkHistoryPage:
    installation, actor, effective = await _work_read_context(session, core, claimed)
    if not has_permission(core, effective, "sales.deal.write"):
        raise HTTPException(403, "Требуется право работы со сделками")
    access = await get_deal_access_for_user(session, effective)
    receipt = DealNextStepTaskReceipt
    intake_enabled = await deal_intake_sources(session)
    contacts = scope_deals(
        select(receipt.request_key, receipt.created_at, receipt.deal_id, literal("contact").label("kind"))
        .join(Deal, Deal.id == receipt.deal_id)
        .where(
            in_work_scope(installation.organization_id, actor.employee_id, intake_enabled),
            receipt.organization_id == installation.organization_id,
            receipt.installation_revision == installation.revision,
            receipt.actor_user_id == actor.id,
            receipt.command["version"].as_integer() == 4,
        ), access,
    )
    loss, resolution = DealLossRequest, DealLossResolution
    refusals = scope_deals(
        select(loss.id, resolution.created_at, loss.deal_id, literal("refusal"))
        .join(resolution, resolution.request_id == loss.id)
        .join(Deal, Deal.id == loss.deal_id)
        .join(DealOwnership, DealOwnership.deal_id == Deal.id)
        .where(
            DealOwnership.organization_id == installation.organization_id,
            *_work_refusal_scope(installation, actor.id),
        ), access,
    )
    if deal_id is not None:
        contacts = contacts.where(Deal.id == deal_id)
        refusals = refusals.where(Deal.id == deal_id)
    matches = union_all(contacts, refusals).cte("visible_sales_work_history")
    keys = select(matches).order_by(matches.c.created_at.desc(), matches.c.request_key.desc(), matches.c.kind).offset(
        (page - 1) * _PAGE_SIZE,
    ).limit(_PAGE_SIZE).subquery()
    count = select(func.count().label("total")).select_from(matches).subquery()
    records = (await session.execute(
        select(count.c.total, receipt, OutboxEvent, loss, resolution, LossReason.title, Deal.number, Deal.counterparty)
        .select_from(count.outerjoin(keys, true()))
        .outerjoin(receipt, and_(keys.c.kind == "contact", receipt.request_key == keys.c.request_key))
        .outerjoin(loss, and_(keys.c.kind == "refusal", loss.id == keys.c.request_key))
        .outerjoin(resolution, resolution.request_id == loss.id)
        .outerjoin(LossReason, LossReason.code == loss.command["reason_code"].as_string())
        .outerjoin(Deal, Deal.id == keys.c.deal_id)
        .outerjoin(OutboxEvent, OutboxEvent.id == receipt.event_id)
        .order_by(keys.c.created_at.desc(), keys.c.request_key.desc(), keys.c.kind)
    )).all()
    undo_available = await work_undo_available(session)
    contact_keys = [stored.request_key for _, stored, *_ in records if stored is not None]
    refusal_keys = [loss_row.id for _, _, _, loss_row, *_ in records if loss_row is not None]
    reversals = {}
    refusal_reversals = {}
    latest = None
    today = datetime.now(_MINSK).date()
    if undo_available and contact_keys:
        reversals = {row.request_key: row.undone_at for row in await session.scalars(
            select(SalesWorkContactReversal).where(SalesWorkContactReversal.request_key.in_(contact_keys)),
        )}
    if refusal_keys and await refusal_undo_available(session):
        reversal = SalesWorkRefusalReversal
        refusal_reversals = {item.request_id: item for item in (await session.execute(
            select(reversal.request_id, reversal.source_event_id, reversal.undone_at,
                   reversal.basis["draft"]["work_day"].as_string().label("work_day"))
            .where(reversal.request_id.in_(refusal_keys)),
        )).all()}
    if (undo_available and contact_keys) or refusal_reversals:
        latest = await latest_work_action_event_id(session, installation.organization_id, installation.revision, actor.id)
    rows = []
    for _, stored, event, loss_row, terminal, reason, number, client in records:
        if stored is None and loss_row is None:
            continue
        can_undo = False
        undone_at = None
        work_day = None
        if loss_row is not None:
            if (terminal is None or loss_row.command_hash != snapshot_hash(loss_row.command)
                    or loss_row.digest != request_digest(loss_row)):
                raise HTTPException(409, "История отказа требует сверки")
            final = resolution_output(terminal)
            if (final["resolution_id"] != loss_row.id or final["actor"] != loss_row.actor
                    or final["snapshot"]["request_digest"] != loss_row.digest
                    or final["snapshot"]["deal_id"] != loss_row.deal_id
                    or final["snapshot"]["organization_id"] != loss_row.organization_id):
                raise HTTPException(409, "История отказа требует сверки")
            request_key, saved_deal, saved_at = loss_row.id, loss_row.deal_id, terminal.created_at
            contact = SalesWorkHistoryRefusal(
                reason=reason or loss_row.command["reason_code"], note=loss_row.command["comment"],
            )
            next_step = next_step_due = None
            refusal_reversal = refusal_reversals.get(loss_row.id)
            if refusal_reversal is not None:
                undone_at = refusal_reversal.undone_at
                if refusal_reversal.source_event_id == latest and undone_at is None:
                    can_undo = refusal_reversal.work_day == today.isoformat()
                    if can_undo:
                        work_day = today
        else:
            result = verify_next_step_task_receipt(stored, event)
            if not isinstance(result, SalesWorkContactReceiptOut):
                raise HTTPException(409, "История контакта требует сверки")
            request_key, saved_deal, saved_at = result.request_key, result.deal_id, stored.created_at
            contact, next_step, next_step_due = result.contact, result.after.next_step, result.task.due_at
            undone_at = reversals.get(stored.request_key)
            basis = stored.original_result.get("undo_basis") or {}
            can_undo = stored.event_id == latest and undone_at is None and basis.get("undo_version") == 1 and bool(
                basis.get("deal_revision") and basis.get("deal_invoices_sha256"),
            )
            if can_undo:
                work_day = date.fromisoformat(stored.original_result["draft_recovery"]["work_day"])
                can_undo = work_day == today
                if not can_undo:
                    work_day = None
        if saved_at.tzinfo is None:
            saved_at = saved_at.replace(tzinfo=timezone.utc)
        rows.append(SalesWorkHistoryRow(
            request_key=request_key, deal_id=saved_deal, deal_number=number, client=client,
            deal_url=f"/crm/deals/{saved_deal}", saved_by=actor.full_name or actor.username,
            saved_at=saved_at, contact=contact, next_step=next_step, next_step_due=next_step_due,
            can_undo=can_undo, undone_at=undone_at,
            work_day=work_day,
        ))
    return SalesWorkHistoryPage(
        organization_id=installation.organization_id, installation_revision=installation.revision,
        page=page, total=records[0].total, rows=rows,
        principal=f"app_user:{actor.id}" if undo_available else None,
    )
