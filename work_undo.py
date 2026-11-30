"""Atomically undo one authenticated seller contact and restore its draft."""

from datetime import date, datetime, timezone
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr
from sqlalchemy import and_, select, text, union_all
from sqlalchemy.ext.asyncio import AsyncSession

from core.domain.models import OutboxEvent
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, require_permission
from core.services.crm_work_intake import deal_intake_sources
from modules.sales.access import DealAccess, get_deal_access
from modules.sales.current_step import current_step_task_id
from modules.sales.deal_loss import DealLossRequest, DealLossResolution, assert_not_pending
from modules.sales.models import (
    Deal,
    DealMeetingStep,
    DealNextStepBinding,
    DealNextStepTaskReceipt,
    DealTask,
    SalesWorkContactReversal,
)
from modules.sales.next_step_command import (
    _current_actor_and_access,
    _prepare_command_scope,
    _receipt_for_key,
    _snapshot_v3,
    _verified_receipt,
    work_contact_invoice_digest,
    work_contact_revision,
    work_task_digest,
)
from modules.sales.schemas import (
    SalesWorkContactReceiptOut,
    SalesWorkDraftRecovery,
    SalesWorkPaymentPromise,
    SalesWorkUndoBasis,
)

_MINSK = ZoneInfo("Europe/Minsk")


class WorkContactUndoInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    expected_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$", max_length=40)


class WorkContactUndoResult(BaseModel):
    request_key: UUID
    deal_id: int
    organization_id: int
    installation_revision: int
    undone_at: datetime
    draft_work_day: date
    draft_revision: int
    replayed: bool = False


async def work_undo_available(session: AsyncSession) -> bool:
    if session.get_bind().dialect.name != "postgresql":
        return False
    return bool(await session.scalar(text("SELECT to_regclass('sales.work_contact_reversal') IS NOT NULL")))


def active_work_contact(receipt, undo_available: bool):
    if not undo_available:
        return True
    return ~select(SalesWorkContactReversal.request_key).where(
        SalesWorkContactReversal.request_key == receipt.request_key,
    ).exists()


async def latest_work_action_event_id(session, organization_id, installation_revision, actor_user_id):
    receipt = DealNextStepTaskReceipt
    own_contact = select(receipt.event_id.label("event_id")).where(
        receipt.organization_id == organization_id, receipt.installation_revision == installation_revision,
        receipt.actor_user_id == actor_user_id, receipt.command["version"].as_integer() == 4,
    )
    loss, terminal = DealLossRequest, DealLossResolution
    own_refusal = select(OutboxEvent.id.label("event_id")).select_from(loss).join(
        terminal, terminal.request_id == loss.id,
    ).join(OutboxEvent, and_(
        OutboxEvent.event_type == "sales.deal.loss_finalized",
        OutboxEvent.payload["request_id"].as_string() == loss.id,
        OutboxEvent.payload["resolution_id"].as_string() == terminal.id,
        OutboxEvent.payload["digest"].as_string() == terminal.digest,
    )).where(
        loss.organization_id == organization_id, loss.state == "finalized", terminal.action == "finalized",
        loss.command["work"]["installation_revision"].as_integer() == installation_revision,
        loss.command["work"]["principal"].as_string() == f"app_user:{actor_user_id}",
    )
    actions = union_all(own_contact, own_refusal).subquery()
    return await session.scalar(select(actions.c.event_id).order_by(actions.c.event_id.desc()).limit(1))


async def undo_work_contact(
    deal_id: int,
    request_key: UUID,
    payload: WorkContactUndoInput,
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
) -> WorkContactUndoResult:
    from modules.sales.work_drafts import restore_sales_work_draft

    try:
        deal, ownership = await _prepare_command_scope(
            session, core, user, access, deal_id, payload.organization_id, payload.installation_revision,
            work_contact=True,
        )
        actor, effective, fresh_access, _ = await _current_actor_and_access(session, core, user, deal)
        await ownership.check_actor(session, actor, deal)
        if payload.expected_principal != f"app_user:{actor.id}":
            raise HTTPException(409, "Учётная запись изменилась. Откройте историю заново.")
        stored = await _receipt_for_key(session, str(request_key))
        if stored is None or (
            stored.deal_id, stored.organization_id, stored.installation_revision, stored.actor_user_id,
        ) != (deal_id, ownership.organization_id, payload.installation_revision, actor.id):
            raise HTTPException(404, "Сохранённый контакт не найден")
        result = await _verified_receipt(session, stored)
        if (not isinstance(result, SalesWorkContactReceiptOut)
                or "undo_basis" not in stored.original_result or not await work_undo_available(session)):
            raise HTTPException(409, "Для этого контакта нет подтверждённых данных для отмены")
        basis = SalesWorkUndoBasis.model_validate(stored.original_result["undo_basis"])
        if basis.undo_version != 1 or basis.deal_revision is None or basis.deal_invoices_sha256 is None:
            raise HTTPException(409, "Для этого контакта нет подтверждённых данных для отмены")
        recovery = SalesWorkDraftRecovery.model_validate(stored.original_result["draft_recovery"])

        existing = await session.get(SalesWorkContactReversal, str(request_key), populate_existing=True)
        if existing is not None:
            response = _undo_result(stored, recovery, existing, replayed=True)
            await session.rollback()
            return response

        if recovery.work_day != datetime.now(_MINSK).date() or await latest_work_action_event_id(
            session, organization_id=stored.organization_id, installation_revision=stored.installation_revision,
            actor_user_id=actor.id,
        ) != stored.event_id:
            raise HTTPException(409, "Доступна отмена последнего результата за текущий день")
        await assert_not_pending(session, deal_id)
        ids = [stored.task_id]
        if basis.prior_task is not None:
            ids.append(basis.prior_task.id)
        tasks = {task.id: task for task in await session.scalars(
            select(DealTask).where(DealTask.deal_id == deal_id, DealTask.id.in_(ids))
            .order_by(DealTask.id).with_for_update().execution_options(populate_existing=True)
        )}
        current_task_id = current_step_task_id(True, True, intake_enabled=await deal_intake_sources(session))
        active_task = await session.scalar(select(current_task_id).select_from(Deal).where(Deal.id == deal_id))
        if isinstance(result.contact, SalesWorkPaymentPromise):
            if not ownership.book_bound:
                raise HTTPException(409, "Проверьте подтверждённое юрлицо сделки")
            # Follow the invoice-to-revision lock order of direct invoice updates.
            from modules.sales.invoice_settlements import current_invoice_receivable

            receivable = await current_invoice_receivable(
                session, core, effective, fresh_access, ownership.organization_id, result.contact.document_id,
                datetime.now(_MINSK).date(), deal_id=deal_id, include_evidence=True,
            )
            if receivable.get("evidence_sha256") != basis.receivable_sha256:
                raise HTTPException(409, "После контакта изменилось основание обещания оплаты")
        if (await work_contact_revision(session, deal_id, lock=True) != basis.deal_revision
                or active_task != stored.task_id or stored.task_id not in tasks
                or _snapshot_v3(deal) != result.after):
            raise HTTPException(409, "После контакта изменились сделка, задача или распределение оплаты")
        if basis.prior_task is not None:
            prior = tasks.get(basis.prior_task.id)
            if prior is None or work_task_digest(prior) != basis.prior_task.sha256:
                raise HTTPException(409, "Прежняя задача изменилась")
        if await work_contact_invoice_digest(session, core, ownership.organization_id, deal_id) != basis.deal_invoices_sha256:
            raise HTTPException(409, "После контакта изменились расчёты по счетам сделки")

        draft_revision = await restore_sales_work_draft(
            session, organization_id=ownership.organization_id, installation_revision=payload.installation_revision,
            actor_user_id=actor.id, deal_id=deal_id, outcome=result.contact.outcome, recovery=recovery,
        )
        deal.next_step = result.before.next_step
        deal.next_step_at = datetime.fromisoformat(result.before.next_step_at) if result.before.next_step_at else None
        tasks[stored.task_id].status = "canceled"
        await session.flush()
        if basis.prior_task is not None:
            binding_model = DealNextStepBinding if basis.prior_task.source == "atomic" else DealMeetingStep
            session.add(binding_model(deal_id=deal_id, task_id=basis.prior_task.id))
            await session.flush()
        restored_task = await session.scalar(select(current_task_id).select_from(Deal).where(Deal.id == deal_id))
        if restored_task != (basis.prior_task.id if basis.prior_task else None):
            raise HTTPException(409, "Не удалось подтвердить восстановленный следующий шаг")

        marker = SalesWorkContactReversal(
            request_key=str(request_key), undone_at=datetime.now(timezone.utc), restored_draft_revision=draft_revision,
        )
        session.add(marker)
        response = _undo_result(stored, recovery, marker)
        await session.commit()
        return response
    except Exception:
        await session.rollback()
        raise


def _undo_result(stored, recovery, marker, *, replayed=False):
    return WorkContactUndoResult(
        request_key=stored.request_key, deal_id=stored.deal_id, organization_id=stored.organization_id,
        installation_revision=stored.installation_revision, undone_at=marker.undone_at,
        draft_work_day=recovery.work_day, draft_revision=marker.restored_draft_revision, replayed=replayed,
    )
