"""Private evidence and compensation for a finalized My Work refusal."""

from datetime import datetime, timezone
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import JSON, BigInteger, CheckConstraint, DateTime, ForeignKey, String, select, text
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.domain.models import OutboxEvent
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, require_permission
from core.services.logistics import snapshot_hash
from modules.sales.access import DealAccess, get_deal_access
from modules.sales.deal_loss import (
    DealLossRequest,
    DealLossResolution,
    closing_checks,
    composition,
    context,
    kind_map,
    pending,
    request_digest,
    require_work_owner,
    resolution_output,
)
from modules.sales.events import DEAL_REOPENED_EVENT
from modules.sales.models import DealStageEvent
from modules.sales.next_step_command import (
    _current_actor_and_access,
    _installation_context,
    command_hash,
    work_contact_invoice_digest,
    work_contact_revision,
)
from modules.sales.repository import record_stage
from modules.sales.schemas import SalesWorkDraftRecovery
from modules.sales.work_undo import (
    WorkContactUndoInput,
    WorkContactUndoResult,
    latest_work_action_event_id,
)

_MINSK = ZoneInfo("Europe/Minsk")


class SalesWorkRefusalReversal(Base):
    __tablename__ = "work_refusal_reversal"
    __table_args__ = (
        CheckConstraint(
            "(undone_at IS NULL AND restored_draft_revision IS NULL AND restored_stage_event_id IS NULL) OR "
            "(undone_at IS NOT NULL AND restored_draft_revision IS NOT NULL AND restored_draft_revision >= 3 "
            "AND restored_stage_event_id IS NOT NULL)",
            name="work_refusal_reversal_complete",
        ),
        {"schema": "sales"},
    )
    request_id: Mapped[str] = mapped_column(String(36), ForeignKey("sales.deal_loss_resolution.request_id"),
                                           primary_key=True)
    source_event_id: Mapped[int] = mapped_column(ForeignKey("outbox_event.id"), unique=True)
    basis: Mapped[dict] = mapped_column(JSON)
    undone_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    restored_draft_revision: Mapped[int | None] = mapped_column(BigInteger)
    restored_stage_event_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal_stage_event.id"), unique=True)


class RefusalBefore(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    closed_date: str | None
    lost_reason_code: str | None
    lost_comment: str | None
    stage_changed_at: datetime


class RefusalUndoBasis(BaseModel):
    model_config = ConfigDict(extra="forbid")

    before: RefusalBefore
    draft: SalesWorkDraftRecovery
    deal_revision: int = Field(gt=0)
    loss_stage_event_id: int = Field(gt=0)
    invoices_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")
    expected_reservation_ids: list[int]


async def refusal_undo_available(session) -> bool:
    if session.get_bind().dialect.name != "postgresql":
        return False
    return bool(await session.scalar(text("SELECT to_regclass('sales.work_refusal_reversal') IS NOT NULL")))


async def prepare_refusal_undo(session, deal, organization_id, actor_id, data):
    from modules.sales.work_drafts import consume_sales_work_draft

    selected = data.work.draft
    if selected.work_day != datetime.now(_MINSK).date() or not await refusal_undo_available(session):
        raise HTTPException(409, "День или версия рабочего места изменились. Откройте очередь заново.")
    draft = await consume_sales_work_draft(
        session, organization_id=organization_id, installation_revision=data.work.installation_revision,
        actor_user_id=actor_id, deal_id=deal.id, work_day=selected.work_day, outcome="refusal",
        revision=selected.revision,
    )
    if (not draft.content.refusal_confirmed or draft.content.refusal_reason != data.reason_code
            or draft.content.refusal_comment != data.comment):
        raise HTTPException(409, "Подтверждение отказа отличается от черновика. Проверьте причину и комментарий.")
    return RefusalBefore.model_validate(deal), draft


async def save_refusal_undo_basis(session, core, row, deal, stage_event, event_payload, prepared):
    await session.flush()
    revision = await work_contact_revision(session, deal.id, lock=True)
    if revision is None:
        raise HTTPException(409, "Не удалось подтвердить версию сделки после отказа")
    before, draft = prepared
    gateway = core.services.procurement_source
    if gateway is None:
        raise HTTPException(503, "Не удалось подтвердить ожидаемые резервы сделки")
    basis = RefusalUndoBasis(
        before=before, draft=draft, deal_revision=revision, loss_stage_event_id=stage_event.id,
        invoices_sha256=await work_contact_invoice_digest(session, core, row.organization_id, deal.id),
        expected_reservation_ids=await gateway.deal_expected_reservation_ids(session, row.organization_id, deal.id),
    ).model_dump(mode="json")
    source = core.event_bus.emit(session, "sales.deal.loss_finalized", {
        **event_payload, "work_refusal_undo_sha256": command_hash(basis),
    })
    await session.flush()
    session.add(SalesWorkRefusalReversal(request_id=row.id, source_event_id=source.id, basis=basis))


def _verified_refusal_basis(row, terminal, source, reversal):
    final = resolution_output(terminal)
    expected = {
        "deal_id": row.deal_id, "organization_id": row.organization_id, "request_id": row.id,
        "resolution_id": terminal.id, "digest": terminal.digest, "by": row.actor,
        "work_refusal_undo_sha256": command_hash(reversal.basis),
    }
    if (row.state != "finalized" or terminal.action != "finalized"
            or row.command_hash != snapshot_hash(row.command) or row.digest != request_digest(row)
            or final["actor"] != row.actor or final["snapshot"]["request_digest"] != row.digest
            or final["snapshot"]["deal_id"] != row.deal_id or final["snapshot"]["organization_id"] != row.organization_id
            or source is None or source.event_type != "sales.deal.loss_finalized" or source.payload != expected):
        raise HTTPException(409, "Квитанция отказа требует сверки")
    try:
        basis = RefusalUndoBasis.model_validate(reversal.basis)
    except ValidationError as exc:
        raise HTTPException(409, "Основание отмены отказа требует сверки") from exc
    if row.command["work"].get("draft") != basis.draft.model_dump(mode="json", exclude={"content"}):
        raise HTTPException(409, "Черновик отказа требует сверки")
    return basis


async def work_refusal_reservations_to_release(session, payload, event_id):
    saved = (await session.execute(
        select(SalesWorkRefusalReversal, DealLossRequest, DealLossResolution, OutboxEvent)
        .select_from(SalesWorkRefusalReversal)
        .join(DealLossRequest, DealLossRequest.id == SalesWorkRefusalReversal.request_id)
        .join(DealLossResolution, DealLossResolution.request_id == DealLossRequest.id)
        .join(OutboxEvent, OutboxEvent.id == SalesWorkRefusalReversal.source_event_id)
        .where(DealLossRequest.id == payload["request_id"]),
    )).one_or_none()
    if saved is None:
        raise ValueError("Work refusal reservation release requires its exact receipt")
    reversal, row, terminal, source = saved
    if source.payload != payload or (event_id is not None and source.id != event_id):
        raise ValueError("Work refusal reservation release differs from the exact outbox event")
    return _verified_refusal_basis(row, terminal, source, reversal).expected_reservation_ids


async def undo_work_refusal(
    deal_id: int,
    request_key: UUID,
    payload: WorkContactUndoInput,
    session=Depends(get_session),
    core=Depends(get_core),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
) -> WorkContactUndoResult:

    try:
        deal, docs, source_actor, effective = await context(session, core, user, access, deal_id, payload.organization_id)
        await _installation_context(session, deal_id, payload.organization_id, payload.installation_revision)
        actor, effective, _, _ = await _current_actor_and_access(session, core, effective, deal)
        principal = f"app_user:{actor.id}"
        if payload.expected_principal != principal:
            raise HTTPException(409, "Учётная запись изменилась. Откройте историю заново.")
        row = await session.get(DealLossRequest, str(request_key), populate_existing=True)
        identity = row.command.get("work", {}) if row is not None else {}
        if (row is None or (row.deal_id, row.organization_id, row.actor) != (deal_id, payload.organization_id, source_actor)
                or not isinstance(identity, dict) or identity.get("principal") != principal
                or identity.get("installation_revision") != payload.installation_revision
                or deal.owner_id != actor.employee_id):
            raise HTTPException(404, "Сохранённый отказ не найден")
        await require_work_owner(session, deal, actor)
        reversal = await session.get(SalesWorkRefusalReversal, row.id, populate_existing=True) if (
            await refusal_undo_available(session)) else None
        if reversal is None:
            raise HTTPException(409, "Для этого отказа нет подтверждённых данных для отмены")
        terminal = await session.scalar(select(DealLossResolution).where(DealLossResolution.request_id == row.id))
        if terminal is None:
            raise HTTPException(409, "Квитанция отказа требует сверки")
        source = await session.get(OutboxEvent, reversal.source_event_id, populate_existing=True)
        basis = _verified_refusal_basis(row, terminal, source, reversal)
        replayed = reversal.undone_at is not None
        if replayed:
            event = await session.get(DealStageEvent, reversal.restored_stage_event_id)
            if (event is None or event.id <= basis.loss_stage_event_id
                    or (event.deal_id, event.from_stage, event.to_stage, event.changed_by)
                    != (deal_id, row.snapshot["lost_stage"], row.snapshot["stage"], source_actor)):
                raise HTTPException(409, "Квитанция отмены отказа требует сверки")
        else:
            if (basis.draft.work_day != datetime.now(_MINSK).date()
                    or await latest_work_action_event_id(
                        session, row.organization_id, payload.installation_revision, actor.id,
                    ) != source.id):
                raise HTTPException(409, "Доступна отмена последнего результата за текущий день")
            await _restore_refusal(session, core, effective, deal, docs, row, basis, reversal, actor.id, source_actor)
        result = WorkContactUndoResult(
            request_key=request_key, deal_id=deal_id, organization_id=row.organization_id,
            installation_revision=payload.installation_revision, undone_at=reversal.undone_at,
            draft_work_day=basis.draft.work_day, draft_revision=reversal.restored_draft_revision, replayed=replayed,
        )
        if replayed:
            await session.rollback()
        else:
            await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise


async def _restore_refusal(session, core, user, deal, docs, row, basis, reversal, actor_id, source_actor):
    from modules.sales.work_drafts import restore_sales_work_draft

    snapshot = row.snapshot
    kinds = await kind_map(session, deal.funnel)
    if (await pending(session, deal.id) or (deal.funnel, deal.stage) != (snapshot["funnel"], snapshot["lost_stage"])
            or kinds.get(deal.stage) != "lost" or kinds.get(snapshot["stage"]) not in {"normal", "cond_lost"}
            or composition(docs) != snapshot["invoices"]):
        raise HTTPException(409, "После отказа изменились этап или документы сделки")
    if await closing_checks(session, core, user, row.organization_id, deal.id, docs, work=True):
        raise HTTPException(409, "После отказа изменилось состояние отгрузки или расчётов")
    if await work_contact_revision(session, deal.id, lock=True) != basis.deal_revision:
        raise HTTPException(409, "После отказа изменились сделка, задача или документы")
    if await work_contact_invoice_digest(session, core, row.organization_id, deal.id) != basis.invoices_sha256:
        raise HTTPException(409, "После отказа изменились расчёты по счетам")
    restored_revision = await restore_sales_work_draft(
        session, organization_id=row.organization_id, installation_revision=row.command["work"]["installation_revision"],
        actor_user_id=actor_id, deal_id=deal.id, outcome="refusal", recovery=basis.draft,
    )
    restored_stage = record_stage(session, deal, snapshot["stage"], by=source_actor)
    for field, value in basis.before.model_dump().items():
        setattr(deal, field, value)
    await session.flush()
    reversal.restored_stage_event_id = restored_stage.id
    reversal.restored_draft_revision = restored_revision
    reversal.undone_at = datetime.now(timezone.utc)
    core.event_bus.emit(session, DEAL_REOPENED_EVENT, {
        "deal_id": deal.id, "entity_ref": f"deal:{deal.id}",
        "from_stage": snapshot["lost_stage"], "to_stage": snapshot["stage"],
        "by": source_actor, "work_refusal_request_id": row.id,
    })
