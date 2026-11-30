"""Versioned purchasing deadline and recorded tender submission in CRM."""

from datetime import datetime, timezone
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StringConstraints
from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    event,
    select,
    text,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.runtime.core import Core
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, require_permission
from modules.sales.access import DealAccess, get_deal_access, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership, immutable
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.crm_deal_rules import read_deal_card_rules, require_deal_rules
from modules.sales.deal_loss import guard_patch, lock_mutation
from modules.sales.documents import digest
from modules.sales.models import Deal
from modules.sales.repository import record_stage
from modules.sales.stages import active_board_stages, lock_stage_catalog
from modules.sales.work_intake import card_intake_organization

FUNNEL = "tenders"
ANNOUNCED = "tn_announced"
SUBMITTED = "tn_submitted"
BIDDING = "tn_bidding"
PROTECTED_STAGES = {(FUNNEL, SUBMITTED), (FUNNEL, BIDDING)}
PRIMARY_FACT = text("action = 'submit'")
ENTRY_SHAPE = """
    (action = 'deadline' AND deadline_version IS NULL AND submitted_at IS NULL
      AND stage_event_id IS NULL AND late_reason IS NULL AND correction_reason IS NULL)
    OR (action IN ('submit', 'correct') AND deadline_version IS NOT NULL AND submitted_at IS NOT NULL
      AND ((action = 'submit' AND stage_event_id IS NOT NULL AND correction_reason IS NULL)
        OR (action = 'correct' AND stage_event_id IS NULL AND correction_reason IS NOT NULL))
      AND ((submitted_at > deadline_at AND late_reason IS NOT NULL)
        OR (submitted_at <= deadline_at AND late_reason IS NULL)))
"""


class TenderEntry(Base):
    __tablename__ = "deal_tender_entry"
    __table_args__ = (
        UniqueConstraint("deal_id", "request_key", name="uq_deal_tender_entry_request"),
        CheckConstraint(ENTRY_SHAPE, name="tender_entry_shape"),
        Index("ix_deal_tender_entry_deal_version", "deal_id", "id"),
        Index("uq_deal_tender_entry_first_submission", "deal_id", unique=True,
              sqlite_where=PRIMARY_FACT, postgresql_where=PRIMARY_FACT),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    organization_id: Mapped[int | None] = mapped_column(ForeignKey("accounting.organization.id"))
    action: Mapped[str] = mapped_column(String(12))
    request_key: Mapped[str] = mapped_column(String(36))
    request_digest: Mapped[str] = mapped_column(String(64))
    actor: Mapped[str] = mapped_column(String(200))
    actor_subject: Mapped[str] = mapped_column(String(256))
    recorded_at: Mapped[datetime] = mapped_column(DateTime)
    deadline_at: Mapped[datetime] = mapped_column(DateTime)
    deadline_version: Mapped[int | None] = mapped_column()
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime)
    late_reason: Mapped[str | None] = mapped_column(String(240))
    correction_reason: Mapped[str | None] = mapped_column(String(240))
    stage_event_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal_stage_event.id"))


event.listen(TenderEntry, "before_update", immutable)
event.listen(TenderEntry, "before_delete", immutable)

Version = Annotated[int, Field(strict=True, gt=0)]
Reason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=240)]


class TenderCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_key: UUID


class SaveDeadline(TenderCommand):
    action: Literal["deadline"]
    expected_deadline_version: Version | None
    deadline_at: AwareDatetime


class SubmitTender(TenderCommand):
    action: Literal["submit"]
    expected_deadline_version: Version
    submitted_at: AwareDatetime | None = None
    late_reason: Reason | None = None


class CorrectSubmission(TenderCommand):
    action: Literal["correct"]
    expected_submission_version: Version
    submitted_at: AwareDatetime
    late_reason: Reason | None = None
    correction_reason: Reason


TenderWrite = Annotated[SaveDeadline | SubmitTender | CorrectSubmission, Field(discriminator="action")]


class TenderEntryOut(BaseModel):
    version: int
    action: Literal["deadline", "submit", "correct"]
    deadline_at: datetime
    deadline_version: int
    submitted_at: datetime | None
    late: bool
    late_reason: str | None
    correction_reason: str | None
    recorded_at: datetime
    actor: str
    stage_event_id: int | None


class TenderContext(BaseModel):
    stage: str
    now: datetime
    deadline: TenderEntryOut | None
    submission: TenderEntryOut | None
    history: list[TenderEntryOut]
    next_before: int | None


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(value: datetime) -> datetime:
    try:
        return value.astimezone(timezone.utc)
    except OverflowError:
        raise HTTPException(422, "Укажите допустимую дату и время тендера") from None


def _view(entry: TenderEntry) -> TenderEntryOut:
    return TenderEntryOut(
        version=entry.id, action=entry.action, deadline_at=entry.deadline_at.replace(tzinfo=timezone.utc),
        deadline_version=entry.deadline_version or entry.id,
        submitted_at=entry.submitted_at.replace(tzinfo=timezone.utc) if entry.submitted_at is not None else None,
        late=entry.late_reason is not None, late_reason=entry.late_reason, correction_reason=entry.correction_reason,
        recorded_at=entry.recorded_at.replace(tzinfo=timezone.utc), actor=entry.actor, stage_event_id=entry.stage_event_id,
    )


async def _latest(session: AsyncSession, deal_id: int, *actions: str) -> TenderEntry | None:
    return await session.scalar(select(TenderEntry).where(
        TenderEntry.deal_id == deal_id, TenderEntry.action.in_(actions),
    ).order_by(TenderEntry.id.desc()).limit(1))


def tender_submission_required() -> HTTPException:
    return HTTPException(422, {"code": "crm_stage_fields_required", "missing": ["tender_submission"]})


async def guard_tender_stage(
    session: AsyncSession, deal: Deal, target: tuple[str, str], *, undo: bool = False,
) -> None:
    if target == (FUNNEL, SUBMITTED):
        if not undo or await _latest(session, deal.id, "submit", "correct") is None:
            raise tender_submission_required()
    if target == (FUNNEL, BIDDING) and (deal.funnel != FUNNEL or deal.stage == ANNOUNCED):
        raise tender_submission_required()
    if target == (FUNNEL, ANNOUNCED) and target != (deal.funnel, deal.stage):
        if await _latest(session, deal.id, "submit", "correct") is not None:
            raise HTTPException(409, "Подача уже зафиксирована. Исправьте запись в карточке тендера.")


router = APIRouter(route_class=PrivateNoStoreRoute)


@router.get("/deals/{deal_id}/tender", response_model=TenderContext)
async def read_tender(
    deal_id: int,
    before: int | None = Query(default=None, gt=0),
    session: AsyncSession = Depends(get_session),
    _: CurrentUser = Depends(require_permission("sales.deal.read")),
    access: DealAccess = Depends(get_deal_access),
):
    deal = await visible_deal_or_404(session, deal_id, access)
    if deal.funnel != FUNNEL:
        raise HTTPException(404, "Тендерная сделка не найдена")
    query = select(TenderEntry).where(TenderEntry.deal_id == deal_id)
    if before is not None:
        query = query.where(TenderEntry.id < before)
    entries = (await session.scalars(query.order_by(TenderEntry.id.desc()).limit(21))).all()
    deadline = await _latest(session, deal_id, "deadline")
    submission = await _latest(session, deal_id, "submit", "correct")
    return TenderContext(
        stage=deal.stage, now=_now(), deadline=_view(deadline) if deadline is not None else None,
        submission=_view(submission) if submission is not None else None, history=[_view(row) for row in entries[:20]],
        next_before=entries[19].id if len(entries) > 20 else None,
    )


def _request_digest(payload: TenderWrite) -> str:
    data = payload.model_dump(mode="json", exclude={"request_key"})
    for name in ("deadline_at", "submitted_at"):
        value = getattr(payload, name, None)
        if value is not None:
            data[name] = _utc(value).isoformat()
    return digest(data)


async def _deadline_for_command(
    session: AsyncSession, deal: Deal, payload: SaveDeadline | SubmitTender,
) -> TenderEntry | None:
    saved = await _latest(session, deal.id, "deadline")
    if isinstance(payload, SubmitTender) and saved is None:
        raise HTTPException(422, {"code": "tender_deadline_required", "message": "Сначала сохраните срок подачи."})
    if payload.expected_deadline_version != (saved.id if saved is not None else None):
        raise HTTPException(409, "Срок подачи изменился. Проверьте сохранённую версию.")
    return saved


def _submission_values(
    payload: SubmitTender | CorrectSubmission, deadline: TenderEntry, now: datetime,
) -> dict:
    submitted_at = _utc(payload.submitted_at) if payload.submitted_at is not None else now
    if submitted_at > now:
        raise HTTPException(422, "Время подачи не может быть в будущем.")
    actual = submitted_at.replace(tzinfo=None)
    late = actual > deadline.deadline_at
    if late and payload.late_reason is None:
        raise HTTPException(422, {"code": "tender_late_reason_required", "message": "Укажите причину опоздания."})
    return {
        "deadline_at": deadline.deadline_at,
        "deadline_version": deadline.deadline_version or deadline.id,
        "submitted_at": actual, "late_reason": payload.late_reason if late else None,
    }


@router.post("/deals/{deal_id}/tender-commands", response_model=TenderEntryOut)
async def write_tender(
    deal_id: int,
    payload: TenderWrite,
    core: Core = Depends(get_core),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(require_permission("sales.deal.write")),
    access: DealAccess = Depends(get_deal_access),
):
    try:
        deal, _, user = await lock_mutation(
            session, deal_id, access, core, user, verify_ownership=True,
        )
        if deal.funnel != FUNNEL:
            raise HTTPException(404, "Тендерная сделка не найдена")
        ownership = await session.get(DealOwnership, deal.id)
        intake_org = await card_intake_organization(session, deal.id) if ownership is None else None
        organization_id = ownership.organization_id if ownership is not None else intake_org
        subject = user.keycloak_user_id or user.username
        request_key = str(payload.request_key)
        command_digest = _request_digest(payload)
        previous = await session.scalar(select(TenderEntry).where(
            TenderEntry.deal_id == deal.id, TenderEntry.request_key == request_key,
        ))
        if previous is not None:
            previous_org = previous.organization_id
            if previous_org is None and organization_id is not None:
                # Older entries used NULL before booking. Only immutable CRM intake
                # can establish the organization for that historical command.
                previous_org = intake_org if ownership is None else await card_intake_organization(session, deal.id)
            if (previous.request_digest, previous.actor_subject, previous_org) != (
                command_digest, subject, organization_id,
            ):
                raise HTTPException(409, "Этот ключ уже использован для другой команды.")
            result = _view(previous)
            await session.rollback()
            return result

        now = _now()
        if isinstance(payload, CorrectSubmission):
            current = await _latest(session, deal.id, "submit", "correct")
            if current is None or current.id != payload.expected_submission_version:
                raise HTTPException(409, "Запись подачи изменилась. Проверьте актуальные данные.")
            values = _submission_values(payload, current, now)
            values["correction_reason"] = payload.correction_reason
        else:
            deadline = await _deadline_for_command(session, deal, payload)
            if isinstance(payload, SaveDeadline):
                values = {"deadline_at": _utc(payload.deadline_at).replace(tzinfo=None)}
            else:
                assert deadline is not None
                if deal.stage != ANNOUNCED or await _latest(session, deal.id, "submit", "correct") is not None:
                    raise HTTPException(409, "Первичную подачу можно отметить на этапе «Объявлен».")
                await lock_stage_catalog(session)
                stages = {stage["id"]: stage["kind"] for stage in await active_board_stages(session, FUNNEL)}
                if stages.get(ANNOUNCED) != "normal" or stages.get(SUBMITTED) != "normal":
                    raise HTTPException(409, "Этапы подачи недоступны в воронке.")
                await guard_patch(session, deal, {"stage": SUBMITTED})
                values = _submission_values(payload, deadline, now)
                try:
                    await require_deal_rules(session, core, deal, FUNNEL, SUBMITTED, {})
                except HTTPException as error:
                    detail = error.detail
                    if (error.status_code != 422 or not isinstance(detail, dict)
                            or detail.get("code") != "crm_deal_rule_fields_required" or detail.get("taskRequired") is not True):
                        raise
                    rules = await read_deal_card_rules(session, core, deal, user, target=(FUNNEL, SUBMITTED))
                    if rules is None or rules.step_scope is None:
                        raise
                    raise HTTPException(422, {**detail, "tenderTaskScope": rules.step_scope.model_dump()}) from error
                stage_event = record_stage(session, deal, SUBMITTED, by=user.username)
                await session.flush()
                values["stage_event_id"] = stage_event.id

        entry = TenderEntry(
            deal_id=deal.id, organization_id=organization_id, action=payload.action, request_key=request_key,
            request_digest=command_digest, actor=user.username, actor_subject=subject,
            recorded_at=now.replace(tzinfo=None), **values,
        )
        session.add(entry)
        await session.flush()
        result = _view(entry)
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise
