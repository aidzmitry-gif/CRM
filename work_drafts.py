"""Personal, versioned drafts for the seller's contact workbench."""

from datetime import date, datetime, timezone
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from fastapi import Depends, HTTPException, Path, Query
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, ValidationError
from sqlalchemy import (
    JSON,
    BigInteger,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Integer,
    String,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, has_permission, require_permission
from core.services.crm_work_intake import active_intake_employee, deal_intake_sources
from modules.sales.access import get_deal_access_for_user, scope_deals
from modules.sales.models import Deal
from modules.sales.schemas import SalesWorkDraftContent, SalesWorkDraftRecovery
from modules.sales.work_intake import has_book_ownership, in_work_scope
from modules.sales.work_queue import _work_read_context

Outcome = Literal["no_answer", "quote", "agreed", "promise", "refusal"]
_MINSK = ZoneInfo("Europe/Minsk")


class SalesWorkDraft(Base):
    __tablename__ = "sales_work_draft"
    __table_args__ = (
        CheckConstraint("installation_revision > 0 AND revision > 0", name="sales_work_draft_positive_revision"),
        CheckConstraint("outcome IN ('no_answer', 'quote', 'agreed', 'promise', 'refusal')",
                        name="sales_work_draft_outcome"),
        {"schema": "sales"},
    )

    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id", ondelete="CASCADE"), primary_key=True)
    installation_revision: Mapped[int] = mapped_column(Integer, primary_key=True)
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id", ondelete="CASCADE"), primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id", ondelete="CASCADE"), primary_key=True)
    work_day: Mapped[date] = mapped_column(Date, primary_key=True)
    outcome: Mapped[str] = mapped_column(String(16), primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger)
    # A discarded draft retains its revision so a stale tab cannot revive it.
    content: Mapped[dict | None] = mapped_column(JSON(none_as_null=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class WriteSalesWorkDraft(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization_id: StrictInt = Field(gt=0)
    installation_revision: StrictInt = Field(gt=0)
    expected_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$", max_length=40)
    expected_revision: StrictInt = Field(ge=0, lt=2**63 - 1)
    content: SalesWorkDraftContent | None


class SalesWorkDraftVersion(BaseModel):
    outcome: Outcome
    revision: int
    content: SalesWorkDraftContent | None
    updated_at: datetime


class SalesWorkDraftContext(BaseModel):
    deal_id: int
    organization_id: int
    installation_revision: int
    principal: str
    work_day: date
    drafts: list[SalesWorkDraftVersion]
    refusal_undo: bool = Field(default=False, exclude_if=lambda value: not value)


async def _draft_context(session, core, claimed, deal_id, work_day):
    initial_access = await get_deal_access_for_user(session, claimed)
    locked = await session.scalar(scope_deals(select(Deal.id), initial_access)
                                  .where(Deal.id == deal_id).with_for_update(read=True, of=Deal))
    if locked is None:
        raise HTTPException(404, "Сделка не найдена")
    installation, actor, effective = await _work_read_context(session, core, claimed)
    if not has_permission(core, effective, "sales.deal.write"):
        raise HTTPException(403, "Требуется право работы со сделками")
    access = await get_deal_access_for_user(session, effective)
    visible = (await session.execute(scope_deals(
        select(Deal.id, has_book_ownership(installation.organization_id)).where(
            Deal.id == deal_id,
            in_work_scope(installation.organization_id, actor.employee_id, await deal_intake_sources(session)),
        ), access,
    ))).one_or_none()
    if visible is None or (not visible[1] and not await active_intake_employee(session, actor.employee_id)):
        raise HTTPException(404, "Сделка не найдена")
    today = datetime.now(_MINSK).date()
    if work_day is not None and work_day > today:
        raise HTTPException(422, "Дата черновика не может быть в будущем")
    key = {
        "deal_id": deal_id, "organization_id": installation.organization_id,
        "installation_revision": installation.revision, "work_day": work_day or today,
    }
    return key, actor.id, visible[1]


def _version(row):
    updated_at = row.updated_at
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    return SalesWorkDraftVersion(
        outcome=row.outcome, revision=row.revision, content=row.content, updated_at=updated_at,
    )


def _missing_draft_table(exc: DBAPIError) -> bool:
    return (getattr(exc.orig, "sqlstate", None) == "42P01"
            or "no such table" in str(exc.orig).lower())


def _schema_error(exc):
    if _missing_draft_table(exc):
        return HTTPException(503, "Хранилище черновиков ещё не подключено")
    return exc


async def visible_draft_outcomes(session, organization_id, installation_revision, actor_id, work_day, deal_ids):
    if not deal_ids:
        return {}
    try:
        # A pre-drafts schema can still serve the queue. Keep its transaction usable.
        async with session.begin_nested():
            rows = (await session.execute(
                select(SalesWorkDraft.deal_id, SalesWorkDraft.outcome).where(
                    SalesWorkDraft.organization_id == organization_id,
                    SalesWorkDraft.installation_revision == installation_revision,
                    SalesWorkDraft.actor_user_id == actor_id,
                    SalesWorkDraft.work_day == work_day,
                    SalesWorkDraft.deal_id.in_(deal_ids),
                    SalesWorkDraft.content["note"].as_string().is_not(None),
                ).order_by(SalesWorkDraft.updated_at.desc(), SalesWorkDraft.outcome),
            )).all()
    except DBAPIError as exc:
        if _missing_draft_table(exc):
            return {}
        raise
    outcomes = {}
    for deal_id, outcome in rows:
        outcomes.setdefault(deal_id, outcome)
    return outcomes


async def get_sales_work_drafts(
    deal_id: Annotated[int, Path(gt=0)],
    work_day: Annotated[date | None, Query()] = None,
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    claimed: CurrentUser = Depends(require_permission("sales.deal.read")),
) -> SalesWorkDraftContext:
    from modules.sales.work_refusal import refusal_undo_available

    key, actor_id, _book_bound = await _draft_context(session, core, claimed, deal_id, work_day)
    try:
        rows = (await session.scalars(select(SalesWorkDraft).filter_by(**key, actor_user_id=actor_id)
                                      .order_by(SalesWorkDraft.updated_at.desc(), SalesWorkDraft.outcome))).all()
    except DBAPIError as exc:
        await session.rollback()
        error = _schema_error(exc)
        if error is exc:
            raise
        raise error from exc
    return SalesWorkDraftContext(**key, principal=f"app_user:{actor_id}", drafts=[_version(row) for row in rows],
                                 refusal_undo=await refusal_undo_available(session))


def _change_version(key, expected, content):
    return update(SalesWorkDraft).filter_by(**key, revision=expected).values(
        revision=expected + 1, content=content, updated_at=datetime.now(timezone.utc),
    )


async def _save_version(session, key, expected, content):
    statement = select(SalesWorkDraft).filter_by(**key).execution_options(populate_existing=True)
    current = await session.scalar(statement)
    if current is None and expected == 0:
        insert = sqlite_insert if session.get_bind().dialect.name == "sqlite" else pg_insert
        created = await session.scalar(insert(SalesWorkDraft).values(
            **key, revision=1, content=content, updated_at=datetime.now(timezone.utc),
        ).on_conflict_do_nothing().returning(SalesWorkDraft))
        if created is not None:
            return _version(created)
        current = await session.scalar(statement)
    if current is not None and current.revision == expected and current.content != content:
        changed = await session.scalar(_change_version(key, expected, content)
                                       .returning(SalesWorkDraft).execution_options(populate_existing=True))
        if changed is not None:
            return _version(changed)
        current = await session.scalar(statement)
    if current is not None and current.revision in (expected, expected + 1) and current.content == content:
        return _version(current)
    raise HTTPException(409, "Черновик обновился. Откройте актуальную версию")


async def consume_sales_work_draft(
    session: AsyncSession, *, organization_id: int, installation_revision: int,
    actor_user_id: int, deal_id: int, work_day: date, outcome: Outcome, revision: int,
) -> SalesWorkDraftRecovery:
    """Capture and clear the draft being confirmed in the caller's transaction."""
    scope = {
        "organization_id": organization_id, "installation_revision": installation_revision,
        "actor_user_id": actor_user_id, "deal_id": deal_id, "work_day": work_day, "outcome": outcome,
    }
    try:
        existing = await session.scalar(select(SalesWorkDraft.content)
                                        .filter_by(**scope, revision=revision).with_for_update())
        if existing is None:
            raise HTTPException(409, "Черновик изменился или уже очищен. Откройте актуальную версию")
        try:
            recovery = SalesWorkDraftRecovery(work_day=work_day, revision=revision, content=existing)
        except ValidationError as exc:
            raise HTTPException(409, "Черновик требует сверки") from exc
        cleared = await session.scalar(_change_version(scope, revision, None).where(
            # Every saved form has a string note, including when it is empty.
            # A discarded form may be SQL NULL or JSON null in an older test DB.
            SalesWorkDraft.content["note"].as_string().is_not(None),
        ).returning(SalesWorkDraft.revision))
    except DBAPIError as exc:
        error = _schema_error(exc)
        if error is exc:
            raise
        raise error from exc
    if cleared is None:
        raise HTTPException(409, "Черновик изменился или уже очищен. Откройте актуальную версию")
    return recovery


async def restore_sales_work_draft(
    session: AsyncSession, *, organization_id: int, installation_revision: int,
    actor_user_id: int, deal_id: int, outcome: Outcome, recovery: SalesWorkDraftRecovery,
) -> int:
    scope = {
        "organization_id": organization_id, "installation_revision": installation_revision,
        "actor_user_id": actor_user_id, "deal_id": deal_id, "work_day": recovery.work_day, "outcome": outcome,
    }
    if recovery.revision >= 2**63 - 2:
        raise HTTPException(409, "Версия черновика исчерпана")
    restored = await session.scalar(_change_version(
        scope, recovery.revision + 1, recovery.content.model_dump(),
    ).where(SalesWorkDraft.content.is_(None)).returning(SalesWorkDraft.revision))
    if restored is None:
        raise HTTPException(409, "После сохранения появился новый черновик. Его содержимое сохранено.")
    return restored


async def put_sales_work_draft(
    deal_id: Annotated[int, Path(gt=0)],
    outcome: Outcome,
    body: WriteSalesWorkDraft,
    work_day: Annotated[date, Query()],
    session: AsyncSession = Depends(get_session),
    core=Depends(get_core),
    claimed: CurrentUser = Depends(require_permission("sales.deal.write")),
) -> SalesWorkDraftVersion:
    key, actor_id, book_bound = await _draft_context(session, core, claimed, deal_id, work_day)
    if not book_bound and outcome in {"promise", "refusal"}:
        raise HTTPException(409, "Сначала подтвердите юрлицо сделки")
    if (key["organization_id"], key["installation_revision"], f"app_user:{actor_id}") != (
        body.organization_id, body.installation_revision, body.expected_principal,
    ):
        raise HTTPException(409, "Сотрудник или организация изменились. Откройте черновик заново")
    content = body.content.model_dump() if body.content is not None else None
    try:
        result = await _save_version(session, {**key, "actor_user_id": actor_id, "outcome": outcome},
                                     body.expected_revision, content)
        await session.commit()
    except DBAPIError as exc:
        await session.rollback()
        error = _schema_error(exc)
        if error is exc:
            raise
        raise error from exc
    return result
