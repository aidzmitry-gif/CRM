"""Private staff conversations. No customer messages or outbound events."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints
from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Text,
    UniqueConstraint,
    and_,
    case,
    func,
    or_,
    select,
    tuple_,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from config.settings import get_settings
from core.db.base import Base
from core.domain.installation import PlatformInstallation
from core.domain.models import User
from core.runtime.core import Core
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, get_current_user, has_permission
from modules.accounting.models import AccessGrant, Organization
from modules.sales.access import get_deal_access_for_user, scope_deals
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.chat_search import LOWER_CYRILLIC, UPPER_CYRILLIC, _search_text, _snippet
from modules.sales.models import Deal

_PathId = Annotated[int, Path(gt=0, le=2_147_483_647)]
_BodyId = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]
_QueryId = Annotated[int, Query(gt=0, le=2_147_483_647)]


class StaffThread(Base):
    __tablename__ = "staff_thread"
    __table_args__ = (
        UniqueConstraint("organization_id", "deal_id", "member_a", "member_b",
                         name="staff_thread_pair_scope", postgresql_nulls_not_distinct=True),
        CheckConstraint("member_a < member_b", name="staff_thread_sorted_pair"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"), index=True)
    deal_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal.id"))
    member_a: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    member_b: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    read_a: Mapped[int] = mapped_column(default=0, server_default="0")
    read_b: Mapped[int] = mapped_column(default=0, server_default="0")


class StaffMessage(Base):
    __tablename__ = "staff_message"
    __table_args__ = (
        UniqueConstraint("thread_id", "sender_id", "request_key", name="staff_message_request"),
        CheckConstraint("length(trim(body)) between 1 and 4000", name="staff_message_body_length"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    thread_id: Mapped[int] = mapped_column(ForeignKey("sales.staff_thread.id"), index=True)
    sender_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    request_key: Mapped[UUID]
    body: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ChatPanelPreference(Base):
    __tablename__ = "chat_panel_preference"
    __table_args__ = {"schema": "sales"}

    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"), primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"), primary_key=True)
    split_groups: Mapped[bool]


class PreferenceChange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    split_groups: StrictBool


class StartThread(BaseModel):
    model_config = ConfigDict(extra="forbid")
    employee_id: _BodyId
    deal_id: _BodyId | None = None


class SendStaffMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_key: UUID
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=4000)]


class ReadStaffMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    message_id: _BodyId


router = APIRouter(prefix="/organizations/{org_id}/staff-chats", route_class=PrivateNoStoreRoute)


async def _book_member(session, org_id, subject):
    return await session.scalar(select(AccessGrant.organization_id).where(
        AccessGrant.organization_id == org_id, AccessGrant.subject == subject,
    ).with_for_update(read=True, of=AccessGrant)) is not None


async def _context(session, core, user, org_id, revision, *, write=False, start=False, deal_id=None, thread_id=None):
    organization = await session.scalar(select(Organization).where(Organization.id == org_id)
                                        .with_for_update(read=not start))
    if organization is None:
        raise HTTPException(403, "Юрлицо недоступно.")
    installation = await session.scalar(select(PlatformInstallation.id).where(
        PlatformInstallation.organization_id == org_id,
        PlatformInstallation.organization_unp == organization.unp,
        PlatformInstallation.revision == revision,
    ).with_for_update(read=True))
    if installation is None:
        raise HTTPException(409, {
            "code": "STAFF_CHAT_SCOPE_CHANGED",
            "message": "Юрлицо установки изменилось. Перечитайте переписку.",
        })
    if thread_id is not None:
        deal_id = await session.scalar(select(StaffThread.deal_id).where(
            StaffThread.organization_id == org_id, StaffThread.id == thread_id,
        ))
    if deal_id is not None:
        await session.scalar(select(Deal.id).join(DealOwnership, DealOwnership.deal_id == Deal.id).where(
            DealOwnership.organization_id == org_id, Deal.id == deal_id,
        ).with_for_update(read=True, of=(Deal, DealOwnership)))
    try:
        account, effective = await _current_sales_identity(
            session, user, auth_mode=get_settings().auth_mode, user_lock="share",
        )
    except CatalogPriceAuthorizationError:
        raise HTTPException(403, "Требуется действующая учётная запись CRM.") from None
    if not await _book_member(session, org_id, effective.keycloak_user_id or effective.username):
        raise HTTPException(403, "Юрлицо недоступно.")
    if not has_permission(core, effective, "sales.deal.write" if write else "sales.deal.read"):
        raise HTTPException(403, "Нет права на работу с перепиской.")
    return account, await get_deal_access_for_user(session, effective)


def _visible_deals(org, access):
    return scope_deals(
        select(Deal.id).join(DealOwnership, DealOwnership.deal_id == Deal.id)
        .where(DealOwnership.organization_id == org), access,
    )


def _visible(org, account, access):
    return and_(
        StaffThread.organization_id == org,
        or_(StaffThread.member_a == account.id, StaffThread.member_b == account.id),
        or_(StaffThread.deal_id.is_(None), StaffThread.deal_id.in_(_visible_deals(org, access))),
    )


async def _thread(session, thread_id, org_id, account, access, *, lock=False):
    statement = select(StaffThread).where(StaffThread.id == thread_id, _visible(org_id, account, access))
    if lock:
        statement = statement.with_for_update()
    thread = await session.scalar(statement)
    if thread is None:
        raise HTTPException(404, "Обсуждение не найдено.")
    return thread


def _other(thread, account):
    return thread.member_b if thread.member_a == account.id else thread.member_a


def _account_subject():
    return User.keycloak_user_id if get_settings().auth_mode == "oidc" else User.username


async def _eligible_peer(session, core, org_id, peer_id, deal_id):
    peer = await session.scalar(select(User).where(User.id == peer_id, User.status == "active")
                                .with_for_update(read=True).execution_options(populate_existing=True))
    if peer is None or not peer.role:
        raise HTTPException(404, "Сотрудник недоступен.")
    oidc = get_settings().auth_mode == "oidc"
    subject = peer.keycloak_user_id if oidc else peer.username
    effective = CurrentUser(username=peer.username, roles=[peer.role], keycloak_user_id=subject if oidc else None)
    if not subject or not has_permission(core, effective, "sales.deal.read") or not await _book_member(session, org_id, subject):
        raise HTTPException(404, "Сотрудник недоступен.")
    if deal_id is not None:
        access = await get_deal_access_for_user(session, effective)
        if await session.scalar(_visible_deals(org_id, access).where(Deal.id == deal_id)) is None:
            raise HTTPException(404, "У сотрудника нет доступа к сделке.")
    return peer


def _message(row):
    return {"id": row.id, "sender_id": row.sender_id, "text": row.body, "created_at": row.created_at}


def _words(query):
    words = list(dict.fromkeys(_search_text(query).split()))
    if len(words) > 12:
        raise HTTPException(422, "Сократите запрос до 12 слов.")
    return words


def _contains(column, words):
    normalized = func.replace(func.lower(func.translate(column, UPPER_CYRILLIC, LOWER_CYRILLIC)), "ё", "е")
    return and_(*(normalized.contains(word, autoescape=True) for word in words))


@router.get("/employees")
async def employees(
    org_id: _PathId, installation_revision: _QueryId, q: Annotated[str, Query(max_length=120)] = "",
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, _ = await _context(session, core, user, org_id, installation_revision)
    matching = await session.execute(
        select(User.id, User.full_name, User.role).join(AccessGrant, AccessGrant.subject == _account_subject())
        .where(AccessGrant.organization_id == org_id, User.status == "active", User.id != account.id,
               User.full_name.icontains(q.strip(), autoescape=True))
        .order_by(User.full_name, User.id).limit(50),
    )
    return [{"id": row.id, "name": row.full_name} for row in matching
            if row.role and has_permission(core, CurrentUser(username="", roles=[row.role]), "sales.deal.read")]


@router.get("/preferences")
async def read_preferences(
    org_id: _PathId, installation_revision: _QueryId, user: CurrentUser = Depends(get_current_user),
    session: AsyncSession = Depends(get_session), core: Core = Depends(get_core),
):
    account, _ = await _context(session, core, user, org_id, installation_revision)
    preference = await session.get(ChatPanelPreference, (org_id, account.id))
    return {"split_groups": preference.split_groups if preference is not None else True}


@router.put("/preferences")
async def save_preferences(
    org_id: _PathId, installation_revision: _QueryId, command: PreferenceChange,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, _ = await _context(session, core, user, org_id, installation_revision, start=True)
    preference = await session.get(ChatPanelPreference, (org_id, account.id))
    if preference is None:
        session.add(ChatPanelPreference(organization_id=org_id, user_id=account.id, split_groups=command.split_groups))
    else:
        preference.split_groups = command.split_groups
    await session.commit()
    return {"split_groups": command.split_groups}


@router.get("")
async def list_threads(
    org_id: _PathId, installation_revision: _QueryId,
    q: Annotated[str, Query(max_length=240)] = "", before: _QueryId | None = None,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(session, core, user, org_id, installation_revision)
    peer = case((StaffThread.member_a == account.id, StaffThread.member_b), else_=StaffThread.member_a)
    read = case((StaffThread.member_a == account.id, StaffThread.read_a), else_=StaffThread.read_b)
    last_id = select(func.max(StaffMessage.id)).where(StaffMessage.thread_id == StaffThread.id).correlate(StaffThread)
    unseen = select(func.count()).where(
        StaffMessage.thread_id == StaffThread.id, StaffMessage.sender_id != account.id, StaffMessage.id > read,
    ).correlate(StaffThread).scalar_subquery()
    words = _words(q)
    matches = func.cast(0, StaffThread.id.type)
    selected_id = last_id.scalar_subquery()
    title_match = None
    if words:
        title_match = _contains(User.full_name + " " + func.coalesce(Deal.number, ""), words)
        text_match = _contains(StaffMessage.body, words)
        selected_id = func.coalesce(last_id.where(text_match).scalar_subquery(), selected_id)
        matches = select(func.count()).where(StaffMessage.thread_id == StaffThread.id, text_match).correlate(StaffThread).scalar_subquery()
    stmt = (select(StaffThread.id, StaffThread.deal_id, User.full_name, Deal.number,
                   StaffMessage.id.label("message_id"), StaffMessage.body, unseen.label("unread"),
                   matches.label("matches"), StaffMessage.created_at)
            .join(User, User.id == peer)
            .outerjoin(Deal, Deal.id == StaffThread.deal_id)
            .outerjoin(StaffMessage, StaffMessage.id == selected_id)
            .where(_visible(org_id, account, access)))
    if title_match is not None:
        stmt = stmt.where(or_(title_match, matches > 0))
    order_activity = func.coalesce(last_id.scalar_subquery(), 0)
    title_order = case((title_match, 1), else_=0) if title_match is not None else func.cast(0, StaffThread.id.type)
    ranked = stmt.add_columns(order_activity.label("activity"), title_order.label("title_order")).cte("staff_results")
    page = select(ranked)
    if before is not None:
        anchor = ranked.alias("anchor")
        page = page.where(tuple_(ranked.c.title_order, ranked.c.activity, ranked.c.id) < select(
            anchor.c.title_order, anchor.c.activity, anchor.c.id,
        ).where(anchor.c.id == before).scalar_subquery())
    rows = (await session.execute(page.order_by(
        ranked.c.title_order.desc(), ranked.c.activity.desc(), ranked.c.id.desc(),
    ).limit(51))).all()
    threads = [{
        "id": row.id, "deal_id": row.deal_id, "number": row.number, "name": row.full_name,
        "message_id": row.message_id, "snippet": _snippet(row.body or "", words, row.matches),
        "message_matches": row.matches, "unread": row.unread, "created_at": row.created_at,
    } for row in rows[:50]]
    return {"rows": threads, "next_cursor": rows[49].id if len(rows) > 50 else None}


@router.post("")
async def start_thread(
    org_id: _PathId, installation_revision: _QueryId, command: StartThread,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(
        session, core, user, org_id, installation_revision, write=True, start=True, deal_id=command.deal_id,
    )
    if command.employee_id == account.id:
        raise HTTPException(422, "Выберите другого сотрудника.")
    if command.deal_id is not None and await session.scalar(
        _visible_deals(org_id, access).where(Deal.id == command.deal_id),
    ) is None:
        raise HTTPException(404, "Сделка недоступна.")
    peer = await _eligible_peer(session, core, org_id, command.employee_id, command.deal_id)
    first, second = sorted([account.id, peer.id])
    thread = await session.scalar(select(StaffThread).where(
        StaffThread.organization_id == org_id, StaffThread.deal_id == command.deal_id,
        StaffThread.member_a == first, StaffThread.member_b == second,
    ))
    if thread is None:
        thread = StaffThread(organization_id=org_id, deal_id=command.deal_id, member_a=first, member_b=second)
        session.add(thread)
        await session.flush()
    result = {"id": thread.id, "name": peer.full_name, "deal_id": thread.deal_id}
    await session.commit()
    return result


@router.get("/{thread_id}")
async def history(
    org_id: _PathId, installation_revision: _QueryId, thread_id: _PathId,
    around: _QueryId | None = None, before: _QueryId | None = None, after: _QueryId | None = None,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(session, core, user, org_id, installation_revision, thread_id=thread_id)
    thread = await _thread(session, thread_id, org_id, account, access)
    msg = StaffMessage
    base = select(msg).where(msg.thread_id == thread_id)
    if sum(value is not None for value in (around, before, after)) > 1:
        raise HTTPException(422, "Укажите одну позицию истории.")
    if around is not None and await session.scalar(base.where(msg.id == around)) is None:
        raise HTTPException(404, "Сообщение не найдено.")
    if around is not None or after is not None:
        edge = around if around is not None else after
        recent = (await session.scalars(base.where(msg.id > edge).order_by(msg.id).limit(31))).all()
    else:
        recent = []
    if after is None:
        past = base.where(msg.id <= around) if around is not None else base
        if before is not None:
            past = past.where(msg.id < before)
        previous = (await session.scalars(past.order_by(msg.id.desc()).limit(31))).all()
    else:
        previous = []
    rows = list(reversed(previous[:30])) + recent[:30]
    peer = await session.get(User, _other(thread, account))
    return {"viewer_id": account.id, "name": peer.full_name, "deal_id": thread.deal_id,
            "messages": [_message(row) for row in rows],
            "more_before": len(previous) > 30, "more_after": len(recent) > 30}


@router.get("/{thread_id}/matches")
async def find_matches(
    org_id: _PathId, installation_revision: _QueryId, thread_id: _PathId, anchor: _QueryId,
    q: Annotated[str, Query(min_length=1, max_length=240)],
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(session, core, user, org_id, installation_revision, thread_id=thread_id)
    await _thread(session, thread_id, org_id, account, access)
    words = _words(q)
    if not words:
        raise HTTPException(422, "Введите слово для поиска.")
    msg = StaffMessage.id
    row = (await session.execute(select(
        func.count().label("total"), func.count().filter(msg <= anchor).label("position"),
        func.max(msg).filter(msg < anchor).label("previous"), func.min(msg).filter(msg > anchor).label("following"),
    ).where(StaffMessage.thread_id == thread_id, _contains(StaffMessage.body, words)))).one()
    return dict(row._mapping)


@router.post("/{thread_id}/messages")
async def send(
    org_id: _PathId, installation_revision: _QueryId, thread_id: _PathId, command: SendStaffMessage,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(session, core, user, org_id, installation_revision, write=True, thread_id=thread_id)
    thread = await _thread(session, thread_id, org_id, account, access, lock=True)
    await _eligible_peer(session, core, org_id, _other(thread, account), thread.deal_id)
    row = await session.scalar(select(StaffMessage).where(
        StaffMessage.thread_id == thread_id, StaffMessage.sender_id == account.id,
        StaffMessage.request_key == command.request_key,
    ))
    if row and row.body != command.text:
        raise HTTPException(409, "Изменился текст повторного сообщения.")
    if row is None:
        row = StaffMessage(thread_id=thread_id, sender_id=account.id, body=command.text, request_key=command.request_key)
        session.add(row)
        await session.flush()
    result = _message(row)
    await session.commit()
    return result


@router.post("/{thread_id}/read")
async def confirm_read(
    org_id: _PathId, installation_revision: _QueryId, thread_id: _PathId, command: ReadStaffMessage,
    user: CurrentUser = Depends(get_current_user), session: AsyncSession = Depends(get_session),
    core: Core = Depends(get_core),
):
    account, access = await _context(session, core, user, org_id, installation_revision, thread_id=thread_id)
    thread = await _thread(session, thread_id, org_id, account, access, lock=True)
    if await session.scalar(select(StaffMessage.id).where(
        StaffMessage.thread_id == thread_id, StaffMessage.id == command.message_id,
    )) is None:
        raise HTTPException(404, "Сообщение не найдено.")
    field = "read_a" if thread.member_a == account.id else "read_b"
    setattr(thread, field, max(getattr(thread, field), command.message_id))
    await session.commit()
    return {"read_through": command.message_id}
