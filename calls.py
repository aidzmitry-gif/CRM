"""Окно входящего звонка (SALES-50) — журнал звонков, резолв продавца, SSE-push.

Подписчик доменных событий телефонии (``telephony.call.incoming/answered/ended/
transfer`` от коннектора ``integrations``): склеивает события одного вызова по
``call_id`` в одну запись ``CallLog``, резолвит ответственного продавца по номеру
(A.2) и пушит карточку этому продавцу через in-process SSE-реестр.

Резолв owner — серверная логика sales (знает сделки/контрагентов); коннектор
телефонии про owner не знает (правило границ, §2.4).
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from collections import defaultdict
from datetime import datetime, timezone

from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import and_, or_, select

from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog, Contact, Counterparty, SyncLink
from core.services.auth import has_permission
from core.services.crm_owners import resolve_crm_owner
from modules.accounting.models import Organization
from modules.accounting.routes import organization_role, subject
from modules.hr.models import Employee
from modules.integrations.telephony import normalize_e164
from modules.sales.access import get_deal_access_for_user, visible_call_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.models import (
    CallCommentReceipt,
    CallLog,
    CrmClient,
    CrmClientContact,
    Deal,
    Stage,
)
from modules.sales.schemas import (
    CallCommentCommand,
    CallCommentContextOut,
    CallCommentReceiptOut,
    CallCommentSnapshot,
)
from modules.sales.stages import canonical_stages

logger = logging.getLogger("aios.sales.calls")


def _utcnow() -> datetime:
    # наивный UTC — единообразно для SQLite и PostgreSQL (как в routes.py)
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --- SSE-реестр подписок «owner → очереди карточек» (in-process) ------------------
# ponytail: in-process реестр (один воркер). При масштабировании — Redis pub/sub
# (заложено в ТЗ A.5), сейчас не реализуем.
_subscribers: dict[int, set[asyncio.Queue]] = defaultdict(set)


def subscribe(employee_id: int) -> asyncio.Queue:
    """Подписать сотрудника на поток карточек звонков; вернуть его очередь."""
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    _subscribers[employee_id].add(queue)
    return queue


def unsubscribe(employee_id: int, queue: asyncio.Queue) -> None:
    subs = _subscribers.get(employee_id)
    if subs is not None:
        subs.discard(queue)
        if not subs:
            _subscribers.pop(employee_id, None)


def has_subscriber(employee_id: int) -> bool:
    return bool(_subscribers.get(employee_id))


def _card(call: CallLog) -> dict:
    """Карточка звонка для SSE (плоский dict, без ORM-объекта)."""
    return {
        "id": call.id,
        "call_id": call.call_id,
        "direction": call.direction,
        "phone": call.phone_e164,
        "did": call.did,
        "agent_ext": call.agent_ext,
        "owner": call.owner,
        "counterparty_id": call.counterparty_id,
        "contact_id": call.contact_id,
        "deal_id": call.deal_id,
        "status": call.status,
        "duration_sec": call.duration_sec,
        "recording_url": call.recording_url,
    }


def _publish_card(card: dict, employee_id: int | None) -> bool:
    """Publish a committed snapshot without retaining a mutable ORM object."""
    if employee_id is None:
        return False  # новый номер / дежурный пул без подписки — карточка не пушится
    delivered = False
    for queue in list(_subscribers.get(employee_id, ())):
        try:
            queue.put_nowait(card)
            delivered = True
        except asyncio.QueueFull:
            logger.warning("calls: очередь подписки переполнена (employee_id=%s)", employee_id)
    return delivered


def _push_card(call: CallLog, ctx=None) -> bool:
    """Relay publishes after commit; the direct fallback keeps immediate push."""
    card = _card(call)
    employee_id = call.owner_id
    if ctx is None:
        return _publish_card(card, employee_id)
    return bool(ctx.after_commit(lambda: _publish_card(card, employee_id)))


# --- Резолв ответственного по номеру ----------------------------------------------
async def resolve_owner(session, phone_e164: str | None) -> dict:
    """Resolve a caller through an exact CRM contact and stable CRM IDs.

    CRM contact/client IDs are authoritative. A legacy shared contact is used only
    when its full normalized number uniquely identifies the CRM client through its
    stable ``counterparty_id``. Ambiguous identities stay unassigned.
    """
    result: dict = {
        "owner": "",
        "owner_id": None,
        "counterparty_id": None,
        "contact_id": None,
        "deal_id": None,
    }
    number = normalize_e164(phone_e164)
    if not number:
        return result

    async def confirmed_owner(employee_id: int | None):
        if employee_id is None:
            return None
        try:
            return await resolve_crm_owner(session, employee_id=employee_id)
        except HTTPException:
            return None

    async def route_client(client: CrmClient, matched_contact_ids: set[int], legacy_contact: Contact | None = None) -> None:
        if client.counterparty_id is not None:
            party = await session.get(Counterparty, client.counterparty_id)
            if party is None or not party.is_active or party.merged_into_id is not None:
                return
        canonical_terminal = [stage["code"] for stage in canonical_stages() if stage["kind"] in {"won", "lost"}]
        deals = (await session.execute(
            select(Deal).outerjoin(Stage, (Stage.funnel == Deal.funnel) & (Stage.code == Deal.stage)).where(
                Deal.crm_client_id == client.id,
                or_(Deal.closed_date.is_(None), Deal.closed_date == ""),
                or_(
                    and_(Stage.is_active, Stage.kind.in_(("normal", "cond_lost"))),
                    and_(Stage.id.is_(None), Deal.stage.notin_(canonical_terminal)),
                ),
            )
        )).scalars().all()
        if legacy_contact is not None:
            deals = [deal for deal in deals if deal.branch_id == legacy_contact.branch_id]
        contact_bound_deals = [deal for deal in deals if deal.crm_contact_id is not None]
        matching_contact_deals = [
            deal for deal in contact_bound_deals
            if deal.crm_contact_id in matched_contact_ids
        ]
        if matching_contact_deals:
            deals = matching_contact_deals
        elif contact_bound_deals:
            # Don't let an unbound deal mask an explicit link to another contact.
            deals = []

        deal_owner = None
        deal_id = None
        if len(deals) == 1:
            deal_owner = await confirmed_owner(deals[0].owner_id)
            if deal_owner is not None:
                deal_id = deals[0].id
        elif len(deals) > 1:
            owner_ids = {deal.owner_id for deal in deals}
            if len(owner_ids) == 1:
                deal_owner = await confirmed_owner(next(iter(owner_ids)))

        owner = deal_owner or await confirmed_owner(client.owner_id)
        if owner is not None:
            result["owner"] = owner.full_name
            result["owner_id"] = owner.employee_id
            result["deal_id"] = deal_id

    # ponytail: these exact normalized lookups scan contact rows; add an indexed
    # E.164 key when a measured lookup exceeds 50 ms or contact rows exceed 10,000.
    crm_contacts = (await session.execute(
        select(CrmClientContact).where(CrmClientContact.phone.isnot(None))
    )).scalars().all()
    matching_crm_contacts = [
        contact for contact in crm_contacts if normalize_e164(contact.phone) == number
    ]
    crm_client_ids = {contact.crm_client_id for contact in matching_crm_contacts}
    if len(crm_client_ids) > 1:
        return result
    if crm_client_ids:
        client = await session.get(CrmClient, next(iter(crm_client_ids)))
        if client is not None:
            result["counterparty_id"] = client.counterparty_id
            await route_client(client, {contact.id for contact in matching_crm_contacts})
        return result

    legacy_contacts = (await session.execute(
        select(Contact).where(Contact.phone.isnot(None))
    )).scalars().all()
    exact_legacy = [contact for contact in legacy_contacts if normalize_e164(contact.phone) == number]
    if len(exact_legacy) != 1:
        return result

    contact = exact_legacy[0]
    result["contact_id"] = contact.id
    result["counterparty_id"] = contact.counterparty_id
    if contact.counterparty_id is None:
        return result

    clients = (await session.execute(
        select(CrmClient).where(CrmClient.counterparty_id == contact.counterparty_id)
    )).scalars().all()
    if len(clients) == 1:
        await route_client(clients[0], set(), contact)

    return result


# --- Апсерт записи звонка по событию ----------------------------------------------
def _extension(value: object) -> str | None:
    """Validate legacy event values without guessing or changing the audit payload."""
    return value if isinstance(value, str) and re.fullmatch(r"[0-9]{1,8}", value) else None


async def resolve_agent(session, extension: str | None) -> tuple[str, int | None] | None:
    """An explicitly confirmed external employee identity; never infer from a number.

    Staff without a CRM account can be named in the call log. Numeric ownership
    (and thus own-scope access) still requires an eligible active CRM account.
    Duplicate links fail closed, including duplicates pointing at the same person.
    """
    if _extension(extension) is None:
        return None
    rows = (await session.execute(
        select(Employee).join(SyncLink, SyncLink.entity_id == Employee.id).where(
            SyncLink.entity_type == "employee", SyncLink.system == "telephony",
            SyncLink.external_ref == extension, SyncLink.origin == "telephony",
            SyncLink.direction == "in", SyncLink.state == "synced",
        )
    )).scalars().all()
    if len(rows) != 1 or rows[0].status != "active" or not rows[0].full_name.strip():
        return None
    employee = rows[0]
    try:
        owner = await resolve_crm_owner(session, employee_id=employee.id)
    except HTTPException:
        return employee.full_name, None
    return owner.full_name, owner.employee_id


async def record_event(session, payload: dict, event_type: str) -> tuple[CallLog | None, bool]:
    """Применить событие телефонии к ``CallLog`` (апсерт по ``call_id``).

    Возвращает ``(call, created)``. ``created`` — была ли запись создана этим событием
    (используется, чтобы резолвить owner и эмитить ``sales.call.logged`` один раз).
    """
    call_id = (payload.get("call_id") or "").strip()
    if not call_id:
        return None, False
    agent_ext = _extension(payload.get("agent_ext"))
    to_ext = _extension(payload.get("to_ext"))

    call = (
        await session.execute(select(CallLog).where(CallLog.call_id == call_id)
            .with_for_update().execution_options(populate_existing=True))
    ).scalars().first()
    created = False
    if call is None:
        call = CallLog(
            call_id=call_id,
            direction=payload.get("direction") or "in",
            phone_e164=payload.get("phone_e164"),
            did=payload.get("did"),
            agent_ext=agent_ext,
            status="ringing",
            started_at=_utcnow(),
        )
        owner = await resolve_owner(session, call.phone_e164)
        call.owner = owner["owner"]
        call.owner_id = owner["owner_id"]
        call.counterparty_id = owner["counterparty_id"]
        call.contact_id = owner["contact_id"]
        call.deal_id = owner["deal_id"]  # только открытая сделка; иначе None
        session.add(call)
        await session.flush()
        created = True

    # дозаполнить поля, приходящие на более поздних этапах (дозвон/ответ несут code/did)
    if agent_ext and not call.agent_ext:
        call.agent_ext = agent_ext
    agent = await resolve_agent(session, call.agent_ext)
    if agent is not None:
        call.owner, call.owner_id = agent
    if payload.get("did") and not call.did:
        call.did = payload["did"]

    if event_type == "telephony.call.answered":
        # не понижаем терминальный статус, если answer пришёл/переставлен после hangup
        if call.ended_at is None:
            call.status = "answered"
        call.answered_at = call.answered_at or _utcnow()
    elif event_type == "telephony.call.ended":
        provider_status = payload.get("status")
        if payload.get("event") == "misscall" or provider_status == "no_answer":
            call.status = "missed"
        elif provider_status == "busy":
            call.status = "busy"
        elif provider_status == "failed":
            call.status = "failed"
        else:
            call.status = "ended"
        call.ended_at = _utcnow()
        if payload.get("duration_sec") is not None:
            call.duration_sec = payload["duration_sec"]
        if payload.get("hold_sec") is not None:
            call.hold_sec = payload["hold_sec"]
        if payload.get("recording_url"):
            call.recording_url = payload["recording_url"]
    elif event_type == "telephony.call.transfer" and to_ext:
        note = f"Перевод на {to_ext}"
        call.comment = f"{call.comment}; {note}" if call.comment else note

    return call, created


def comment_hash(call_id: int, command: CallCommentCommand) -> str:
    body = {"call_id": call_id, "comment_command": command.model_dump(mode="json")}
    return hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def comment_snapshot(call) -> CallCommentSnapshot:
    return CallCommentSnapshot(call_id=call.id, revision=call.comment_revision, comment=call.comment)


def comment_receipt_out(row) -> CallCommentReceiptOut:
    try:
        command = CallCommentCommand.model_validate(row.original_request)
        before = CallCommentSnapshot.model_validate(row.before_snapshot)
        after = CallCommentSnapshot.model_validate(row.after_snapshot)
        if (command.request_key != row.request_key or command.organization_id != row.organization_id
                or command.installation_revision != row.installation_revision
                or command.expected_principal != row.actor or row.actor != f"app_user:{row.actor_user_id}"
                or comment_hash(row.call_log_id, command) != row.request_hash
                or before.call_id != row.call_log_id or after.call_id != row.call_log_id
                or before.revision != command.expected_revision or after.comment != command.comment
                or after.revision != before.revision + int(before.comment != after.comment)):
            raise ValueError("Receipt facts do not match")
        return CallCommentReceiptOut(call_id=row.call_log_id, organization_id=row.organization_id,
            installation_revision=row.installation_revision, request_key=row.request_key, request_hash=row.request_hash,
            actor=row.actor, created_at=row.created_at, original_request=command, before=before, after=after)
    except (ValidationError, ValueError, TypeError) as exc:
        raise HTTPException(409, "История заметки требует сверки") from exc


async def _lock_comment_context(session, core, user, initial_access, call_id, org_id, revision, *, write):
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Заметка требует чистой транзакции")
    with session.no_autoflush:
        await visible_call_or_404(session, call_id, initial_access)
        await organization_role(session, org_id, subject(user))
        organization = await session.get(Organization, org_id, populate_existing=True)
        call = await session.scalar(select(CallLog).where(CallLog.id == call_id)
            .with_for_update(read=not write).execution_options(populate_existing=True))
        if call is None:
            raise HTTPException(404, "Звонок не найден")
        deal = None
        if call.deal_id is not None:
            deal = await session.scalar(select(Deal).where(Deal.id == call.deal_id)
                .with_for_update(read=not write).execution_options(populate_existing=True))
            if deal is None:
                raise HTTPException(409, "Связь звонка требует сверки")
        try:
            actor, effective = await _current_sales_identity(session, user,
                auth_mode=get_settings().auth_mode, user_lock="share")
        except CatalogPriceAuthorizationError as exc:
            raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
        if not has_permission(core, effective, "sales.deal.write" if write else "sales.deal.read"):
            raise HTTPException(403, "Нет текущего права на операцию со звонком")
        access = await get_deal_access_for_user(session, effective)
        if access.own_only and (deal.owner_id if deal else call.owner_id) != access.employee_id:
            raise HTTPException(404, "Звонок не найден")
        await organization_role(session, org_id, subject(effective))
        if deal is not None:
            ownership = await session.get(DealOwnership, deal.id, populate_existing=True)
            if ownership is not None and ownership.organization_id != org_id:
                raise HTTPException(409, "Связанная сделка закреплена за другим юрлицом")
        installation = await session.scalar(select(PlatformInstallation).where(PlatformInstallation.id == 1)
            .with_for_update(read=True).execution_options(populate_existing=True))
        if (organization is None or installation is None or installation.organization_id != org_id
                or installation.revision != revision or installation.organization_unp != organization.unp):
            raise HTTPException(409, "Организация изменилась. Обновите контекст звонка")
        if actor.employee_id is not None:
            employee = await session.scalar(select(Employee).where(Employee.id == actor.employee_id)
                .with_for_update(read=True).execution_options(populate_existing=True))
            if employee is None or employee.status != "active":
                raise HTTPException(403, "Сотрудник CRM не активен")
        return call, actor


async def read_comment_context(session, core, user, access, *, call_id, organization_id,
                               installation_revision, request_key=None):
    call, actor = await _lock_comment_context(session, core, user, access, call_id,
        organization_id, installation_revision, write=False)
    receipt = None
    if request_key is not None:
        # Scope the lookup itself; a foreign UUID never reveals another note.
        receipt = await session.scalar(select(CallCommentReceipt).where(
            CallCommentReceipt.call_log_id == call_id, CallCommentReceipt.organization_id == organization_id,
            CallCommentReceipt.request_key == request_key).execution_options(populate_existing=True))
    return CallCommentContextOut(current_principal=f"app_user:{actor.id}", organization_id=organization_id,
        installation_revision=installation_revision, current=comment_snapshot(call),
        receipt=comment_receipt_out(receipt) if receipt else None)


async def save_comment_command(session, core, user, access, *, call_id, command: CallCommentCommand):
    call, actor = await _lock_comment_context(session, core, user, access, call_id,
        command.organization_id, command.installation_revision, write=True)
    if command.expected_principal != f"app_user:{actor.id}":
        raise HTTPException(409, "Учётная запись изменилась. Исходная заметка требует сверки")
    digest = comment_hash(call_id, command)
    receipt = await session.scalar(select(CallCommentReceipt).where(CallCommentReceipt.request_key == command.request_key)
        .execution_options(populate_existing=True))
    if receipt is not None:
        if receipt.call_log_id != call_id or receipt.request_hash != digest:
            raise HTTPException(409, "Ключ заметки уже использован другой командой")
        return comment_receipt_out(receipt)
    # PostgreSQL's trigger is the authority for every writer, including legacy and SQL.
    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Строгая запись заметки требует PostgreSQL")
    if call.comment_revision != command.expected_revision:
        raise HTTPException(409, "Заметка изменилась. Сначала выполните сверку")
    before = comment_snapshot(call)
    call.comment = command.comment
    await session.flush()
    await session.refresh(call, attribute_names=["comment", "comment_revision"])
    after = comment_snapshot(call)
    if after.revision != before.revision + int(before.comment != after.comment):
        raise HTTPException(409, "Счётчик заметки требует сверки")
    receipt = CallCommentReceipt(call_log_id=call.id, organization_id=command.organization_id,
        installation_revision=command.installation_revision, actor_user_id=actor.id, actor=f"app_user:{actor.id}",
        request_key=command.request_key, request_hash=digest, original_request=command.model_dump(mode="json"),
        before_snapshot=before.model_dump(mode="json"), after_snapshot=after.model_dump(mode="json"))
    session.add(receipt)
    session.add(AuditLog(actor=receipt.actor, action="sales.call.comment_changed", entity_ref=f"call:{call.id}",
        detail={"request_key": command.request_key, "request_hash": digest, "organization_id": command.organization_id,
                "installation_revision": command.installation_revision,
                "before": before.model_dump(mode="json"), "after": after.model_dump(mode="json")}))
    await session.flush()
    return comment_receipt_out(receipt)


# --- Обработчики событий шины (ctx = сессия relay + сервисы) -----------------------
def _emit_logged(ctx, call: CallLog) -> None:
    """Эмитнуть ``sales.call.logged`` (→ audit, KPI-активность) для новой записи звонка.

    Любой первый по ``call_id`` звонок логируется ровно один раз — на каком бы этапе он
    ни «появился»: incoming, либо сразу misscall/answered/transfer, если предыдущие
    события потеряны/переставлены (webhook публичен). Иначе пропущенные и внепорядковые
    звонки не попали бы в аудит/KPI, хотя запись в журнале есть."""
    ctx.services.event_bus.emit(
        ctx.session,
        "sales.call.logged",
        {
            "call_id": call.call_id,
            "direction": call.direction,
            "owner": call.owner,
            "agent_ext": call.agent_ext,  # validated extension; employee mapping is separate
            "phone": call.phone_e164,
            "deal_id": call.deal_id,
            "actor": "telephony",
            "entity_ref": f"call:{call.call_id}",
        },
    )
    logger.info("calls: звонок %s → %s (owner=%s)", call.call_id, call.status, call.owner or "—")


async def on_incoming_call(payload: dict, ctx) -> None:
    """Входящий/исходящий старт звонка → запись в журнал + push карточки продавцу."""
    if ctx is None:
        return
    call, created = await record_event(ctx.session, payload, "telephony.call.incoming")
    if call is None:
        return
    if created:
        _emit_logged(ctx, call)
    _push_card(call, ctx)


async def on_call_answered(payload: dict, ctx) -> None:
    if ctx is None:
        return
    call, created = await record_event(ctx.session, payload, "telephony.call.answered")
    if call is None:
        return
    if created:
        _emit_logged(ctx, call)
    _push_card(call, ctx)


async def on_call_ended(payload: dict, ctx) -> None:
    """Завершение разговора → обновить статус/длительность/запись + событие ``sales.call.ended``."""
    if ctx is None:
        return
    call, created = await record_event(ctx.session, payload, "telephony.call.ended")
    if call is None:
        return
    if created:  # пропущенный/внепорядковый: запись появилась сразу с hangup/misscall
        _emit_logged(ctx, call)
    ctx.services.event_bus.emit(
        ctx.session,
        "sales.call.ended",
        {
            "call_id": call.call_id,
            "status": call.status,
            "duration_sec": call.duration_sec,
            "owner": call.owner,
            "deal_id": call.deal_id,
            "actor": "telephony",
            "entity_ref": f"call:{call.call_id}",
        },
    )
    _push_card(call, ctx)


async def on_call_transfer(payload: dict, ctx) -> None:
    if ctx is None:
        return
    call, created = await record_event(ctx.session, payload, "telephony.call.transfer")
    if call is None:
        return
    if created:
        _emit_logged(ctx, call)
    _push_card(call, ctx)


# Карта обработчиков по типу события — для синхронного приёма через эндпоинт-fallback
# (``POST /sales/telephony/incoming``) и для подписки в module.register().
EVENT_HANDLERS = {
    "telephony.call.incoming": on_incoming_call,
    "telephony.call.answered": on_call_answered,
    "telephony.call.ended": on_call_ended,
    "telephony.call.transfer": on_call_transfer,
}
