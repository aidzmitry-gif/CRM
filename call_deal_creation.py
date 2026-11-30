"""Strict saved-call creation. Caller commits creation/link/receipt/outbox together."""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal

from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select

from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog, Contact, Counterparty, CounterpartyBranch
from core.services.auth import has_permission
from core.services.crm_owners import resolve_crm_owner
from modules.accounting.models import Organization
from modules.accounting.routes import organization_role, subject
from modules.hr.models import Employee
from modules.sales.access import get_deal_access_for_user, visible_call_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.models import CallDealCreationReceipt, CallLog, Deal, Stage
from modules.sales.repository import record_initial_stage
from modules.sales.schemas import (
    CallCreatedDeal,
    CallCreationSnapshot,
    CallDealCreationCommand,
    CallDealCreationCommandV2,
    CallDealCreationContextOut,
    CallDealCreationContextV2Out,
    CallDealCreationReceiptOut,
    CallDealCreationReceiptV2Out,
)


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def call_snapshot(call):
    return CallCreationSnapshot(**{key: getattr(call, key) for key in CallCreationSnapshot.model_fields})


def call_token(call):
    # Provider lifecycle, display-name changes and comments are not creation intent.
    return _digest({"version": 1, "call": call_snapshot(call).model_dump(mode="json")})


def creation_hash(call_id: int, command: CallDealCreationCommand | CallDealCreationCommandV2):
    return _digest({"call_id": call_id, "create": True, "creation_command": command.model_dump(mode="json")})


def receipt_out(row):
    try:
        version = row.original_request.get("version") if isinstance(row.original_request, dict) else None
        if type(version) is not int or version not in {1, 2}:
            raise ValueError("Unknown receipt command version")
        command_type = CallDealCreationCommandV2 if version == 2 else CallDealCreationCommand
        command = command_type.model_validate(row.original_request)
        before = CallCreationSnapshot.model_validate(row.original_call)
        result = CallCreatedDeal.model_validate(row.original_result)
        if (command.request_key != row.request_key or command.organization_id != row.organization_id
                or command.installation_revision != row.installation_revision
                or creation_hash(row.call_log_id, command) != row.request_hash
                or command.call_token != _digest({"version": 1, "call": before.model_dump(mode="json")})
                or before.id != row.call_log_id or before.deal_id is not None
                or result.id != row.deal_id or result.owner_id != before.owner_id
                or result.number != f"CRM-CALL-{row.call_log_id}"
                or row.actor != f"app_user:{row.actor_user_id}"
                or (version == 2 and command.expected_principal != row.actor)):
            raise ValueError("Receipt facts do not match")
        receipt_type = CallDealCreationReceiptV2Out if version == 2 else CallDealCreationReceiptOut
        return receipt_type(call_id=row.call_log_id, organization_id=row.organization_id,
            installation_revision=row.installation_revision, request_key=row.request_key, request_hash=row.request_hash,
            actor=row.actor, created_at=row.created_at, original_call=before, original_result=result)
    except (ValidationError, ValueError, TypeError) as exc:
        raise HTTPException(409, "История создания звонка требует сверки") from exc


async def _lock_context(session, core, claimed_user, initial_access, call_id, org_id, revision, *, write):
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Создание из звонка требует чистой транзакции")
    with session.no_autoflush:
        # Hide foreign calls before acquiring their organization's lock.
        await visible_call_or_404(session, call_id, initial_access)
        await organization_role(session, org_id, subject(claimed_user))
        organization = await session.get(Organization, org_id, populate_existing=True)
        call = await session.scalar(select(CallLog).where(CallLog.id == call_id)
            .with_for_update(read=not write).execution_options(populate_existing=True))
        if call is None:
            raise HTTPException(404, "Звонок не найден")
        receipt = await session.scalar(select(CallDealCreationReceipt).where(CallDealCreationReceipt.call_log_id == call_id)
            .execution_options(populate_existing=True))
        ids = {id_ for id_ in (call.deal_id, receipt.deal_id if receipt else None) if id_ is not None}
        locked = (await session.scalars(select(Deal).where(Deal.id.in_(ids)).order_by(Deal.id)
            .with_for_update(read=not write).execution_options(populate_existing=True))).all() if ids else []
        if {deal.id for deal in locked} != ids:
            raise HTTPException(409, "Связь звонка требует сверки")
        try:
            actor, effective = await _current_sales_identity(session, claimed_user,
                auth_mode=get_settings().auth_mode, user_lock="share")
        except CatalogPriceAuthorizationError as exc:
            raise HTTPException(403, "Требуется действующая учётная запись CRM") from exc
        permission = "sales.deal.write" if write else "sales.deal.read"
        if not has_permission(core, effective, permission):
            raise HTTPException(403, "Нет текущего права на операцию со звонком")
        access = await get_deal_access_for_user(session, effective)
        # Current call scope AND the historical result scope are required for replay.
        if access.own_only and ((call.deal_id is None and call.owner_id != access.employee_id)
                               or any(deal.owner_id != access.employee_id for deal in locked)):
            raise HTTPException(404, "Звонок не найден")
        await organization_role(session, org_id, subject(effective))
        if receipt is not None and receipt.organization_id != org_id:
            raise HTTPException(409, "Организация исходного создания отличается")
        ownerships = (await session.scalars(select(DealOwnership).where(DealOwnership.deal_id.in_(ids)))).all() if ids else []
        if any(owner.organization_id != org_id for owner in ownerships):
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
        return call, receipt, actor, access


def context_out(call, receipt, org_id, revision, *, version=1, actor=None):
    historical = receipt_out(receipt) if receipt else None
    if version == 1 and historical is not None and historical.version == 2:
        raise HTTPException(409, "Для истории создания звонка требуется версия 2")
    context_type = CallDealCreationContextV2Out if version == 2 else CallDealCreationContextOut
    extra = {"current_principal": f"app_user:{actor.id}"} if version == 2 else {}
    return context_type(organization_id=org_id, installation_revision=revision,
        call=call_snapshot(call), call_token=call_token(call),
        state=("created" if receipt and call.deal_id == receipt.deal_id else "link_changed"
               if receipt or call.deal_id is not None else "not_created"),
        receipt=historical, **extra)


async def read_creation_context(session, core, user, access, *, call_id, organization_id, installation_revision, version=1):
    if type(version) is not int or version not in {1, 2}:
        raise HTTPException(422, "Версия контекста звонка должна быть 1 или 2")
    call, receipt, actor, _access = await _lock_context(session, core, user, access, call_id,
        organization_id, installation_revision, write=False)
    return context_out(call, receipt, organization_id, installation_revision, version=version, actor=actor)


async def _creation_parties(session, call):
    """Only stored shared-kernel IDs; never invent CRM IDs from a name or phone."""
    party = contact = branch = None
    if call.counterparty_id is not None:
        party = await session.scalar(select(Counterparty).where(Counterparty.id == call.counterparty_id)
            .with_for_update(read=True).execution_options(populate_existing=True))
        if party is None or not party.is_active or party.merged_into_id is not None:
            raise HTTPException(409, "Контрагент звонка изменился или недоступен")
    if call.contact_id is not None:
        contact = await session.scalar(select(Contact).where(Contact.id == call.contact_id)
            .with_for_update(read=True).execution_options(populate_existing=True))
        if party is None or contact is None or contact.counterparty_id != party.id:
            raise HTTPException(409, "Контакт звонка не подтверждает контрагента")
        if contact.branch_id is not None:
            branch = await session.scalar(select(CounterpartyBranch).where(CounterpartyBranch.id == contact.branch_id)
                .with_for_update(read=True).execution_options(populate_existing=True))
            if branch is None or not branch.is_active or branch.legal_entity_id != party.id:
                raise HTTPException(409, "Филиал контакта звонка изменился")
    return party, branch


async def create_from_call(session, core, user, access, *, call_id, command: CallDealCreationCommand | CallDealCreationCommandV2):
    call, receipt, actor, _access = await _lock_context(session, core, user, access, call_id,
        command.organization_id, command.installation_revision, write=True)
    # The persisted actor is freshly resolved under SHARE, after domain locks and ACL.
    # Check before even an exact replay: the old command belongs to its original principal.
    if command.version == 2 and command.expected_principal != f"app_user:{actor.id}":
        raise HTTPException(409, "Учётная запись изменилась. Исходная команда требует сверки")
    digest = creation_hash(call_id, command)
    if receipt is not None:
        receipt_out(receipt)
        if receipt.request_key != command.request_key or receipt.request_hash != digest:
            raise HTTPException(409, "По звонку уже записана другая команда создания")
        # The old token may no longer describe the live call. Never restore its link.
        return context_out(call, receipt, command.organization_id, command.installation_revision,
            version=command.version, actor=actor)
    if call.deal_id is not None or call_token(call) != command.call_token:
        raise HTTPException(409, "Звонок или его связь изменились. Требуется сверка")
    if call.owner_id is None:
        raise HTTPException(422, "Звонку не назначен подтверждённый сотрудник CRM")
    owner = await resolve_crm_owner(session, employee_id=call.owner_id, lock=True)
    employee = await session.scalar(select(Employee).where(Employee.id == owner.employee_id)
        .with_for_update(read=True).execution_options(populate_existing=True))
    if employee is None or employee.status != "active":
        raise HTTPException(422, "Ответственный сотрудник CRM не активен")
    party, branch = await _creation_parties(session, call)
    stage = await session.scalar(select(Stage).where(Stage.code == "new", Stage.funnel == "new_clients")
        .with_for_update(read=True).execution_options(populate_existing=True))
    if stage is None or not stage.is_active or stage.kind != "normal":
        raise HTTPException(409, "Начальная стадия CRM не подтверждена")
    before = call_snapshot(call).model_dump(mode="json")
    deal = Deal(number=f"CRM-CALL-{call.id}", title=f"Звонок {call.phone_e164 or call.call_id}",
        counterparty=party.name if party else call.phone_e164 or "Неизвестный номер",
        counterparty_id=party.id if party else None, branch_id=branch.id if branch else None,
        crm_client_id=None, crm_contact_id=None, owner_id=owner.employee_id, owner=owner.full_name,
        stage="new", funnel="new_clients", amount=Decimal("0.00"), catalog_price_currency=None)
    session.add(deal)
    await session.flush()
    record_initial_stage(session, deal, by=actor.username)
    result = CallCreatedDeal(**{key: ("0.00" if key == "amount" else getattr(deal, key))
                               for key in CallCreatedDeal.model_fields})
    call.deal_id = deal.id
    receipt = CallDealCreationReceipt(call_log_id=call.id, deal_id=deal.id,
        organization_id=command.organization_id, installation_revision=command.installation_revision,
        actor_user_id=actor.id, actor=f"app_user:{actor.id}", request_key=command.request_key,
        request_hash=digest, original_request=command.model_dump(mode="json"), original_call=before,
        original_result=result.model_dump(mode="json"))
    session.add(receipt)
    session.add(AuditLog(actor=receipt.actor, action="sales.call.deal_created", entity_ref=f"call:{call.id}",
        detail={"deal_id": deal.id, "request_key": command.request_key, "request_hash": digest,
                "organization_id": command.organization_id, "installation_revision": command.installation_revision}))
    core.event_bus.emit(session, "sales.deal.created", {"number": deal.number, "title": deal.title,
        "deal_id": deal.id, "call_id": call.id, "entity_ref": f"deal:{deal.id}"})
    await session.flush()
    return context_out(call, receipt, command.organization_id, command.installation_revision,
        version=command.version, actor=actor)
