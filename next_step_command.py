"""Atomic next-step plus deal-owner task command and its durable receipt."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, time, timezone
from decimal import Decimal
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from config.access import is_super
from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog, OutboxEvent, User
from core.services.auth import has_permission
from core.services.crm_owners import resolve_crm_owner
from core.services.crm_work_intake import deal_intake_sources
from modules.hr.models import Employee
from modules.sales.access import get_deal_access_for_user, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.deal_field_events import emit_ship_deadline
from modules.sales.documents import lock_deal
from modules.sales.models import (
    Deal,
    DealDocument,
    DealNextStepBinding,
    DealNextStepTaskReceipt,
    DealStageEvent,
    DealTask,
    DealTaskCrmLink,
    Stage,
)
from modules.sales.repository import record_stage
from modules.sales.schemas import (
    DealCardStepCommand,
    DealCardStepContextOut,
    DealCardStepReceiptOut,
    DealNextStepSnapshotOut,
    DealNextStepSnapshotV3Out,
    DealNextStepTaskCommandIn,
    DealNextStepTaskCommandV2,
    DealNextStepTaskCommandV3,
    DealNextStepTaskContextV2Out,
    DealNextStepTaskContextV3Out,
    DealNextStepTaskOut,
    DealNextStepTaskReceiptOut,
    DealNextStepTaskReceiptV2Out,
    DealNextStepTaskReceiptV3Out,
    DealNextStepTaskReconcileOut,
    SalesWorkContactCommand,
    SalesWorkContactContextOut,
    SalesWorkContactReceiptOut,
    SalesWorkDraftRecovery,
    SalesWorkPriorTask,
    SalesWorkUndoBasis,
)
from modules.sales.work_intake import resolve_card_step_scope, resolve_contact_scope

NextStepCommand = (
    DealNextStepTaskCommandIn | DealNextStepTaskCommandV2 | DealNextStepTaskCommandV3
    | SalesWorkContactCommand | DealCardStepCommand
)
NextStepReceipt = (
    DealNextStepTaskReceiptOut | DealNextStepTaskReceiptV2Out | DealNextStepTaskReceiptV3Out
    | SalesWorkContactReceiptOut | DealCardStepReceiptOut
)
SALES_TASK_EDITED = "sales.task.updated"


def _canonical(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def command_hash(value: dict) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _as_db_utc(value: datetime | None) -> datetime | None:
    instant = _as_utc(value)
    return instant.replace(tzinfo=None) if instant is not None else None


def _snapshot(deal: Deal) -> DealNextStepSnapshotOut:
    return DealNextStepSnapshotOut(
        owner_id=deal.owner_id,
        funnel=deal.funnel,
        stage=deal.stage,
        next_step=deal.next_step,
        next_step_at=_as_utc(deal.next_step_at),
    )


def _v3_raw_db_timestamp(value: datetime | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.tzinfo is not None:
        raise ValueError("Unexpected timezone-aware database timestamp")
    return value.isoformat(timespec="microseconds")


def _snapshot_v3(deal: Deal) -> DealNextStepSnapshotV3Out:
    try:
        timestamp = _v3_raw_db_timestamp(deal.next_step_at)
    except ValueError as exc:
        raise HTTPException(409, "Stored deal timestamp requires reconciliation") from exc
    return DealNextStepSnapshotV3Out(
        owner_id=deal.owner_id,
        funnel=deal.funnel,
        stage=deal.stage,
        next_step=deal.next_step,
        next_step_at=timestamp,
        next_step_at_provenance="not_applicable" if timestamp is None else "unknown",
    )


def _v3_prior_deadline_matches(current: datetime | None, expected: str | None) -> bool:
    if expected is None:
        return current is None
    if current is None:
        return False
    try:
        _v3_raw_db_timestamp(current)
        parsed = datetime.fromisoformat(expected)
    except (TypeError, ValueError) as exc:
        raise HTTPException(409, "Stored deal timestamp requires reconciliation") from exc
    return current == parsed


async def _current_actor_and_access(
    session, core, claimed_user, deal, *, owner_user_id=None,
    required_permission: str = "sales.deal.write",
):
    """Lock all relevant app users in ID order, then re-resolve current CRM access."""
    auth_mode = get_settings().auth_mode
    if auth_mode == "oidc":
        if not claimed_user.keycloak_user_id:
            raise HTTPException(403, "A verified persisted CRM identity is required")
        identity_filter = User.keycloak_user_id == claimed_user.keycloak_user_id
    elif auth_mode == "dev":
        if not claimed_user.username or claimed_user.username == "anonymous" or claimed_user.keycloak_user_id:
            raise HTTPException(403, "A named persisted CRM identity is required")
        identity_filter = User.username == claimed_user.username
    else:
        raise HTTPException(403, "Unsupported CRM identity mode")

    actor_id = await session.scalar(select(User.id).where(identity_filter))
    if actor_id is None:
        raise HTTPException(403, "A persisted CRM identity is required")
    ids = sorted({actor_id, *([owner_user_id] if owner_user_id is not None else [])})
    locked_users = (await session.scalars(
        select(User).where(User.id.in_(ids)).order_by(User.id).with_for_update(read=True)
        .execution_options(populate_existing=True)
    )).all()
    locked_by_id = {row.id: row for row in locked_users}
    if actor_id not in locked_by_id:
        raise HTTPException(409, "CRM identity changed; reload before saving")
    # If the identity binding moved while locks were being acquired, fail instead of
    # locking a newly discovered user out of the globally sorted lock order.
    if await session.scalar(select(User.id).where(identity_filter)) != actor_id:
        raise HTTPException(409, "CRM identity changed; reload before saving")
    try:
        persisted_user, effective_user = await _current_sales_identity(
            session,
            claimed_user,
            auth_mode=auth_mode,
            user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Current persisted CRM identity is required") from exc
    if persisted_user.id != actor_id or not has_permission(core, effective_user, required_permission):
        if required_permission == "sales.deal.write":
            raise HTTPException(403, "Current sales.deal.write permission is required")
        raise HTTPException(403, f"Current {required_permission} permission is required")
    access = await get_deal_access_for_user(session, effective_user)
    await visible_deal_or_404(session, deal.id, access)
    return persisted_user, effective_user, access, locked_by_id


async def _installation_context(session, deal_id: int, organization_id: int, revision: int):
    ownership = await session.scalar(
        select(DealOwnership).where(DealOwnership.deal_id == deal_id)
        .execution_options(populate_existing=True)
    )
    if ownership is None or ownership.organization_id != organization_id:
        raise HTTPException(409, "Deal organization context changed; reload before saving")
    installation = await session.scalar(
        select(PlatformInstallation).where(PlatformInstallation.id == 1)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )
    if (installation is None or installation.organization_id != organization_id
            or installation.revision != revision):
        raise HTTPException(409, "Selected organization changed; reload before saving")
    return ownership


def verify_next_step_task_receipt(
    receipt: DealNextStepTaskReceipt, event: OutboxEvent | None,
) -> NextStepReceipt:
    try:
        if (str(UUID(receipt.request_key)) != receipt.request_key
                or command_hash(receipt.command) != receipt.command_hash):
            raise ValueError("receipt key or digest mismatch")
        if receipt.command.get("deal_id") != receipt.deal_id:
            raise ValueError("receipt deal mismatch")
        command_data = {key: value for key, value in receipt.command.items() if key != "deal_id"}
        version = command_data.get("version")
        opaque = version in (3, 4, 5)
        recovery_digest = None
        undo_digest = None
        deferred_until = None
        if version == 4:
            command = SalesWorkContactCommand.model_validate(command_data)
            original = dict(receipt.original_result)
            if "draft_recovery" in original:
                snapshot = original.pop("draft_recovery")
                recovery = SalesWorkDraftRecovery.model_validate(snapshot)
                if command.draft is None or (recovery.work_day, recovery.revision) != (
                    command.draft.work_day, command.draft.revision,
                ):
                    raise ValueError("draft recovery scope does not match")
                recovery_digest = command_hash(snapshot)
            if "undo_basis" in original:
                snapshot = original.pop("undo_basis")
                undo = SalesWorkUndoBasis.model_validate(snapshot)
                if recovery_digest is None or (undo.receivable_sha256 is not None) != (
                    command.contact.outcome == "promise"
                ):
                    raise ValueError("undo scope does not match")
                if undo.deal_invoices_sha256 is not None and undo.deal_revision is None:
                    raise ValueError("undo invoice evidence lacks a deal revision")
                undo_digest = command_hash(snapshot)
            result = SalesWorkContactReceiptOut.model_validate(original)
            if result.contact != command.contact or receipt.original_result.get("version") != 4:
                raise ValueError("receipt contact does not match")
        elif version == 5:
            command = DealCardStepCommand.model_validate(command_data)
            result = DealCardStepReceiptOut.model_validate(receipt.original_result)
            deferred_until = command.deferred_until
        elif version == 3:
            command = DealNextStepTaskCommandV3.model_validate(command_data)
            result = DealNextStepTaskReceiptV3Out.model_validate(receipt.original_result)
        elif version == 2:
            command = DealNextStepTaskCommandV2.model_validate(command_data)
            result = DealNextStepTaskReceiptV2Out.model_validate(receipt.original_result)
        else:
            command = DealNextStepTaskCommandIn.model_validate(command_data)
            result = DealNextStepTaskReceiptOut.model_validate(receipt.original_result)
        expected_owner = command.expected_owner_id
        if isinstance(command, DealCardStepCommand) and command.owner_id is not None:
            if expected_owner is not None:
                raise ValueError("existing owner cannot be replaced")
            expected_owner = command.owner_id
        expected_payload = {
            "task_id": receipt.task_id,
            "deal_id": receipt.deal_id,
            "entity_ref": f"deal:{receipt.deal_id}",
            "organization_id": receipt.organization_id,
            "installation_revision": receipt.installation_revision,
            "owner_id": expected_owner,
            "request_key": receipt.request_key,
            "actor": f"app_user:{receipt.actor_user_id}",
        }
        if recovery_digest is not None:
            expected_payload["draft_recovery_sha256"] = recovery_digest
        if undo_digest is not None:
            expected_payload["undo_basis_sha256"] = undo_digest
        expected_stage = command.expected_stage
        if deferred_until is not None:
            stage_event_id = event.payload.get("deferred_stage_event_id") if event is not None else None
            minsk_due = _as_utc(command.next_step_at).astimezone(ZoneInfo("Europe/Minsk"))
            if (type(stage_event_id) is not int or stage_event_id < 1
                    or result.after.stage == command.expected_stage
                    or minsk_due.date() != deferred_until or minsk_due.time() != time.min):
                raise ValueError("deferral history does not match")
            expected_payload["deferred_stage_event_id"] = stage_event_id
            expected_stage = result.after.stage
        expected_at = command.expected_next_step_at if opaque else _as_utc(command.expected_next_step_at)
        requested_at = _as_utc(command.next_step_at)
        requested_snapshot_at = (
            _v3_raw_db_timestamp(_as_db_utc(command.next_step_at)) if opaque else requested_at
        )
        expected_task_title = f"Следующий шаг: {command.next_step}" if opaque else command.next_step
        if (command.request_key != UUID(receipt.request_key)
                or command.organization_id != receipt.organization_id
                or command.installation_revision != receipt.installation_revision
                or receipt.actor_user_id < 1
                or result.request_key != UUID(receipt.request_key)
                or result.deal_id != receipt.deal_id
                or result.organization_id != receipt.organization_id
                or result.installation_revision != receipt.installation_revision
                or result.actor_user_id != receipt.actor_user_id
                or result.command_hash != receipt.command_hash
                or result.task.id != receipt.task_id
                or result.event_id != receipt.event_id
                or result.task.deal_id != receipt.deal_id
                or result.task.link_deal_id != receipt.deal_id
                or result.before.owner_id != command.expected_owner_id
                or result.before.funnel != command.expected_funnel
                or result.before.stage != command.expected_stage
                or result.before.next_step != command.expected_next_step
                or result.before.next_step_at != expected_at
                or result.after.owner_id != expected_owner
                or result.after.funnel != command.expected_funnel
                or result.after.stage != expected_stage
                or result.after.next_step != command.next_step
                or result.after.next_step_at != requested_snapshot_at
                or result.task.assignee_id != expected_owner
                or result.task.title != expected_task_title
                or result.task.kind != command.kind
                or result.task.due_at != requested_at
                or event is None or event.event_type != "sales.task.created"
                or event.payload != expected_payload):
            raise ValueError("receipt facts do not match")
        if isinstance(command, DealNextStepTaskCommandV2) and (
            command.expected_principal != f"app_user:{receipt.actor_user_id}"
            or result.actor != command.expected_principal
        ):
            raise ValueError("receipt principal mismatch")
        if opaque and (
            command.expected_principal != f"app_user:{receipt.actor_user_id}"
            or result.actor != command.expected_principal
            or result.before.next_step_at_provenance != command.expected_next_step_at_provenance
            or result.after.next_step_at_provenance != "unknown"
        ):
            raise ValueError("receipt principal or timestamp provenance mismatch")
        return result
    except (ValidationError, ValueError, TypeError, AttributeError, KeyError) as exc:
        raise HTTPException(409, "Stored next-step command receipt requires reconciliation") from exc


async def _verified_receipt(session: AsyncSession, receipt: DealNextStepTaskReceipt):
    event = await session.get(OutboxEvent, receipt.event_id, populate_existing=True)
    result = verify_next_step_task_receipt(receipt, event)
    if receipt.command.get("deferred_until") is not None:
        stage_event = await session.get(DealStageEvent, event.payload["deferred_stage_event_id"])
        if (stage_event is None or
                (stage_event.deal_id, stage_event.from_stage, stage_event.to_stage)
                != (result.deal_id, result.before.stage, result.after.stage)):
            raise HTTPException(409, "История условного отказа требует сверки")
    return result


async def _receipt_for_key(session, request_key: str):
    return await session.scalar(
        select(DealNextStepTaskReceipt).where(DealNextStepTaskReceipt.request_key == request_key)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )


async def _prepare_command_scope(session, core, claimed_user, access, deal_id, organization_id, revision,
                                 *, work_contact=False, card_step=False):
    from modules.sales.deal_loss import lock_mutation

    if work_contact:
        await visible_deal_or_404(session, deal_id, access)
        # Verify admission before taking the book lock. Recheck under the
        # same organization/deal locks used by ownership confirmation.
        await resolve_contact_scope(session, deal_id, organization_id, revision, lock_installation=False)
        await core.services.accounting.lock_event_organization(session, organization_id)
        await lock_deal(session, deal_id)
        deal = await visible_deal_or_404(session, deal_id, access)
        await session.refresh(deal)
        return deal, await resolve_contact_scope(session, deal_id, organization_id, revision)
    deal, _access, _user = await lock_mutation(
        session, deal_id, access, core, claimed_user, verify_ownership=card_step,
    )
    resolver = resolve_card_step_scope if card_step else _installation_context
    ownership = await resolver(session, deal_id, organization_id, revision)
    return deal, ownership


async def _prior_work_task(session: AsyncSession, deal_id: int, atomic: bool, meeting: bool):
    from modules.sales.current_step import current_step_task_id

    intake_enabled = await deal_intake_sources(session)
    for source, expression in (
        ("atomic", current_step_task_id(atomic, False, intake_enabled=intake_enabled)),
        ("meeting", current_step_task_id(False, meeting)),
    ):
        task_id = await session.scalar(select(expression).select_from(Deal).where(Deal.id == deal_id))
        if task_id is None:
            continue
        task = await session.get(DealTask, task_id, with_for_update={"read": True}, populate_existing=True)
        if task is None:
            raise HTTPException(409, "Предыдущая задача изменилась. Обновите сделку и повторите сохранение")
        return SalesWorkPriorTask(source=source, id=task_id, sha256=work_task_digest(task))
    return None


def work_task_digest(task: DealTask) -> str:
    values = {column.key: getattr(task, column.key) for column in DealTask.__table__.columns}
    for key in ("due_at", "created_at", "done_at"):
        if values[key] is not None:
            values[key] = values[key].isoformat()
    return command_hash(values)


async def work_contact_revision(session: AsyncSession, deal_id: int, *, lock: bool = False) -> int | None:
    if session.get_bind().dialect.name != "postgresql":
        return None
    if not await session.scalar(text("SELECT to_regclass('sales.work_contact_revision') IS NOT NULL")):
        return None
    query = "SELECT revision FROM sales.work_contact_revision WHERE deal_id = :deal_id"
    if lock:
        query += " FOR UPDATE"
    return await session.scalar(text(query), {"deal_id": deal_id})


async def work_contact_invoice_digest(session: AsyncSession, core, organization_id: int, deal_id: int) -> str:
    invoice_ids = list(await session.scalars(select(DealDocument.id).where(
        DealDocument.deal_id == deal_id, DealDocument.kind == "invoice",
    )))
    return await core.services.accounting.work_contact_invoice_digest(session, organization_id, invoice_ids)


async def _current_card_step(session, deal_id):
    from modules.sales.current_step import current_step_task_id, step_sources_available

    atomic, meeting = await step_sources_available(session)
    if not atomic:
        raise HTTPException(409, "Связь следующего шага с задачей недоступна")
    intake = await deal_intake_sources(session)
    task = await session.scalar(
        select(DealTask).join(Deal, Deal.id == DealTask.deal_id).where(
            Deal.id == deal_id, DealTask.id == current_step_task_id(atomic, meeting, intake_enabled=intake),
        ).with_for_update(read=True, of=DealTask).execution_options(populate_existing=True),
    )
    if task is None:
        return {"current_task_id": None, "current_task_fingerprint": None}
    return {"current_task_id": task.id, "current_task_fingerprint": work_task_digest(task)}


def _require_step_preparation(rules, payload, version, stale_message):
    if (rules is None or not rules.stage_available or not rules.requires_task
            or rules.version != version or rules.step_scope is None
            or (rules.step_scope.organization_id, rules.step_scope.installation_revision)
            != (payload.organization_id, payload.installation_revision)):
        raise HTTPException(409, stale_message)
    if not any(problem.field_id == "nextStep" and problem.task_required for problem in rules.problems):
        raise HTTPException(409, "Действующая задача уже связана со сделкой")


async def _prepare_card_step(session, core, deal, payload, access, user, owner):
    from modules.sales.catalog_price_context import deal_edit_token
    from modules.sales.clients import visible_client
    from modules.sales.crm_deal_rules import read_deal_card_rules, require_deal_rules
    from modules.sales.deal_loss import assert_not_pending
    from modules.sales.party_identity import prepare_missing_card_party, prepare_party_change
    from modules.sales.stages import active_board_stages, lock_stage_catalog, stage_scope_filter
    from modules.sales.work_intake import require_transition_stage_organization

    if payload.expected_edit_token != deal_edit_token(deal, card=True):
        raise HTTPException(409, "Поля сделки изменились. Обновите карточку")
    if deal.crm_client_id is not None:
        client = await visible_client(session, deal.crm_client_id, access, lock=True)
        if owner.employee_id != client.owner_id:
            raise HTTPException(422, "Владелец сделки должен совпадать с владельцем CRM-клиента")
    preparation = payload.prepare_funnel_transition
    stage_org = None
    if preparation:
        stage_org = await require_transition_stage_organization(
            session, core, user, access, deal, preparation.target_stage, status_code=409,
        )
    await lock_stage_catalog(session)
    stages = await active_board_stages(session, deal.funnel, organization_id=payload.organization_id)
    current_kind = next((row["kind"] for row in stages if row["id"] == deal.stage), None)
    if deal.closed_date or current_kind not in {"normal", "cond_lost"}:
        raise HTTPException(409, "Следующий шаг доступен для активной сделки")
    if payload.prepare_tender_submission:
        from modules.sales.tender_submission import ANNOUNCED, FUNNEL, SUBMITTED

        if (deal.funnel, deal.stage) != (FUNNEL, ANNOUNCED) or current_kind != "normal" or not any(
            row["id"] == SUBMITTED and row["kind"] == "normal" for row in stages
        ):
            raise HTTPException(409, "Запланировать шаг для подачи можно на этапе «Объявлен»")
        rules = await read_deal_card_rules(session, core, deal, user, target=(FUNNEL, SUBMITTED))
        _require_step_preparation(rules, payload, payload.expected_rule_version,
                                  "Правила подачи изменились. Проверьте карточку тендера")
    if preparation:
        from modules.sales.tender_submission import guard_tender_stage

        target = (preparation.target_funnel, preparation.target_stage)
        if target[0] == deal.funnel:
            raise HTTPException(422, "Выберите другую воронку")
        active_id = await session.scalar(select(Stage.id).where(
            Stage.funnel == target[0], Stage.code == target[1], Stage.kind == "normal", Stage.is_active.is_(True),
            await stage_scope_filter(session, stage_org),
        ))
        if active_id != preparation.target_stage_id:
            raise HTTPException(409, "Целевой этап изменился. Обновите сведения")
        await guard_tender_stage(session, deal, target)
        rules = await read_deal_card_rules(session, core, deal, user, target=target)
        _require_step_preparation(rules, payload, preparation.target_card_rule_version,
                                  "Правила целевого этапа изменились. Обновите сведения")
    deferred_stage = None
    if payload.deferred_until is not None:
        if current_kind != "normal":
            raise HTTPException(409, "Сделка уже отложена")
        targets = [row["id"] for row in stages if row["kind"] == "cond_lost"]
        if len(targets) != 1:
            raise HTTPException(422, "В воронке должен быть один активный этап условного отказа")
        minsk = ZoneInfo("Europe/Minsk")
        if payload.deferred_until <= datetime.now(minsk).date():
            raise HTTPException(422, "Укажите будущую дату возврата")
        if payload.next_step_at != datetime.combine(payload.deferred_until, time.min, minsk):
            raise HTTPException(422, "Срок задачи должен соответствовать началу выбранного дня по Минску")
        deferred_stage = targets[0]
    await assert_not_pending(session, deal.id)
    current_step = await _current_card_step(session, deal.id)
    current_task_id = current_step["current_task_id"]
    if (current_task_id != payload.expected_task_id
            or current_step["current_task_fingerprint"] != payload.expected_task_fingerprint):
        raise HTTPException(409, "Задача следующего шага изменилась. Обновите карточку")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    due = _as_db_utc(payload.next_step_at)
    if due <= now:
        raise HTTPException(422, "Укажите будущий срок следующего шага")
    prior_due = deal.next_step_at
    rescheduled = prior_due is not None and due != prior_due
    if rescheduled and payload.reason is None:
        raise HTTPException(422, "Укажите причину переноса срока")
    values = payload.fields.model_dump(exclude_unset=True, exclude={"custom_update"}) if payload.fields is not None else {}
    values.update(owner_id=owner.employee_id, next_step=payload.next_step, next_step_at=due)
    if payload.owner_id is not None:
        values["owner"] = owner.full_name
    if payload.counterparty_id is not None:
        values["counterparty_id"] = payload.counterparty_id
        await prepare_missing_card_party(session, deal, access, values)
        await prepare_party_change(session, values, deal=deal)
    task = DealTask(
        deal_id=deal.id, title=f"Следующий шаг: {payload.next_step}", kind=payload.kind,
        assignee_id=owner.employee_id, due_at=due, status="open",
    )
    custom_changes, _ = await require_deal_rules(
        session, core, deal, deal.funnel, deferred_stage or deal.stage, values, meeting=task,
        expected_version=payload.expected_rule_version,
        require_task_rule=deferred_stage is None and not (payload.prepare_tender_submission or preparation),
        custom_update=payload.fields.custom_update if payload.fields else None,
    )
    def audit_value(value):
        if isinstance(value, datetime):
            return value.isoformat(timespec="microseconds")
        if isinstance(value, Decimal):
            return format(value, "f")
        return value

    changes = dict(custom_changes)
    for field, new in values.items():
        old = getattr(deal, field)
        if old != new:
            changes[field] = {
                "before": audit_value(old), "after": audit_value(new),
            }
    session.add(AuditLog(
        actor=user.username, action="sales.deal.fields_updated", entity_ref=f"deal:{deal.id}",
        detail={"schema_version": 1, "deal_number": deal.number, "organization_id": payload.organization_id,
                "changes": changes, "reason": payload.reason, "previous_task_id": current_task_id,
                "request_key": str(payload.request_key)},
    ))
    return values, task, deferred_stage


async def create_next_step_task(
    session: AsyncSession,
    core,
    claimed_user,
    access,
    *,
    deal_id: int,
    payload: NextStepCommand,
) -> NextStepReceipt:
    """Write deal step, owner task, CRM link, outbox event, and receipt atomically."""
    # Optional workflow additions must preserve the hash of earlier receipts.
    exclude = set()
    if isinstance(payload, SalesWorkContactCommand) and payload.draft is None:
        exclude.add("draft")
    if isinstance(payload, DealCardStepCommand):
        exclude.update(field for field in ("deferred_until", "prepare_tender_submission", "prepare_funnel_transition")
                       if getattr(payload, field) is None)
    command = {"deal_id": deal_id, **payload.model_dump(mode="json", exclude=exclude)}
    if isinstance(payload, DealCardStepCommand) and payload.fields is not None:
        command["fields"] = payload.fields.model_dump(mode="json", exclude_unset=True)
    digest = command_hash(command)
    key = str(payload.request_key)
    card_step = isinstance(payload, DealCardStepCommand)
    opaque = isinstance(payload, (DealNextStepTaskCommandV3, SalesWorkContactCommand, DealCardStepCommand))
    try:
        deal, ownership = await _prepare_command_scope(
            session, core, claimed_user, access, deal_id, payload.organization_id,
            payload.installation_revision, work_contact=isinstance(payload, SalesWorkContactCommand),
            card_step=card_step,
        )
        # The current owner user is locked as a participant, but is not required to
        # remain active when replaying a previously committed command.
        owner_user_id = None
        proposed_owner_id = deal.owner_id if deal.owner_id is not None else (payload.owner_id if card_step else None)
        if proposed_owner_id is not None:
            owner_user_id = await session.scalar(select(User.id).where(User.employee_id == proposed_owner_id))
        actor, _effective, fresh_access, locked_users = await _current_actor_and_access(
            session, core, claimed_user, deal, owner_user_id=owner_user_id,
        )
        await visible_deal_or_404(session, deal_id, fresh_access)
        if card_step or isinstance(payload, SalesWorkContactCommand):
            await ownership.check_actor(session, actor, deal)
            if isinstance(payload, SalesWorkContactCommand) and payload.contact.outcome == "promise" and not ownership.book_bound:
                raise HTTPException(409, "Сначала подтвердите юрлицо сделки и выпустите счёт")
        if ((opaque or isinstance(payload, DealNextStepTaskCommandV2))
                and payload.expected_principal != f"app_user:{actor.id}"):
            raise HTTPException(409, "Учётная запись изменилась. Исходная команда требует сверки")

        prior = await _receipt_for_key(session, key)
        if prior is not None:
            if (prior.deal_id != deal_id or prior.organization_id != payload.organization_id
                    or prior.installation_revision != payload.installation_revision
                    or prior.actor_user_id != actor.id or prior.command_hash != digest
                    or prior.command != command):
                raise HTTPException(409, "Request key already belongs to a different command")
            historical = await _verified_receipt(session, prior)
            await session.rollback()
            return historical.model_copy(update={"replayed": True})

        if opaque:
            if (deal.owner_id, deal.funnel, deal.stage, deal.next_step) != (
                payload.expected_owner_id,
                payload.expected_funnel,
                payload.expected_stage,
                payload.expected_next_step,
            ) or not _v3_prior_deadline_matches(deal.next_step_at, payload.expected_next_step_at):
                raise HTTPException(409, "Deal changed; review the next step before saving")
        elif (deal.owner_id, deal.funnel, deal.stage, deal.next_step, _as_db_utc(deal.next_step_at)) != (
            payload.expected_owner_id,
            payload.expected_funnel,
            payload.expected_stage,
            payload.expected_next_step,
            _as_db_utc(payload.expected_next_step_at),
        ):
            raise HTTPException(409, "Deal changed; review the next step before saving")
        if ownership.organization_id != payload.organization_id:
            raise HTTPException(409, "Deal organization context changed; reload before saving")
        if card_step and payload.owner_id is not None:
            if not is_super(_effective.roles):
                raise HTTPException(403, "Для назначения ответственного требуется полномочие руководителя")
            if deal.owner_id is not None:
                raise HTTPException(409, "Ответственный уже назначен. Обновите карточку")
        if proposed_owner_id is None:
            raise HTTPException(422, "Назначьте действующего ответственного за сделку")
        owner = await resolve_crm_owner(session, employee_id=proposed_owner_id, lock=False)
        if owner.id not in locked_users or owner.employee_id != proposed_owner_id:
            raise HTTPException(409, "Deal owner identity changed; reload before saving")
        employee = await session.scalar(
            select(Employee).where(Employee.id == proposed_owner_id).with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        if employee is None or employee.status != "active":
            raise HTTPException(422, "Deal owner must be an active CRM employee")

        draft_recovery = None
        undo_basis = None
        if isinstance(payload, SalesWorkContactCommand):
            from modules.sales.deal_loss import assert_not_pending
            from modules.sales.stages import active_board_stages, lock_stage_catalog

            await lock_stage_catalog(session)
            stages = await active_board_stages(session, deal.funnel, organization_id=payload.organization_id)
            current_kind = next((row["kind"] for row in stages if row["id"] == deal.stage), None)
            terminal_promise = payload.contact.outcome == "promise" and current_kind in {"won", "lost"}
            if not terminal_promise and (deal.closed_date or current_kind not in {"normal", "cond_lost"}):
                raise HTTPException(409, "Результат контакта доступен для активной сделки")
            await assert_not_pending(session, deal.id)
            minsk = ZoneInfo("Europe/Minsk")
            try:
                due_day = payload.next_step_at.astimezone(minsk).date()
            except OverflowError as exc:
                raise HTTPException(422, "Неверный срок следующего шага") from exc
            today = datetime.now(minsk).date()
            receivable_digest = None
            if due_day < today:
                raise HTTPException(422, "Укажите срок следующего шага не раньше сегодняшнего дня")
            if payload.contact.outcome == "promise":
                from modules.sales.invoice_settlements import current_invoice_receivable

                promise = payload.contact
                if actor.employee_id != deal.owner_id:
                    raise HTTPException(403, "Обещание оплаты фиксирует ответственный за сделку")
                if promise.promised_on < today:
                    raise HTTPException(422, "Укажите дату обещания не раньше сегодняшнего дня")
                if due_day < promise.promised_on:
                    raise HTTPException(422, "Контроль оплаты не может быть раньше обещанной даты")
                basis = await current_invoice_receivable(
                    session, core, _effective, fresh_access, ownership.organization_id,
                    promise.document_id, today, deal_id=deal.id, include_evidence=payload.draft is not None,
                )
                if (basis["status"] != "open" or basis["document_version"] != promise.document_version
                        or basis["currency"] != promise.currency or Decimal(promise.amount) > Decimal(basis["amount"])):
                    raise HTTPException(409, "Проверьте счёт, валюту и текущий остаток перед сохранением обещания")
                if payload.draft is not None:
                    receivable_digest = basis["evidence_sha256"]
            if payload.draft is not None:
                from modules.sales.work_drafts import consume_sales_work_draft

                recovery = await consume_sales_work_draft(
                    session, deal_id=deal_id, organization_id=ownership.organization_id,
                    installation_revision=payload.installation_revision, actor_user_id=actor.id,
                    work_day=payload.draft.work_day, outcome=payload.contact.outcome,
                    revision=payload.draft.revision,
                )
                draft_invoice = recovery.content.promise_invoice
                if payload.contact.outcome == "promise" and draft_invoice is not None and (
                    draft_invoice.document_id, draft_invoice.document_version, draft_invoice.currency
                ) != (payload.contact.document_id, payload.contact.document_version, payload.contact.currency):
                    raise HTTPException(409, "Счёт в черновике изменился. Проверьте выбранный документ")
                draft_recovery = recovery.model_dump(mode="json")
                from modules.sales.current_step import step_sources_available

                atomic, meeting = await step_sources_available(session)
                if atomic and meeting:
                    undo_basis = SalesWorkUndoBasis(
                        prior_task=await _prior_work_task(session, deal.id, atomic, meeting),
                        receivable_sha256=receivable_digest,
                    )

        before = _snapshot_v3(deal) if opaque else _snapshot(deal)
        due_at = _as_db_utc(payload.next_step_at)
        deferred_event = None
        if card_step:
            values, task, deferred_stage = await _prepare_card_step(
                session, core, deal, payload, fresh_access, _effective, owner,
            )
            if deferred_stage is not None:
                deferred_event = record_stage(session, deal, deferred_stage, by=_effective.username)
            prior_ship_deadline = deal.ship_deadline
            for name, value in values.items():
                setattr(deal, name, value)
            if deal.ship_deadline and deal.ship_deadline != prior_ship_deadline:
                await emit_ship_deadline(session, core, deal)
        else:
            task = DealTask(
                deal_id=deal_id,
                title=f"Следующий шаг: {payload.next_step}" if opaque else payload.next_step,
                kind=payload.kind,
                assignee_id=deal.owner_id,
                due_at=due_at,
                status="open",
            )
            if isinstance(payload, SalesWorkContactCommand):
                from modules.sales.crm_deal_rules import require_deal_rules

                try:
                    await require_deal_rules(
                        session, core, deal, deal.funnel, deal.stage,
                        {"next_step": payload.next_step, "next_step_at": due_at}, meeting=task,
                    )
                except HTTPException as exc:
                    if not isinstance(exc.detail, dict) or exc.detail.get("code") != "crm_deal_rule_fields_required":
                        raise
                    detail = {**exc.detail, "message": f"{exc.detail['message']}. Заполните поля в карточке сделки."}
                    raise HTTPException(exc.status_code, detail) from exc
            deal.next_step = payload.next_step
            deal.next_step_at = due_at
        session.add(task)
        await session.flush()
        link = DealTaskCrmLink(task_id=task.id, ordinal=0, deal_id=deal_id)
        session.add(link)
        event_payload = {
            "task_id": task.id,
            "deal_id": deal_id,
            "entity_ref": f"deal:{deal_id}",
            "organization_id": ownership.organization_id,
            "installation_revision": payload.installation_revision,
            "owner_id": deal.owner_id,
            "request_key": key,
            "actor": f"app_user:{actor.id}",
        }
        if deferred_event is not None:
            event_payload["deferred_stage_event_id"] = deferred_event.id
            session.add(AuditLog(
                actor=_effective.username, action="sales.deal.deferred", entity_ref=f"deal:{deal.id}",
                detail={"stage_event_id": deferred_event.id, "request_key": key,
                        "organization_id": payload.organization_id, "actor_id": actor.id,
                        "deferred_until": payload.deferred_until.isoformat(), "reason": payload.reason},
            ))
        if draft_recovery is not None:
            event_payload["draft_recovery_sha256"] = command_hash(draft_recovery)
        if undo_basis is not None:
            await session.flush()
            undo_basis.deal_revision = await work_contact_revision(session, deal_id)
            if undo_basis.deal_revision is not None:
                undo_basis.deal_invoices_sha256 = await work_contact_invoice_digest(
                    session, core, ownership.organization_id, deal_id,
                )
                from modules.sales.work_undo import work_undo_available

                if await work_undo_available(session):
                    undo_basis.undo_version = 1
            undo_basis = undo_basis.model_dump(mode="json")
            event_payload["undo_basis_sha256"] = command_hash(undo_basis)
        event = core.event_bus.emit(session, "sales.task.created", event_payload)
        await session.flush()
        after = _snapshot_v3(deal) if opaque else _snapshot(deal)
        created_at = datetime.now(timezone.utc)
        task_out = DealNextStepTaskOut(
            id=task.id,
            deal_id=deal_id,
            title=task.title,
            kind=task.kind,
            assignee_id=deal.owner_id,
            due_at=_as_utc(task.due_at),
            status="open",
            link_deal_id=link.deal_id,
        )
        result_fields = dict(
            request_key=payload.request_key,
            deal_id=deal_id,
            organization_id=ownership.organization_id,
            installation_revision=payload.installation_revision,
            actor_user_id=actor.id,
            command_hash=digest,
            before=before,
            after=after,
            task=task_out,
            event_id=event.id,
            created_at=created_at,
        )
        if isinstance(payload, SalesWorkContactCommand):
            result = SalesWorkContactReceiptOut(
                **result_fields, actor=f"app_user:{actor.id}", contact=payload.contact,
            )
        elif card_step:
            result = DealCardStepReceiptOut(**result_fields, actor=f"app_user:{actor.id}")
        elif isinstance(payload, DealNextStepTaskCommandV3):
            result = DealNextStepTaskReceiptV3Out(
                **result_fields, actor=f"app_user:{actor.id}",
            )
        elif isinstance(payload, DealNextStepTaskCommandV2):
            result = DealNextStepTaskReceiptV2Out(
                **result_fields, actor=f"app_user:{actor.id}",
            )
        else:
            result = DealNextStepTaskReceiptOut(**result_fields)
        original_result = result.model_dump(mode="json")
        if draft_recovery is not None:
            original_result["draft_recovery"] = draft_recovery
        if undo_basis is not None:
            original_result["undo_basis"] = undo_basis
        receipt = DealNextStepTaskReceipt(
            request_key=key,
            deal_id=deal_id,
            organization_id=ownership.organization_id,
            installation_revision=payload.installation_revision,
            actor_user_id=actor.id,
            command_hash=digest,
            command=command,
            original_result=original_result,
            task_id=task.id,
            event_id=event.id,
            created_at=created_at,
        )
        session.add(receipt)
        if card_step:
            await session.flush()
            binding = await session.get(DealNextStepBinding, deal_id, populate_existing=True)
            if binding is None or binding.task_id != task.id:
                raise HTTPException(409, "Не удалось подтвердить связь задачи с карточкой")
        await session.commit()
        return result
    except IntegrityError as exc:
        await session.rollback()
        # A concurrent exact request may have won the globally unique key. The
        # caller can safely retry with this same UUID; never mint a new one here.
        if card_step:
            raise HTTPException(409, detail={
                "code": "next_step_commit_unconfirmed", "message": "Сверьте запись по исходному ключу команды",
            }) from exc
        raise HTTPException(409, "Command outcome requires reconciliation; retry with the same request key") from exc
    except Exception:
        await session.rollback()
        raise


async def reconcile_next_step_task(
    session: AsyncSession,
    core,
    claimed_user,
    access,
    *,
    deal_id: int,
    request_key: UUID,
    organization_id: int,
    installation_revision: int,
) -> DealNextStepTaskReconcileOut:
    """Read an exact historical receipt after current visibility and installation checks."""
    try:
        await visible_deal_or_404(session, deal_id, access)
        deal = await session.scalar(
            select(Deal).where(Deal.id == deal_id).with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        ownership = await _installation_context(session, deal_id, organization_id, installation_revision)
        actor, _effective, fresh_access, _locked = await _current_actor_and_access(
            session, core, claimed_user, deal,
        )
        await visible_deal_or_404(session, deal_id, fresh_access)
        receipt = await _receipt_for_key(session, str(request_key))
        if receipt is None:
            await session.rollback()
            return DealNextStepTaskReconcileOut(state="not_observed", request_key=request_key)
        if receipt.command.get("version") != 1:
            raise HTTPException(409, "Для этой команды требуется версия контекста 2")
        if (receipt.deal_id != deal_id or receipt.organization_id != ownership.organization_id
                or receipt.actor_user_id != actor.id):
            raise HTTPException(409, "Request key belongs to a different actor, deal, or organization")
        result = await _verified_receipt(session, receipt)
        await session.rollback()
        return DealNextStepTaskReconcileOut(
            state="committed", request_key=request_key,
            receipt=result.model_copy(update={"replayed": True}),
        )
    except Exception:
        await session.rollback()
        raise


async def read_next_step_task_context_v2(
    session: AsyncSession,
    core,
    claimed_user,
    access,
    *,
    deal_id: int,
    request_key: UUID,
    organization_id: int,
    installation_revision: int,
) -> DealNextStepTaskContextV2Out:
    """Read a fresh actor-bound deal snapshot and only an exact v2 receipt."""
    try:
        await visible_deal_or_404(session, deal_id, access)
        deal = await session.scalar(
            select(Deal).where(Deal.id == deal_id).with_for_update(read=True)
            .execution_options(populate_existing=True)
        )
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        ownership = await _installation_context(
            session, deal_id, organization_id, installation_revision,
        )
        owner_user_id = None
        if deal.owner_id is not None:
            owner_user_id = await session.scalar(select(User.id).where(User.employee_id == deal.owner_id))
        actor, _effective, fresh_access, _locked_users = await _current_actor_and_access(
            session, core, claimed_user, deal, owner_user_id=owner_user_id,
        )
        await visible_deal_or_404(session, deal_id, fresh_access)
        receipt = await _receipt_for_key(session, str(request_key))
        result = None
        state = "not_observed"
        if receipt is not None:
            if (receipt.command.get("version") != 2 or receipt.deal_id != deal_id
                    or receipt.organization_id != ownership.organization_id
                    or receipt.actor_user_id != actor.id):
                raise HTTPException(409, "Ключ команды относится к другой версии или области")
            result = await _verified_receipt(session, receipt)
            if not isinstance(result, DealNextStepTaskReceiptV2Out):
                raise HTTPException(409, "История команды требует сверки")
            result = result.model_copy(update={"replayed": True})
            state = "committed"
        context = DealNextStepTaskContextV2Out(
            state=state,
            request_key=request_key,
            deal_id=deal_id,
            organization_id=ownership.organization_id,
            installation_revision=installation_revision,
            current_principal=f"app_user:{actor.id}",
            snapshot=_snapshot(deal),
            receipt=result,
        )
        await session.rollback()
        return context
    except Exception:
        await session.rollback()
        raise


async def read_next_step_task_context_v3(
    session: AsyncSession,
    core,
    claimed_user,
    access,
    *,
    deal_id: int,
    request_key: UUID,
    organization_id: int,
    installation_revision: int,
    version: int = 3,
) -> DealNextStepTaskContextV3Out | SalesWorkContactContextOut | DealCardStepContextOut:
    """Read an actor-bound context with the exact opaque database timestamp."""
    contact = version == 4
    card_step = version == 5
    try:
        if card_step:
            from modules.sales.deal_loss import lock_mutation

            deal, _, _ = await lock_mutation(session, deal_id, access, core, claimed_user,
                                              verify_ownership=True, read_only=True)
            ownership = await resolve_card_step_scope(session, deal_id, organization_id, installation_revision)
        else:
            await visible_deal_or_404(session, deal_id, access)
            deal = await session.scalar(
                select(Deal).where(Deal.id == deal_id).with_for_update(read=True)
                .execution_options(populate_existing=True)
            )
            if deal is None:
                raise HTTPException(404, "Сделка не найдена")
        if contact:
            ownership = await resolve_contact_scope(session, deal_id, organization_id, installation_revision)
        elif not card_step:
            ownership = await _installation_context(session, deal_id, organization_id, installation_revision)
        owner_user_id = None
        if deal.owner_id is not None:
            owner_user_id = await session.scalar(select(User.id).where(User.employee_id == deal.owner_id))
        actor, _effective, fresh_access, _locked_users = await _current_actor_and_access(
            session, core, claimed_user, deal, owner_user_id=owner_user_id,
        )
        await visible_deal_or_404(session, deal_id, fresh_access)
        if contact or card_step:
            await ownership.check_actor(session, actor, deal)
        receipt = await _receipt_for_key(session, str(request_key))
        result = None
        state = "not_observed"
        receipt_type, context_type = {
            3: (DealNextStepTaskReceiptV3Out, DealNextStepTaskContextV3Out),
            4: (SalesWorkContactReceiptOut, SalesWorkContactContextOut),
            5: (DealCardStepReceiptOut, DealCardStepContextOut),
        }[version]
        if receipt is not None:
            if (receipt.command.get("version") != version or receipt.deal_id != deal_id
                    or receipt.organization_id != ownership.organization_id
                    or (version in (4, 5) and receipt.installation_revision != installation_revision)
                    or receipt.actor_user_id != actor.id):
                raise HTTPException(409, "Ключ команды относится к другой версии или области")
            result = await _verified_receipt(session, receipt)
            if not isinstance(result, receipt_type):
                raise HTTPException(409, "История команды требует сверки")
            result = result.model_copy(update={"replayed": True})
            state = "committed"
        card_context = await _current_card_step(session, deal_id) if version == 5 else {}
        context = context_type(
            **card_context,            state=state,
            request_key=request_key,
            deal_id=deal_id,
            organization_id=ownership.organization_id,
            installation_revision=installation_revision,
            current_principal=f"app_user:{actor.id}",
            snapshot=_snapshot_v3(deal),
            receipt=result,
        )
        await session.rollback()
        return context
    except Exception:
        await session.rollback()
        raise
