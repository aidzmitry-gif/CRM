"""Exact idempotent command for ordinary CRM task creation."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from uuid import UUID

from fastapi import HTTPException
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.domain.installation import PlatformInstallation
from core.domain.models import OutboxEvent
from core.services.auth import CurrentUser
from modules.hr.models import Employee
from modules.sales.access import (
    DealAccess,
    require_owner_assignment,
    visible_deal_or_404,
)
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.deal_loss import lock_mutation
from modules.sales.meeting_step import adopt_new_meeting
from modules.sales.models import Deal, DealTask, DealTaskCreateReceipt, DealTaskCrmLink
from modules.sales.next_step_command import (
    _current_actor_and_access,
)
from modules.sales.schemas import (
    DealTaskCreateCommandV1,
    DealTaskCreateContextV1Out,
    DealTaskCreateOriginalResultV1,
    DealTaskCreateReconcileOutV1,
    DealTaskCreateResultV1,
    TaskParticipantCandidate,
    TaskParticipantPage,
    TaskPlan,
)
from modules.sales.task_plan import (
    can_reassign_task_plan,
    plan_assignee,
    search_task_participants,
    write_task_plan,
)
from modules.sales.work_intake import resolve_card_step_scope


def _canonical(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def task_create_command_hash(value: dict) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _as_naive_utc(value: datetime | None) -> datetime | None:
    instant = _as_utc(value)
    return instant.replace(tzinfo=None) if instant is not None else None


async def _require_command_session(session: AsyncSession) -> None:
    """Receipt commits depend on PostgreSQL uniqueness and READ COMMITTED semantics."""
    if not session.is_active:
        await session.rollback()
        raise HTTPException(409, "Task command transaction is inactive; reload and try again")
    if session.new or session.dirty or session.deleted:
        await session.rollback()
        raise HTTPException(409, "Task command requires a clean transaction; reload and try again")
    bind = session.get_bind()
    if getattr(getattr(bind, "dialect", None), "name", None) != "postgresql":
        await session.rollback()
        raise HTTPException(503, "Idempotent task commands require PostgreSQL")
    try:
        with session.no_autoflush:
            isolation = await session.scalar(text("SHOW transaction_isolation"))
    except Exception as exc:
        await session.rollback()
        raise HTTPException(503, "Task command transaction settings cannot be verified") from exc
    if not isinstance(isolation, str) or isolation.lower() != "read committed":
        await session.rollback()
        raise HTTPException(503, "Idempotent task commands require READ COMMITTED")


async def _lock_task_read(session: AsyncSession, deal_id: int, access: DealAccess) -> Deal:
    await visible_deal_or_404(session, deal_id, access)
    deal = await session.scalar(
        select(Deal).where(Deal.id == deal_id).with_for_update(read=True)
        .execution_options(populate_existing=True)
    )
    if deal is None:
        raise HTTPException(404, "Deal not found")
    # Procurement locks the deal before its book mapping. Keep the same order.
    await session.execute(
        select(DealOwnership.deal_id).where(DealOwnership.deal_id == deal_id).with_for_update(read=True)
    )
    return deal


async def _authorize_task_scope(session, core, claimed_user, deal, organization_id: int, revision: int):
    # Both the selected installation and the exact deal's CRM provenance are
    # checked by the same resolver used for saving the next step in the card.
    scope = await resolve_card_step_scope(session, deal.id, organization_id, revision)
    actor, effective, access, _locked = await _current_actor_and_access(session, core, claimed_user, deal)
    await scope.check_actor(session, actor, deal)
    return actor, effective, access


def _command_data(deal_id: int, payload: DealTaskCreateCommandV1) -> dict:
    return {"deal_id": deal_id, **payload.model_dump(mode="json")}


async def _owned_identity(session: AsyncSession, receipt: DealTaskCreateReceipt):
    """Verify immutable identity rows without requiring mutable task values to match history."""
    task = await session.scalar(
        select(DealTask).where(DealTask.id == receipt.task_id)
        .execution_options(populate_existing=True)
    )
    link = await session.scalar(
        select(DealTaskCrmLink).where(
            DealTaskCrmLink.id == receipt.link_id,
            DealTaskCrmLink.task_id == receipt.task_id,
            DealTaskCrmLink.deal_id == receipt.deal_id,
            DealTaskCrmLink.ordinal == 0,
        ).execution_options(populate_existing=True)
    )
    if task is None or task.id != receipt.task_id or task.deal_id != receipt.deal_id or task.source_ref is not None:
        raise HTTPException(409, "Stored task receipt identity requires reconciliation")
    if link is None:
        raise HTTPException(409, "Stored task link receipt requires reconciliation")
    return task


async def _verified_receipt(
    session: AsyncSession,
    receipt: DealTaskCreateReceipt,
    *,
    deal_id: int,
    organization_id: int,
    installation_revision: int,
    actor_user_id: int,
):
    try:
        if str(UUID(receipt.request_key)) != receipt.request_key:
            raise ValueError("receipt key is not canonical")
        command = DealTaskCreateCommandV1.model_validate(
            {key: value for key, value in receipt.command.items() if key != "deal_id"}
        )
        digest = task_create_command_hash(receipt.command)
        original = DealTaskCreateOriginalResultV1.model_validate(receipt.original_result)
        crm_link = original.task.crm_links[0] if len(original.task.crm_links) == 1 else None
        if (receipt.command_hash != digest
                or receipt.command.get("deal_id") != receipt.deal_id
                or receipt.deal_id != deal_id
                or receipt.organization_id != organization_id
                or receipt.installation_revision != installation_revision
                or receipt.actor_user_id != actor_user_id
                or receipt.expected_principal != f"app_user:{actor_user_id}"
                or str(command.request_key) != receipt.request_key
                or command.organization_id != receipt.organization_id
                or command.installation_revision != receipt.installation_revision
                or command.expected_principal != receipt.expected_principal
                or original.version != 1
                or original.task.id != receipt.task_id
                or original.task.deal_id != receipt.deal_id
                or original.task.title != command.title
                or original.task.kind != command.kind
                or _as_naive_utc(original.task.due_at) != _as_naive_utc(command.due_at)
                or original.task.assignee_id != original.assigned_assignee_id
                or original.task.status != "open"
                or original.task.result is not None
                or original.task.plan != command.plan
                or original.task.imported
                or (command.assignee_id is not None
                    and original.assigned_assignee_id != command.assignee_id)
                or original.link_id != receipt.link_id
                or original.event_id != receipt.event_id
                or original.created_at != _as_utc(receipt.created_at)
                or crm_link is None or crm_link.ordinal != 0 or crm_link.deal_id != receipt.deal_id
                or crm_link.raw_binding is not None or crm_link.entity_type is not None
                or crm_link.source_id is not None
                or original.task.hidden_link_count != 0):
            raise ValueError("receipt facts do not match command scope")
        event = await session.get(OutboxEvent, receipt.event_id, populate_existing=True)
        expected_payload = {
            "task_id": receipt.task_id,
            "deal_id": receipt.deal_id,
            "entity_ref": f"deal:{receipt.deal_id}",
            "organization_id": receipt.organization_id,
            "installation_revision": receipt.installation_revision,
            "request_key": receipt.request_key,
            "command_hash": receipt.command_hash,
            "actor": receipt.expected_principal,
            "assignee_id": original.task.assignee_id,
        }
        if (event is None or event.id != receipt.event_id or event.version != 1
                or event.event_type != "sales.task.created" or event.payload != expected_payload):
            raise ValueError("receipt outbox provenance does not match")
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(409, "Stored task command receipt requires reconciliation") from exc
    task = await _owned_identity(session, receipt)
    return command, original, task


async def _current_task_out(session: AsyncSession, task: DealTask, access: DealAccess):
    # Imported lazily to reuse the legacy TaskOut visibility/serialization contract.
    from modules.sales.routes import _task_out_many

    return (await _task_out_many(session, [task], access))[0]


def _result(receipt: DealTaskCreateReceipt, original: DealTaskCreateOriginalResultV1, current_task, *, historical: bool):
    return DealTaskCreateResultV1(
        state="committed",
        result_kind="historical" if historical else "created",
        replayed=historical,
        request_key=UUID(receipt.request_key),
        deal_id=receipt.deal_id,
        organization_id=receipt.organization_id,
        installation_revision=receipt.installation_revision,
        actor_user_id=receipt.actor_user_id,
        expected_principal=receipt.expected_principal,
        command_hash=receipt.command_hash,
        created_task=original.task,
        current_task=current_task,
        link_id=receipt.link_id,
        event_id=receipt.event_id,
        created_at=_as_utc(receipt.created_at),
    )


async def create_deal_task(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    access: DealAccess,
    *,
    deal_id: int,
    payload: DealTaskCreateCommandV1,
):
    command = _command_data(deal_id, payload)
    digest = task_create_command_hash(command)
    key = str(payload.request_key)
    try:
        await _require_command_session(session)
        # Claiming a book and creating a task serialize in organization → deal order.
        deal, _, _ = await lock_mutation(session, deal_id, access, core, claimed_user, verify_ownership=True)
        organization_id = payload.organization_id
        actor, effective, fresh_access = await _authorize_task_scope(
            session, core, claimed_user, deal, organization_id, payload.installation_revision,
        )
        if payload.expected_principal != f"app_user:{actor.id}":
            raise HTTPException(409, "Account changed; reconcile this task command")
        with session.no_autoflush:
            prior = await session.scalar(
                select(DealTaskCreateReceipt).where(DealTaskCreateReceipt.request_key == key)
                .with_for_update(read=True).execution_options(populate_existing=True)
            )
        if prior is not None:
            if (prior.deal_id != deal_id or prior.organization_id != organization_id
                    or prior.installation_revision != payload.installation_revision
                    or prior.actor_user_id != actor.id
                    or prior.expected_principal != payload.expected_principal
                    or prior.command_hash != digest or prior.command != command):
                raise HTTPException(409, "Request key belongs to a different task command")
            _original_command, original, current_task = await _verified_receipt(
                session, prior, deal_id=deal_id, organization_id=organization_id,
                installation_revision=payload.installation_revision, actor_user_id=actor.id,
            )
            live = await _current_task_out(session, current_task, fresh_access)
            result = _result(prior, original, live, historical=True)
            await session.rollback()
            return result

        if payload.kind == "meeting" and (
            payload.due_at is None or payload.due_at <= datetime.now(timezone.utc)
        ):
            raise HTTPException(422, "Укажите время встречи, которое ещё не прошло")
        if payload.plan is None:
            assigned_id = require_owner_assignment(fresh_access, payload.assignee_id)
        else:
            assigned_id = await plan_assignee(
                session, fresh_access, effective.roles, organization_id, deal.owner_id, payload.assignee_id,
            )
        task = DealTask(
            deal_id=deal_id,
            title=payload.title,
            kind=payload.kind,
            assignee_id=assigned_id,
            due_at=_as_naive_utc(payload.due_at),
        )
        session.add(task)
        await session.flush()
        if payload.plan is not None:
            await write_task_plan(session, task, payload.plan, organization_id=organization_id)
        if payload.kind == "meeting":
            await adopt_new_meeting(session, deal, task, actor=actor.username)
        link = DealTaskCrmLink(task_id=task.id, ordinal=0, deal_id=deal_id)
        session.add(link)
        await session.flush()
        event = core.event_bus.emit(
            session,
            "sales.task.created",
            {
                "task_id": task.id,
                "deal_id": deal_id,
                "entity_ref": f"deal:{deal_id}",
                "organization_id": organization_id,
                "installation_revision": payload.installation_revision,
                "request_key": key,
                "command_hash": digest,
                "actor": f"app_user:{actor.id}",
                "assignee_id": assigned_id,
            },
        )
        await session.flush()
        created_task = await _current_task_out(session, task, fresh_access)
        created_at = datetime.now(timezone.utc)
        original = DealTaskCreateOriginalResultV1(
            version=1,
            task=created_task,
            assigned_assignee_id=assigned_id,
            link_id=link.id,
            event_id=event.id,
            created_at=created_at,
        )
        original_data = original.model_dump(mode="json")
        receipt = DealTaskCreateReceipt(
            request_key=key,
            deal_id=deal_id,
            organization_id=organization_id,
            installation_revision=payload.installation_revision,
            actor_user_id=actor.id,
            expected_principal=payload.expected_principal,
            command_hash=digest,
            command=command,
            original_result=original_data,
            task_id=task.id,
            link_id=link.id,
            event_id=event.id,
            created_at=created_at,
        )
        session.add(receipt)
        result = _result(receipt, original, created_task, historical=False)
        result.model_dump(mode="json")
        await session.commit()
        return result
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Task command outcome requires reconciliation; use the same request key") from exc
    except Exception:
        await session.rollback()
        raise


async def reconcile_deal_task_create(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    access: DealAccess,
    *,
    deal_id: int,
    request_key: UUID,
    organization_id: int,
    installation_revision: int,
):
    try:
        await _require_command_session(session)
        deal = await _lock_task_read(session, deal_id, access)
        actor, _, fresh_access = await _authorize_task_scope(
            session, core, claimed_user, deal, organization_id, installation_revision,
        )
        with session.no_autoflush:
            receipt = await session.scalar(
                select(DealTaskCreateReceipt).where(
                    DealTaskCreateReceipt.request_key == str(request_key),
                    DealTaskCreateReceipt.actor_user_id == actor.id,
                    DealTaskCreateReceipt.deal_id == deal_id,
                    DealTaskCreateReceipt.organization_id == organization_id,
                    DealTaskCreateReceipt.installation_revision == installation_revision,
                )
                .execution_options(populate_existing=True)
            )
        if receipt is None:
            result = DealTaskCreateReconcileOutV1(
                state="not_observed", request_key=request_key,
            )
        else:
            if receipt.expected_principal != f"app_user:{actor.id}":
                raise HTTPException(409, "Stored task command receipt requires reconciliation")
            _command, original, current_task = await _verified_receipt(
                session, receipt, deal_id=deal_id, organization_id=organization_id,
                installation_revision=installation_revision, actor_user_id=actor.id,
            )
            live = await _current_task_out(session, current_task, fresh_access)
            result = DealTaskCreateReconcileOutV1(
                state="committed", request_key=request_key,
                result=_result(receipt, original, live, historical=True),
            )
        await session.rollback()
        return result
    except Exception:
        await session.rollback()
        raise


async def _current_task_installation_scope(session, core, claimed_user, deal):
    installation = (await session.execute(select(
        PlatformInstallation.organization_id, PlatformInstallation.revision,
    ).where(PlatformInstallation.id == 1))).one_or_none()
    if installation is None:
        raise HTTPException(409, "Current deal organization context is unavailable; reload")
    organization_id, revision = installation
    actor, effective, access = await _authorize_task_scope(session, core, claimed_user, deal, organization_id, revision)
    return organization_id, revision, actor, effective, access


async def write_deal_task_plan(session, core, user, deal, task, plan: TaskPlan | None) -> bool:
    """Use the same exact installation scope for task plans through either write route."""
    async def resolve_organization():
        organization_id, *_ = await _current_task_installation_scope(session, core, user, deal)
        return organization_id

    return await write_task_plan(session, task, plan, resolve_organization=resolve_organization)


async def read_deal_task_participants(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    access: DealAccess,
    *,
    deal_id: int,
    query: str,
    offset: int,
    include_assignment: bool,
) -> TaskParticipantPage:
    """Resolve the organization from this deal and the current installation, not client inputs."""
    try:
        await _require_command_session(session)
        with session.no_autoflush:
            deal = await _lock_task_read(session, deal_id, access)
            organization_id, _, _, effective, fresh_access = await _current_task_installation_scope(
                session, core, claimed_user, deal,
            )
            page = await search_task_participants(session, organization_id, query, offset)
            if include_assignment:
                owner_name = await session.scalar(select(Employee.full_name).where(Employee.id == deal.owner_id))
                page.default_assignee = (
                    TaskParticipantCandidate(employee_id=deal.owner_id, name=owner_name.strip())
                    if deal.owner_id and owner_name and owner_name.strip() else None
                )
                page.can_reassign = can_reassign_task_plan(effective.roles, fresh_access)
            return page
    finally:
        await session.rollback()


async def read_deal_task_create_context(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    access: DealAccess,
    *,
    deal_id: int,
) -> DealTaskCreateContextV1Out:
    """Read current persisted command scope without creating or changing records."""
    try:
        await _require_command_session(session)
        with session.no_autoflush:
            deal = await _lock_task_read(session, deal_id, access)
            organization_id, revision, actor, _, _ = await _current_task_installation_scope(
                session, core, claimed_user, deal,
            )
            result = DealTaskCreateContextV1Out(
                version=1,
                deal_id=deal_id,
                organization_id=organization_id,
                installation_revision=revision,
                current_principal=f"app_user:{actor.id}",
                dataset_namespace=None,
            )
            result.model_dump(mode="json")
        await session.rollback()
        return result
    except Exception:
        await session.rollback()
        raise
