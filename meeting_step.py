"""Maintain a deal's next-step source when it is a scheduled meeting."""

from datetime import datetime, timezone

from sqlalchemy import delete, func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.domain.models import AuditLog
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.models import Deal, DealMeetingStep, DealTask

MEETING_STAGE = ("new_clients", "meeting")
MEETING_STEP_CHANGED = "sales.deal.meeting_step_changed"
SCHEDULED_MEETING_STATUSES = ("open", "in_progress")


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def is_scheduled_meeting(task: DealTask) -> bool:
    return (task.kind == "meeting" and task.status in SCHEDULED_MEETING_STATUSES and bool(task.title.strip())
            and task.due_at is not None and task.due_at >= _now())


async def next_meeting(session: AsyncSession, deal_id: int, *, exclude_id: int | None = None) -> DealTask | None:
    query = select(DealTask).where(
        DealTask.deal_id == deal_id,
        DealTask.kind == "meeting",
        DealTask.status.in_(SCHEDULED_MEETING_STATUSES),
        DealTask.due_at >= _now(),
        func.length(func.trim(DealTask.title)) > 0,
    )
    if exclude_id is not None:
        query = query.where(DealTask.id != exclude_id)
    candidates = await session.scalars(query.order_by(DealTask.due_at, DealTask.id)
                                       .with_for_update(of=DealTask).execution_options(populate_existing=True))
    return next((task for task in candidates if is_scheduled_meeting(task)), None)


def step_from_meeting(task: DealTask) -> dict:
    return {"next_step": task.title.strip()[:128], "next_step_at": task.due_at}


async def bind_meeting_step(session: AsyncSession, deal: Deal, task: DealTask | None) -> None:
    """The caller owns the deal lock. The SQL trigger runs before the new binding is written."""
    await session.flush()
    await session.execute(delete(DealMeetingStep).where(DealMeetingStep.deal_id == deal.id))
    if task is not None:
        await session.execute(insert(DealMeetingStep).values(deal_id=deal.id, task_id=task.id))


def _step_snapshot(deal: Deal, task_id: int | None) -> dict:
    return {"meeting_step_task_id": task_id, "next_step": deal.next_step,
            "next_step_at": deal.next_step_at.isoformat() if deal.next_step_at is not None else None}


async def current_meeting_binding(session: AsyncSession, deal_id: int) -> int | None:
    return await session.scalar(select(DealMeetingStep.task_id).where(DealMeetingStep.deal_id == deal_id))


async def apply_meeting_step(
    session: AsyncSession, deal: Deal, task: DealTask | None, *, previous_task_id: int | None, actor: str,
) -> None:
    before = _step_snapshot(deal, previous_task_id)
    deal.next_step = task.title.strip()[:128] if task is not None else None
    deal.next_step_at = task.due_at if task is not None else None
    after = _step_snapshot(deal, task.id if task is not None else None)
    if before == after:
        return
    await bind_meeting_step(session, deal, task)
    organization_id = await session.scalar(select(DealOwnership.organization_id).where(DealOwnership.deal_id == deal.id))
    session.add(AuditLog(actor=actor, action=MEETING_STEP_CHANGED, entity_ref=f"deal:{deal.id}", detail={
        "deal_number": deal.number, "organization_id": organization_id,
        "changes": {field: {"before": value, "after": after[field]}
                    for field, value in before.items() if value != after[field]},
    }))


async def update_bound_meeting_step(session: AsyncSession, deal: Deal, task: DealTask, *, actor: str) -> None:
    bound_id = await current_meeting_binding(session, deal.id)
    if bound_id != task.id:
        return
    meeting = task if is_scheduled_meeting(task) else await next_meeting(session, deal.id, exclude_id=task.id)
    await apply_meeting_step(session, deal, meeting, previous_task_id=bound_id, actor=actor)


async def adopt_new_meeting(session: AsyncSession, deal: Deal, task: DealTask, *, actor: str) -> None:
    if (deal.funnel, deal.stage) != MEETING_STAGE or (deal.next_step or "").strip() or deal.next_step_at is not None:
        return
    if is_scheduled_meeting(task):
        meeting = await next_meeting(session, deal.id)
        if meeting is not None:
            await apply_meeting_step(session, deal, meeting, previous_task_id=None, actor=actor)
