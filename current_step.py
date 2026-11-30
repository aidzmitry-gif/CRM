"""Read the exact task that supplies a deal's present next step."""

from sqlalchemy import Integer, and_, func, null, or_, select, text

from core.domain.installation import PlatformInstallation
from core.services.crm_work_intake import DealIntakeSources
from modules.sales.meeting_step import SCHEDULED_MEETING_STATUSES
from modules.sales.models import (
    Deal,
    DealMeetingStep,
    DealNextStepBinding,
    DealNextStepTaskReceipt,
    DealTask,
)
from modules.sales.work_intake import (
    direct_intake,
    has_book_ownership,
    lead_intake,
    unclaimed_intake,
    without_book_ownership,
)


async def step_sources_available(session) -> tuple[bool, bool]:
    if session.get_bind().dialect.name != "postgresql":
        return True, True
    row = (await session.execute(text(
        "SELECT to_regclass('sales.deal_next_step_binding') IS NOT NULL, "
        "to_regclass('sales.deal_meeting_step') IS NOT NULL"
    ))).one()
    return row[0], row[1]


def current_step_task_id(atomic: bool, meeting: bool, *, intake_enabled: DealIntakeSources = DealIntakeSources()):
    atomic_id = null().cast(Integer)
    if atomic:
        version = DealNextStepTaskReceipt.command["version"].as_integer()
        organization = PlatformInstallation.organization_id
        scope = [has_book_ownership(organization), and_(version == 4, unclaimed_intake(organization, intake_enabled))]
        if intake_enabled.direct:
            scope.append(and_(version == 5, without_book_ownership(), direct_intake(organization)))
        if intake_enabled.lead:
            scope.append(and_(version == 5, without_book_ownership(), lead_intake(organization)))
        atomic_id = (
            select(DealNextStepBinding.task_id).select_from(DealNextStepBinding)
            .join(DealTask, DealTask.id == DealNextStepBinding.task_id)
            .join(DealNextStepTaskReceipt, DealNextStepTaskReceipt.task_id == DealTask.id)
            .join(PlatformInstallation, and_(PlatformInstallation.id == 1,
                  PlatformInstallation.organization_id == DealNextStepTaskReceipt.organization_id,
                  PlatformInstallation.revision == DealNextStepTaskReceipt.installation_revision))
            .where(
                DealNextStepBinding.deal_id == Deal.id, DealTask.deal_id == Deal.id,
                DealNextStepTaskReceipt.deal_id == Deal.id,
                or_(*scope),
                DealTask.source_ref.is_(None), DealTask.due_at == Deal.next_step_at,
                DealTask.status.in_(("open", "in_progress", "awaiting_control", "postponed")),
            ).correlate(Deal).scalar_subquery()
        )

    meeting_id = null().cast(Integer)
    if meeting:
        meeting_id = (
            select(DealMeetingStep.task_id).select_from(DealMeetingStep)
            .join(DealTask, DealTask.id == DealMeetingStep.task_id)
            .where(
                DealMeetingStep.deal_id == Deal.id, DealTask.deal_id == Deal.id,
                DealTask.kind == "meeting", DealTask.due_at == Deal.next_step_at,
                DealTask.status.in_(SCHEDULED_MEETING_STATUSES),
            ).correlate(Deal).scalar_subquery()
        )
    return func.coalesce(atomic_id, meeting_id)
