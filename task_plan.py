"""Task plan metadata. Task and deal access remain on their existing routes."""

from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import datetime
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from sqlalchemy import exists, false, func, inspect, or_, select, text
from sqlalchemy.orm import aliased

from config.settings import get_settings
from core.domain.models import User
from modules.accounting.models import AccessGrant, PayrollEmploymentBinding
from modules.hr.models import Employee
from modules.sales.access import DealAccess, require_owner_assignment, scope_deals
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.models import Deal, DealTask, DealTaskPlan
from modules.sales.schemas import TaskOut, TaskParticipantCandidate, TaskParticipantPage, TaskPlan
from modules.sales.work_intake import card_intake_organization


async def task_plans_available(session) -> bool:
    if session.get_bind().dialect.name == "postgresql":
        return bool(await session.scalar(text("SELECT to_regclass('sales.deal_task_plan') IS NOT NULL")))
    connection = await session.connection()
    return await connection.run_sync(lambda sync_connection: inspect(sync_connection).has_table(
        DealTaskPlan.__tablename__, schema=sync_connection.schema_for_object(DealTaskPlan.__table__),
    ))


async def read_task_plans(session, task_ids: set[int], access: DealAccess) -> dict[int, dict]:
    if not task_ids or not await task_plans_available(session):
        return {}
    query = select(DealTaskPlan.task_id, DealTaskPlan.details).where(DealTaskPlan.task_id.in_(task_ids))
    if access.own_only:
        query = query.join(DealTask, DealTask.id == DealTaskPlan.task_id).where(
            DealTask.deal_id.in_(scope_deals(select(Deal.id), access)),
        )
    rows = await session.execute(query)
    return dict(rows.all())


def _organization_participants(organization_id: int):
    query = select(Employee.id, func.trim(Employee.full_name).label("name")).where(
        Employee.status == "active", func.trim(Employee.full_name) != "",
    )
    auth_mode = get_settings().auth_mode
    if auth_mode not in {"dev", "oidc"}:
        return query.where(false())
    today = datetime.now(ZoneInfo("Europe/Minsk")).date()
    employment = aliased(PayrollEmploymentBinding)
    later = aliased(PayrollEmploymentBinding)
    superseded = exists().where(
        later.organization_id == organization_id,
        later.employee_id == employment.employee_id,
        later.contract_ref == employment.contract_ref,
        later.effective_from <= today,
        or_(later.effective_from > employment.effective_from,
            (later.effective_from == employment.effective_from) & (later.revision > employment.revision)),
    ).correlate(employment)
    current_employment = exists().where(
        employment.organization_id == organization_id,
        employment.employee_id == Employee.id,
        employment.effective_from <= today,
        employment.state == "active",
        ~superseded,
    ).correlate(Employee)
    identity = User.keycloak_user_id if auth_mode == "oidc" else User.username
    organization_access = exists(
        select(User.id).join(AccessGrant, AccessGrant.subject == identity).where(
            User.employee_id == Employee.id, User.status == "active",
            AccessGrant.organization_id == organization_id,
            AccessGrant.role.in_(("reader", "accountant", "chief")),
        )
    ).correlate(Employee)
    return query.where(or_(current_employment, organization_access))


async def search_task_participants(session, organization_id: int, query: str, offset: int) -> TaskParticipantPage:
    if not await task_plans_available(session):
        raise HTTPException(409, "Данные плана задачи пока недоступны в этой версии базы")
    selection = _organization_participants(organization_id)
    if query.strip():
        selection = selection.where(Employee.full_name.icontains(query.strip(), autoescape=True))
    page_size = 25
    rows = (await session.execute(
        selection.order_by(func.lower(Employee.full_name), Employee.id).offset(offset).limit(page_size + 1),
    )).all()
    return TaskParticipantPage(
        items=[TaskParticipantCandidate(employee_id=employee_id, name=name) for employee_id, name in rows[:page_size]],
        next_offset=offset + page_size if len(rows) > page_size else None,
    )


def can_reassign_task_plan(roles: list[str], access: DealAccess) -> bool:
    return not access.own_only and bool({"director", "sales_head"}.intersection(roles))


async def plan_assignee(session, access, roles, organization_id, default_id, requested_id) -> int:
    if requested_id is None or requested_id == default_id:
        if default_id is None:
            raise HTTPException(422, "Сначала назначьте ответственного за сделку")
        return require_owner_assignment(access, default_id)
    if not can_reassign_task_plan(roles, access):
        raise HTTPException(403, "Ответственного за задачу может изменить директор или РОП")
    await session.scalar(select(Employee.id).where(Employee.id == requested_id).with_for_update(read=True))
    if await session.scalar(_organization_participants(organization_id).where(Employee.id == requested_id)) is None:
        raise HTTPException(422, "Выберите действующего сотрудника юрлица этой сделки")
    return requested_id


async def read_task_participant_names(session, tasks: list[TaskOut], access: DealAccess) -> dict[int, dict[int, str]]:
    """Project names only for participants with current evidence in the task's own organization."""
    participants = {task.id: set(task.plan.co_assignee_ids + task.plan.observer_ids)
                    for task in tasks if task.plan is not None and task.deal_id is not None}
    participants = {task_id: ids for task_id, ids in participants.items() if ids}
    if not participants:
        return {}
    deal_ids = {task.deal_id for task in tasks if task.id in participants}
    scoped_deals = scope_deals(select(Deal.id, DealOwnership.organization_id)
                               .outerjoin(DealOwnership, DealOwnership.deal_id == Deal.id)
                               .where(Deal.id.in_(deal_ids)), access)
    organizations = dict((await session.execute(scoped_deals)).tuples().all())
    for deal_id, organization_id in organizations.items():
        if organization_id is None:
            organizations[deal_id] = await card_intake_organization(session, deal_id)
    task_organizations: dict[int, int] = {}
    people_by_organization: dict[int, set[int]] = defaultdict(set)
    for task in tasks:
        organization_id = organizations.get(task.deal_id)
        if organization_id is not None and task.id in participants:
            task_organizations[task.id] = organization_id
            people_by_organization[organization_id].update(participants[task.id])
    names = {organization_id: dict((await session.execute(
        _organization_participants(organization_id).where(Employee.id.in_(ids)),
    )).tuples().all()) for organization_id, ids in people_by_organization.items()}
    return {
        task_id: {employee_id: names[organization_id][employee_id]
                  for employee_id in participants[task_id] if employee_id in names[organization_id]}
        for task_id, organization_id in task_organizations.items()
    }


async def write_task_plan(
    session, task, plan: TaskPlan | None, *,
    organization_id: int | None = None,
    resolve_organization: Callable[[], Awaitable[int]] | None = None,
) -> bool:
    """Check new participants under the existing organization and deal mutation locks."""
    if not await task_plans_available(session):
        raise HTTPException(409, "Данные плана задачи пока недоступны в этой версии базы")
    stored = await session.get(DealTaskPlan, task.id)
    if plan is None:
        if stored is None:
            return False
        await session.delete(stored)
        return True
    participants = set(plan.co_assignee_ids + plan.observer_ids)
    if task.assignee_id in participants:
        raise HTTPException(422, "Ответственный уже участвует в задаче")
    details = plan.model_dump()
    if stored is not None and stored.details == details:
        return False
    old = stored.details if stored else {}
    added = (set(plan.co_assignee_ids).difference(old.get("co_assignee_ids", []))
             | set(plan.observer_ids).difference(old.get("observer_ids", [])))
    if added:
        if organization_id is None and resolve_organization is not None:
            organization_id = await resolve_organization()
        if organization_id is None:
            raise HTTPException(409, "Подтвердите юрлицо сделки перед выбором участников")
        # Identity administration locks Employee before committing an account change.
        # Wait for those locks before taking a fresh snapshot of eligibility.
        await session.scalars(select(Employee.id).where(Employee.id.in_(added))
                              .order_by(Employee.id).with_for_update(read=True, of=Employee))
        active = set(await session.scalars(
            _organization_participants(organization_id).where(Employee.id.in_(added)),
        ))
        if active != added:
            raise HTTPException(422, "Выберите действующих участников из списка юрлица этой сделки")
    if stored is None:
        session.add(DealTaskPlan(task_id=task.id, details=details))
    else:
        stored.details = details
    return True
