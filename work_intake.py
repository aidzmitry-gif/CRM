"""Admit deals with confirmed CRM intake to commercial work."""

from dataclasses import dataclass

from fastapi import HTTPException
from sqlalchemy import and_, exists, false, func, or_, select, text

from core.domain.installation import CrmDirectDealIntake, CrmWorkIntake, PlatformInstallation
from core.services.crm_work_intake import (
    DealIntakeSources,
    active_intake_employee,
    deal_intake_sources,
)
from modules.hr.models import Employee
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.custom_card_fields import direct_card_values_available
from modules.sales.models import CallDealCreationReceipt, Deal, DealDocument
from modules.sales.stages import ORGANIZATION_STAGE_PREFIX, organization_stage_schema


def has_book_ownership(organization_id):
    return exists().where(
        DealOwnership.deal_id == Deal.id, DealOwnership.organization_id == organization_id,
    ).correlate(Deal, PlatformInstallation)


def direct_intake(organization_id):
    return exists().where(
        CrmDirectDealIntake.deal_id == Deal.id,
        CrmDirectDealIntake.organization_id == organization_id,
    ).correlate(Deal, PlatformInstallation)


def call_intake(organization_id):
    return exists().where(
        CallDealCreationReceipt.deal_id == Deal.id,
        CallDealCreationReceipt.organization_id == organization_id,
    ).correlate(Deal, PlatformInstallation)


def lead_intake(organization_id, *, match_owner=False):
    proof = exists().where(
        CrmWorkIntake.deal_id == Deal.id, CrmWorkIntake.organization_id == organization_id,
    )
    if match_owner:
        proof = proof.where(CrmWorkIntake.employee_id == Deal.owner_id)
    return proof.correlate(Deal, PlatformInstallation)


async def lead_card_values_available(session):
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regprocedure('sales.crm_lead_card_organization(integer)') IS NOT NULL"),
    ))


def lead_card_organization(deal_id):
    return func.sales.crm_lead_card_organization(deal_id)


async def card_intake_organization(session, deal_id):
    if await direct_card_values_available(session):
        direct_org = await session.scalar(select(CrmDirectDealIntake.organization_id).where(
            CrmDirectDealIntake.deal_id == deal_id,
        ))
        if direct_org is not None:
            return direct_org
    if await lead_card_values_available(session):
        return await session.scalar(select(lead_card_organization(deal_id)))
    return None


def without_book_ownership():
    return ~exists().where(DealOwnership.deal_id == Deal.id).correlate(Deal)


def without_book_or_documents():
    return and_(
        without_book_ownership(),
        ~exists().where(DealDocument.deal_id == Deal.id).correlate(Deal),
    )


def _proven_intake(organization_id, sources: DealIntakeSources):
    candidates = [false()]
    if sources.lead:
        candidates.append(lead_intake(organization_id, match_owner=True))
    if sources.direct:
        candidates.append(direct_intake(organization_id))
    return or_(*candidates)


def unclaimed_intake(organization_id, sources: DealIntakeSources):
    provenance = _proven_intake(organization_id, sources)
    if sources.call:
        provenance = or_(provenance, call_intake(organization_id))
    return and_(without_book_or_documents(), provenance)


def in_work_scope(organization_id, employee_id, sources: DealIntakeSources, *, team_board=False):
    candidates = [
        has_book_ownership(organization_id),
        and_(
            Deal.owner_id == employee_id,
            unclaimed_intake(organization_id, sources),
            exists().where(Employee.id == employee_id, Employee.status == "active").correlate(Deal),
        ),
    ]
    if team_board and sources.direct:
        candidates.append(and_(without_book_or_documents(), direct_intake(organization_id)))
    if team_board and sources.call:
        candidates.append(and_(without_book_or_documents(), call_intake(organization_id)))
    return or_(*candidates)


async def deal_stage_organization(session, deal_id: int, *, lock_installation: bool = False) -> int | None:
    """Resolve the selected organization only from the exact deal's provenance."""
    if not await organization_stage_schema(session):
        return None
    installation = PlatformInstallation
    sources = await deal_intake_sources(session)
    admitted = select(Deal.id).where(Deal.id == deal_id, or_(
        has_book_ownership(installation.organization_id),
        and_(without_book_ownership(), _proven_intake(installation.organization_id, sources)),
    )).correlate(installation).exists()
    query = select(installation.organization_id).where(installation.id == 1, admitted)
    if lock_installation:
        query = query.with_for_update(read=True, of=installation)
    return await session.scalar(query)


async def require_crm_board_member(session, core, user, access, organization_id):
    accounting = getattr(core.services, "accounting", None)
    try:
        if accounting is None:
            raise HTTPException(403, "Нет доступа к книге юрлица")
        await accounting.source_member(session, organization_id, user)
    except HTTPException as exc:
        if exc.status_code != 403 or not access.own_only or access.employee_id is None:
            raise
        if not await active_intake_employee(session, access.employee_id):
            raise


async def stage_organization_for_actor(session, core, user, access, deal_id: int) -> int | None:
    organization_id = await deal_stage_organization(session, deal_id)
    if organization_id is None:
        return None
    try:
        await require_crm_board_member(session, core, user, access, organization_id)
    except HTTPException as exc:
        if exc.status_code != 403:
            raise
        return None
    if await deal_stage_organization(session, deal_id, lock_installation=True) != organization_id:
        return None
    return organization_id


async def require_transition_stage_organization(
    session, core, user, access, deal, target_stage: str | None, *, status_code: int = 422,
) -> int | None:
    if not any(
        code and code.startswith(ORGANIZATION_STAGE_PREFIX) for code in (deal.stage, target_stage)
    ):
        return None
    organization_id = await stage_organization_for_actor(session, core, user, access, deal.id)
    if organization_id is None:
        raise HTTPException(status_code, "Нужна активная стадия юрлица сделки")
    return organization_id


@dataclass(frozen=True)
class WorkContactScope:
    organization_id: int
    book_bound: bool

    async def check_actor(self, session, actor, deal):
        if not self.book_bound and (
            actor.employee_id is None or actor.employee_id != deal.owner_id
            or not await active_intake_employee(session, actor.employee_id)
        ):
            raise HTTPException(403, "Результат по новой заявке сохраняет ответственный продавец")


async def resolve_contact_scope(session, deal_id, organization_id, revision, *, lock_installation=True):
    selected = select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
        PlatformInstallation.organization_id == organization_id,
        PlatformInstallation.revision == revision,
    )
    if lock_installation:
        selected = selected.with_for_update(read=True)
    if await session.scalar(selected) is None:
        raise HTTPException(409, "Выбранная организация изменилась. Обновите сделку.")
    facts = (await session.execute(
        select(has_book_ownership(organization_id), unclaimed_intake(
            organization_id, await deal_intake_sources(session),
        )).select_from(Deal).where(Deal.id == deal_id),
    )).one_or_none()
    if facts is None:
        raise HTTPException(404, "Сделка не найдена")
    book_bound, unclaimed = facts
    if not book_bound and not unclaimed:
        raise HTTPException(409, "Подтвердите принадлежность сделки выбранной организации")
    return WorkContactScope(organization_id, book_bound)


async def resolve_card_step_scope(session, deal_id, organization_id, revision):
    """Accept a confirmed CRM source before the deal is attached to the book."""
    if await session.scalar(select(PlatformInstallation.id).where(
        PlatformInstallation.id == 1, PlatformInstallation.organization_id == organization_id,
        PlatformInstallation.revision == revision,
    ).with_for_update(read=True)) is None:
        raise HTTPException(409, "Выбранное юрлицо изменилось. Обновите сделку.")
    booked = await session.scalar(select(DealOwnership.organization_id).where(DealOwnership.deal_id == deal_id))
    if booked is not None:
        if booked == organization_id:
            return WorkContactScope(organization_id, True)
    elif await card_intake_organization(session, deal_id) == organization_id:
        return WorkContactScope(organization_id, False)
    raise HTTPException(409, "Подтвердите принадлежность сделки выбранному юрлицу")
