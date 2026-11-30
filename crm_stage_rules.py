"""Versioned observation settings for an organization's CRM funnel."""

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError
from sqlalchemy import select

from modules.sales.crm_config_access import (
    CRMConfigAuthority,
    CRMConfigContextConflict,
    CRMConfigTargetNotFound,
)
from modules.sales.crm_config_templates import CRMCardTemplateVersion, TemplateConflict
from modules.sales.stages import active_board_stages, lock_stage_catalog

MAX_VERSION = 2147483647
ENTITY = "stage_rules"
StageCode = Annotated[str, StringConstraints(min_length=1, max_length=32)]
StageDays = Annotated[int, Field(strict=True, ge=1, le=365)]
MinimumSample = Annotated[int, Field(strict=True, ge=5, le=500)]


class ObservationRules(BaseModel):
    model_config = ConfigDict(extra="forbid")
    minimum_sample: MinimumSample | None = None
    stage_days: dict[StageCode, StageDays] = Field(default_factory=dict, max_length=512)


class RulesVersion(BaseModel):
    version: int
    rules: ObservationRules


class RulesChange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_version: int = Field(strict=True, ge=0, le=MAX_VERSION)
    expected_actor_user_id: int = Field(strict=True, gt=0, le=MAX_VERSION)
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=500)]
    rules: ObservationRules


async def read_rules(session, organization_id: int, funnel: str) -> RulesVersion:
    snapshot = await session.execute(select(
        CRMCardTemplateVersion.version, CRMCardTemplateVersion.template,
    ).where(
        CRMCardTemplateVersion.organization_id == organization_id,
        CRMCardTemplateVersion.entity == ENTITY,
        CRMCardTemplateVersion.funnel == funnel,
    ).order_by(CRMCardTemplateVersion.version.desc()).limit(1))
    current = snapshot.one_or_none()
    if current is None:
        return RulesVersion(version=0, rules=ObservationRules())
    try:
        return RulesVersion(version=current.version, rules=ObservationRules.model_validate(current.template))
    except ValidationError as exc:
        raise CRMConfigContextConflict("Сохранённые правила аналитики требуют сверки") from exc


async def save_rules(session, editor: CRMConfigAuthority, funnel: str, change: RulesChange) -> RulesVersion:
    if editor.actor_user_id != change.expected_actor_user_id:
        raise CRMConfigContextConflict("Изменилась учётная запись. Откройте редактор заново")
    await lock_stage_catalog(session)
    stages = await active_board_stages(session, funnel, organization_id=editor.organization_id)
    if not stages:
        raise CRMConfigTargetNotFound("Воронка не найдена")
    working_stages = {stage["id"] for stage in stages if stage["kind"] == "normal"}
    if change.rules.stage_days.keys() - working_stages:
        raise TemplateConflict("crm_stage_rules", "Задайте сроки только для рабочих этапов выбранной воронки")

    current = await read_rules(session, editor.organization_id, funnel)
    if change.expected_version != current.version:
        raise CRMConfigContextConflict("Правила аналитики изменились. Обновите редактор")
    if change.rules == current.rules:
        return current
    if current.version == MAX_VERSION:
        raise CRMConfigContextConflict("Достигнут предел версий правил аналитики")
    saved = RulesVersion(version=current.version + 1, rules=change.rules)
    session.add(CRMCardTemplateVersion(
        organization_id=editor.organization_id, entity=ENTITY, funnel=funnel, version=saved.version,
        installation_revision=editor.installation_revision, actor_user_id=editor.actor_user_id,
        reason=change.reason, template=change.rules.model_dump(),
    ))
    await session.flush()
    return saved
