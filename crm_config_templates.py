"""Versioned shared templates within one CRM configuration scope."""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints, model_validator
from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    String,
    UniqueConstraint,
    func,
    select,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from modules.sales.crm_config_access import (
    CRMConfigAuthority,
    CRMConfigContextConflict,
    CRMConfigTargetNotFound,
)
from modules.sales.stages import lock_stage_catalog, stage_scope_filter

Entity = Literal["deal", "lead", "company", "contact"]
TemplateKey = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z][a-zA-Z0-9_-]{0,63}$")]
Label = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
StageId = Annotated[int, Field(strict=True, gt=0, le=2147483647)] | TemplateKey
TASK_FIELDS = ("nextTask", "nextStatus", "nextDue", "nextAssignee", "dealOutcome", "nextOperation", "nextReason")


class CRMCardTemplateVersion(Base):
    __tablename__ = "crm_card_template_version"
    __table_args__ = (
        UniqueConstraint("organization_id", "entity", "funnel", "version", name="uq_crm_card_template_scope_version"),
        ForeignKeyConstraint(
            ["organization_id", "entity", "funnel", "restored_from"],
            ["sales.crm_card_template_version." + column for column in ("organization_id", "entity", "funnel", "version")],
            name="fk_crm_card_template_restore_scope",
        ),
        CheckConstraint(
            "(entity IN ('deal', 'board_columns', 'stage_rules') AND funnel <> '') OR "
            "(entity IN ('lead', 'company', 'contact') AND funnel = '')",
            name="crm_card_template_entity_scope",
        ),
        CheckConstraint("version > 0 AND installation_revision > 0", name="crm_card_template_positive_versions"),
        CheckConstraint("restored_from > 0 AND restored_from < version", name="crm_card_template_prior_version"),
        CheckConstraint("length(trim(reason)) >= 3", name="crm_card_template_audit_reason"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    entity: Mapped[str] = mapped_column(String(16))
    funnel: Mapped[str] = mapped_column(String(32))
    version: Mapped[int]
    installation_revision: Mapped[int]
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    reason: Mapped[str] = mapped_column(String(500))
    template: Mapped[dict] = mapped_column(JSON().with_variant(JSONB, "postgresql"))
    restored_from: Mapped[int | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class TemplateBlock(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: TemplateKey
    label: Label
    active: StrictBool = True


class TemplateRule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["optional", "required", "action"] = "optional"
    stages: list[StageId] = Field(default_factory=list, max_length=256)
    action: Literal["invoice", "ship"] | None = None
    condition: Literal["any", "courier", "pickup"] = "any"
    require_task: StrictBool = False

    @model_validator(mode="after")
    def valid_options(self):
        if (self.mode == "action") != (self.action is not None):
            raise ValueError("Выберите действие для правила")
        if self.condition != "any" and self.mode != "action":
            raise ValueError("Способ получения задаётся для правила действия")
        if self.mode == "optional" and (self.stages or self.require_task):
            raise ValueError("Необязательное поле не ограничивает этапы и задачи")
        if len(set(self.stages)) != len(self.stages):
            raise ValueError("Этапы должны быть уникальны")
        return self


class TemplateField(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: TemplateKey
    label: Label
    block: TemplateKey
    type: Literal["text", "number", "date", "datetime-local", "email", "phone", "list", "choice"]
    visible: StrictBool = True
    archived: StrictBool = False
    options: list[Label] = Field(default_factory=list, max_length=128)
    rule: TemplateRule = Field(default_factory=TemplateRule)

    @model_validator(mode="after")
    def valid_options(self):
        if self.options and self.type not in {"list", "choice"}:
            raise ValueError("Варианты задаются для списка")
        if len({item.casefold() for item in self.options}) != len(self.options):
            raise ValueError("Варианты списка должны быть уникальны")
        return self


class CardTemplate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal[1] = 1
    blocks: list[TemplateBlock] = Field(min_length=1, max_length=128)
    fields: list[TemplateField] = Field(min_length=1, max_length=512)


class TemplateStage(BaseModel):
    id: StageId
    title: str
    terminal: bool


class TemplateVersionInfo(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    version: int
    installation_revision: int
    actor_user_id: int
    reason: str
    restored_from: int | None
    created_at: datetime


class PublishedTemplate(TemplateVersionInfo):
    entity: Entity
    funnel: str
    organization_id: int
    template: CardTemplate


class CurrentTemplate(BaseModel):
    current: PublishedTemplate | None
    stages: list[TemplateStage]


class TemplateConflict(ValueError):
    def __init__(self, code: str, message: str, field_id: str | None = None,
                 stage_id: int | str | None = None) -> None:
        self.detail = {"code": code, "fieldId": field_id, "stageId": stage_id, "ruleVersion": None, "message": message}
        super().__init__(message)


class TemplateVersionConflict(CRMConfigContextConflict):
    def __init__(self, version: int):
        self.version = version
        super().__init__("Шаблон изменился. Перечитайте текущую версию")


def _scope(authority: CRMConfigAuthority, entity: Entity, funnel: str):
    if (entity == "deal") != bool(funnel):
        raise TemplateConflict("crm_template_scope", "Укажите воронку только для карточки сделки")
    return select(CRMCardTemplateVersion).where(
        CRMCardTemplateVersion.organization_id == authority.organization_id,
        CRMCardTemplateVersion.entity == entity, CRMCardTemplateVersion.funnel == funnel,
    )


async def _stages(
    session: AsyncSession, entity: Entity, funnel: str, organization_id: int, *, lock: bool = False,
) -> list[TemplateStage]:
    if entity == "lead":
        from modules.leads.leads import OPEN_STATUSES

        labels = {"new": "Новая заявка", "qualified": "Квалифицирована", "routed": "Передана в работу"}
        return [TemplateStage(id=code, title=labels[code], terminal=False) for code in OPEN_STATUSES]
    if entity != "deal":
        return []
    from modules.sales.models import Stage

    query = select(Stage).where(
        Stage.funnel == funnel, Stage.is_active, await stage_scope_filter(session, organization_id),
    ).order_by(Stage.id)
    if lock:
        await lock_stage_catalog(session)
        query = query.with_for_update(read=True, of=Stage)
    found = (await session.scalars(query)).all()
    if lock and not found:
        raise TemplateConflict("crm_template_funnel_unavailable", "В воронке нет настроенных действующих этапов")
    return [TemplateStage(id=row.id, title=row.title, terminal=row.kind in {"won", "lost"})
            for row in sorted(found, key=lambda row: (row.sort_order, row.id))]


async def read_current(session: AsyncSession, authority: CRMConfigAuthority, entity: Entity, funnel: str):
    row = await session.scalar(_scope(authority, entity, funnel).order_by(CRMCardTemplateVersion.version.desc()).limit(1))
    return CurrentTemplate(current=PublishedTemplate.model_validate(row) if row else None,
                           stages=await _stages(session, entity, funnel, authority.organization_id))


async def read_history(
    session: AsyncSession, authority: CRMConfigAuthority, entity: Entity, funnel: str, before: int | None,
):
    query = _scope(authority, entity, funnel)
    if before is not None:
        query = query.where(CRMCardTemplateVersion.version < before)
    metadata = [getattr(CRMCardTemplateVersion, name) for name in TemplateVersionInfo.model_fields]
    rows = (await session.execute(
        query.with_only_columns(*metadata).order_by(CRMCardTemplateVersion.version.desc()).limit(50),
    )).mappings().all()
    return [TemplateVersionInfo.model_validate(row) for row in rows]


async def read_version(session: AsyncSession, authority: CRMConfigAuthority, entity: Entity, funnel: str, version: int):
    row = await session.scalar(_scope(authority, entity, funnel).where(CRMCardTemplateVersion.version == version))
    if row is None:
        raise CRMConfigTargetNotFound("Версия шаблона не найдена")
    return PublishedTemplate.model_validate(row)


def _rules(template: CardTemplate, entity: Entity, stages: list[TemplateStage]) -> None:
    blocks = {block.id: block for block in template.blocks}
    fields = {field.id: field for field in template.fields}
    if len(blocks) != len(template.blocks) or len(fields) != len(template.fields):
        raise TemplateConflict("crm_template_duplicate_id", "Идентификаторы блоков и полей должны быть уникальны")
    if len({field.label.casefold() for field in template.fields}) != len(fields):
        raise TemplateConflict("crm_template_duplicate_name", "Названия полей должны быть уникальны")
    title = fields.get("title")
    if (title is None or title.archived or title.type != "text" or title.block != "header"
            or title.rule != TemplateRule(mode="required")):
        raise TemplateConflict("crm_template_protected_field", "Поле названия обязательно на всех этапах", "title")

    available = {stage.id: stage for stage in stages}
    for field in template.fields:
        if field.block not in blocks:
            raise TemplateConflict("crm_template_unknown_block", "Выберите существующий блок", field.id)
        if field.archived:
            continue
        rule = field.rule
        if rule.mode == "optional":
            continue
        if not field.visible or not blocks[field.block].active:
            raise TemplateConflict("crm_template_hidden_required", "Покажите обязательное поле и его блок", field.id)
        if rule.mode == "action" and entity != "deal":
            raise TemplateConflict("crm_template_action_scope", "Правило действия доступно для сделки", field.id)
        if rule.require_task:
            if field.id != "nextStep" or entity != "deal":
                raise TemplateConflict("crm_template_task_scope", "Задача относится к следующему шагу сделки", field.id)
            for field_id in TASK_FIELDS:
                task_field = fields.get(field_id)
                task_block = blocks.get(task_field.block) if task_field else None
                if (task_field is None or task_field.archived or not task_field.visible
                        or task_block is None or not task_block.active):
                    raise TemplateConflict(
                        "crm_template_task_fields_hidden", "Покажите данные задачи для обязательного шага", field_id,
                    )
        if stages and field.id != "title" and not rule.stages:
            raise TemplateConflict("crm_template_stage_required", "Выберите хотя бы один этап", field.id)
        for stage in rule.stages:
            if stage not in available:
                raise TemplateConflict("crm_template_stage_unavailable", "Выберите действующий этап этой карточки",
                                       field.id, stage)


def _restore_template(previous: CardTemplate, current: CardTemplate) -> CardTemplate:
    block_ids = {block.id for block in previous.blocks}
    field_ids = {field.id for field in previous.fields}
    labels = {field.label.casefold() for field in previous.fields}
    archived = []
    for field in current.fields:
        if field.id in field_ids:
            continue
        label = field.label
        suffix_number = 1
        while label.casefold() in labels:
            suffix = f" · архив {suffix_number}"
            label = field.label[:128 - len(suffix)] + suffix
            suffix_number += 1
        labels.add(label.casefold())
        archived.append(field.model_copy(update={"archived": True, "label": label}))
    return CardTemplate(
        blocks=[*previous.blocks, *(block.model_copy(update={"active": False})
                                    for block in current.blocks if block.id not in block_ids)],
        fields=[*previous.fields, *archived],
    )


def _preserve_fields(current: CardTemplate, replacement: CardTemplate) -> None:
    if {block.id for block in current.blocks} - {block.id for block in replacement.blocks}:
        raise TemplateConflict("crm_template_block_removed", "Скрывайте блок с сохранением его идентификатора")
    by_id = {field.id: field for field in replacement.fields}
    for field in current.fields:
        changed = by_id.get(field.id)
        if changed is None or changed.type != field.type:
            raise TemplateConflict(
                "crm_template_field_removed", "Архивируйте поле с сохранением его ID и типа", field.id,
            )


async def prepare_template_change(
    session: AsyncSession, authority: CRMConfigAuthority, entity: Entity, funnel: str, *,
    expected_version: int, template: CardTemplate | None = None,
    restored_from: int | None = None,
) -> tuple[CRMCardTemplateVersion | None, CardTemplate | None, CardTemplate, list[TemplateStage]]:
    scope = _scope(authority, entity, funnel)
    latest = await session.scalar(scope.order_by(CRMCardTemplateVersion.version.desc()).limit(1))
    version = latest.version if latest else 0
    if version != expected_version:
        raise TemplateVersionConflict(version)
    current = CardTemplate.model_validate(latest.template) if latest else None
    if restored_from is not None:
        previous = await read_version(session, authority, entity, funnel, restored_from)
        if current is None:
            raise CRMConfigTargetNotFound("Версия шаблона не найдена")
        template = _restore_template(previous.template, current)
    assert template is not None

    try:
        if current:
            _preserve_fields(current, template)
        stages = await _stages(session, entity, funnel, authority.organization_id, lock=True)
        _rules(template, entity, stages)
    except TemplateConflict as exc:
        exc.detail["ruleVersion"] = version
        raise
    return latest, current, template, stages


async def apply_version(
    session: AsyncSession, authority: CRMConfigAuthority, entity: Entity, funnel: str, *,
    expected_version: int, reason: str, template: CardTemplate | None = None,
    restored_from: int | None = None, reviewed_actions: bool = False,
) -> PublishedTemplate:
    latest, current, template, _ = await prepare_template_change(
        session, authority, entity, funnel, expected_version=expected_version,
        template=template, restored_from=restored_from,
    )
    version = latest.version if latest else 0
    data = template.model_dump(mode="json")
    if latest and (restored_from == version or (restored_from is None and latest.template == data)):
        return PublishedTemplate.model_validate(latest)
    if entity == "deal":
        from modules.sales.crm_deal_rules import unsupported_action_rule_ids

        unbound = await unsupported_action_rule_ids(session, template)
        try:
            if unbound:
                raise TemplateConflict(
                    "crm_template_rule_not_connected", "Правило ещё не подключено к операции CRM", unbound[0],
                )
            if not reviewed_actions:
                before = {field.id: field for field in current.fields
                          if not field.archived and field.rule.mode == "action"} if current else {}
                after = {field.id: field for field in template.fields
                         if not field.archived and field.rule.mode == "action"}
                changed = next((key for key in dict.fromkeys((*before, *after)) if before.get(key) != after.get(key)), None)
                if changed is not None:
                    raise TemplateConflict(
                        "crm_template_action_review_required", "Проверьте изменение правила действия в редакторе CRM", changed,
                    )
        except TemplateConflict as conflict:
            conflict.detail["ruleVersion"] = version
            raise
    row = CRMCardTemplateVersion(
        organization_id=authority.organization_id, entity=entity, funnel=funnel, version=version + 1,
        installation_revision=authority.installation_revision, actor_user_id=authority.actor_user_id,
        reason=reason, template=data, restored_from=restored_from,
    )
    session.add(row)
    await session.flush()
    return PublishedTemplate.model_validate(row)
