"""Versioned column presentation for one organization and one CRM funnel."""

import re
from datetime import datetime, timezone
from hashlib import sha256
from json import dumps
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError

from core.services.crm_work_intake import deal_intake_sources
from modules.sales.crm_config_access import (
    CRMConfigAuthority,
    CRMConfigContextConflict,
    CRMConfigTargetNotFound,
)
from modules.sales.crm_config_templates import CRMCardTemplateVersion, TemplateConflict
from modules.sales.models import CrmOrganizationStage, Deal, DealStageEvent, Stage
from modules.sales.stages import (
    ORGANIZATION_STAGE_PREFIX,
    canonical_stages,
    lock_stage_catalog,
    organization_stage_schema,
    stage_scope_filter,
)
from modules.sales.work_intake import has_book_ownership, unclaimed_intake

ENTITY = "board_columns"
MAX_VERSION = 2147483647
PositiveId = Annotated[int, Field(strict=True, gt=0, le=MAX_VERSION)]
CatalogToken = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
SYSTEM_STAGES = {(row["funnel"], row["code"]) for row in canonical_stages()}
HEX_COLOR = re.compile(r"#[0-9a-fA-F]{6}")


class ColumnEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stage_id: PositiveId
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
    description: Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)]
    color: Annotated[str, StringConstraints(min_length=1, max_length=16)]


class BoardColumn(ColumnEdit):
    code: str
    protected_order: bool


class ColumnOverride(BaseModel):
    stage_id: PositiveId
    code: str
    title: str | None = None
    description: str | None = None
    color: str | None = None


class StageChangeReceipt(BaseModel):
    request_key: str
    digest: CatalogToken


class ColumnSnapshot(BaseModel):
    catalog_token: CatalogToken
    order: list[PositiveId]
    overrides: list[ColumnOverride]
    base_order: list[PositiveId] | None = None
    stage_change: StageChangeReceipt | None = None


class ColumnVersion(BaseModel):
    organization_id: int
    funnel: str
    version: int
    catalog_token: str
    columns: list[BoardColumn]


class ColumnCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_actor_user_id: PositiveId
    expected_version: int = Field(strict=True, ge=0, le=MAX_VERSION)
    catalog_token: CatalogToken
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=500)]


class ColumnChange(ColumnCommand):
    columns: list[ColumnEdit] = Field(min_length=1, max_length=512)


class StageChange(ColumnCommand):
    request_key: UUID


class StageAddition(StageChange):
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]


async def _latest(session, organization_id: int, funnel: str):
    return await session.scalar(select(CRMCardTemplateVersion).where(
        CRMCardTemplateVersion.organization_id == organization_id,
        CRMCardTemplateVersion.entity == ENTITY,
        CRMCardTemplateVersion.funnel == funnel,
    ).order_by(CRMCardTemplateVersion.version.desc()).limit(1))


async def _base_columns(session, organization_id: int, funnel: str) -> list[BoardColumn]:
    stages = (await session.scalars(select(Stage).where(
        Stage.funnel == funnel, Stage.is_active.is_(True), await stage_scope_filter(session, organization_id),
    ).order_by(Stage.sort_order, Stage.id))).all()
    extras = {row.code for row in stages if (funnel, row.code) not in SYSTEM_STAGES and row.kind == "normal"}
    occupied = set()
    if extras:
        in_book = select(Deal.id).where(or_(
            has_book_ownership(organization_id), unclaimed_intake(organization_id, await deal_intake_sources(session)),
        )).correlate(None)
        occupied.update(await session.scalars(select(Deal.stage).where(
            Deal.id.in_(in_book), Deal.funnel == funnel, Deal.stage.in_(extras),
        ).distinct()))
        event = DealStageEvent
        used = (await session.execute(select(event.from_stage, event.to_stage).where(
            event.deal_id.in_(in_book),
            or_(event.from_stage.in_(extras), event.to_stage.in_(extras)),
        ).distinct())).all()
        occupied.update(code for pair in used for code in pair if code in extras)
    return [BoardColumn(
        stage_id=row.id, code=row.code, title=row.title, description=row.description,
        color=row.color, protected_order=row.code not in extras or row.code in occupied,
    ) for row in stages]


def _catalog_token(columns: list[BoardColumn]) -> str:
    return sha256(dumps([column.model_dump() for column in columns],
                        ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _apply(columns: list[BoardColumn], snapshot: ColumnSnapshot, token: str) -> list[BoardColumn]:
    by_id = {column.stage_id: column for column in columns}
    for change in snapshot.overrides:
        column = by_id.get(change.stage_id)
        if column and column.code == change.code:
            by_id[column.stage_id] = column.model_copy(update=change.model_dump(
                exclude={"stage_id", "code"}, exclude_none=True,
            ))
    same_registry_order = snapshot.base_order == list(by_id)
    if ((snapshot.catalog_token == token or same_registry_order)
            and len(snapshot.order) == len(by_id) and set(snapshot.order) == by_id.keys()):
        return [by_id[stage_id] for stage_id in snapshot.order]
    return list(by_id.values())


def _view(organization_id: int, funnel: str, latest, columns: list[BoardColumn]) -> ColumnVersion:
    token = _catalog_token(columns)
    if latest is not None:
        try:
            snapshot = ColumnSnapshot.model_validate(latest.template)
        except ValidationError as exc:
            raise CRMConfigContextConflict("Текущая версия колонок требует сверки") from exc
        columns = _apply(columns, snapshot, token)
    return ColumnVersion(
        organization_id=organization_id, funnel=funnel, version=latest.version if latest else 0,
        catalog_token=token, columns=columns,
    )


async def read_columns(session, organization_id: int, funnel: str) -> ColumnVersion:
    await lock_stage_catalog(session)
    latest = await _latest(session, organization_id, funnel)
    columns = await _base_columns(session, organization_id, funnel)
    return _view(organization_id, funnel, latest, columns)


async def organization_stage_columns(session, organization_id: int, funnel: str) -> dict[str, BoardColumn]:
    current = await read_columns(session, organization_id, funnel)
    return {row.code: row for row in current.columns if row.code.startswith(ORGANIZATION_STAGE_PREFIX)}


def _groups(order: list[int], protected: set[int]) -> tuple[list[int], dict[int, int]]:
    boundaries: list[int] = []
    groups = {}
    for stage_id in order:
        if stage_id in protected:
            boundaries.append(stage_id)
        else:
            groups[stage_id] = len(boundaries)
    return boundaries, groups


def _require_actor(editor: CRMConfigAuthority, change: ColumnCommand) -> None:
    if editor.actor_user_id != change.expected_actor_user_id:
        raise CRMConfigContextConflict("Изменилась учётная запись. Откройте редактор заново")


def _require_baseline(current: ColumnVersion, change: ColumnCommand) -> None:
    if change.expected_version != current.version or change.catalog_token != current.catalog_token:
        raise CRMConfigContextConflict("Версия колонок или справочник изменились. Обновите редактор")


async def _store_version(
    session, editor: CRMConfigAuthority, funnel: str, version: int, reason: str, snapshot: ColumnSnapshot,
):
    if version == MAX_VERSION:
        raise CRMConfigContextConflict("Достигнут предел версий колонок")
    optional = {"stage_change", "base_order"}
    template = snapshot.model_dump(exclude={key for key in optional if getattr(snapshot, key) is None})
    version_row = CRMCardTemplateVersion(
        organization_id=editor.organization_id, entity=ENTITY, funnel=funnel, version=version + 1,
        installation_revision=editor.installation_revision, actor_user_id=editor.actor_user_id,
        reason=reason, template=template,
    )
    session.add(version_row)
    await session.flush()
    return version_row


async def publish_columns(session, editor: CRMConfigAuthority, funnel: str, change: ColumnChange) -> ColumnVersion:
    _require_actor(editor, change)
    await lock_stage_catalog(session)
    organization_id = editor.organization_id
    base = await _base_columns(session, organization_id, funnel)
    if not base:
        raise CRMConfigTargetNotFound("Воронка не найдена")
    latest = await _latest(session, organization_id, funnel)
    current = _view(organization_id, funnel, latest, base)
    _require_baseline(current, change)

    by_id = {column.stage_id: column for column in base}
    order = [column.stage_id for column in change.columns]
    if len(order) != len(by_id) or set(order) != by_id.keys():
        raise TemplateConflict("crm_stage_columns", "Сохраните все действующие колонки этой воронки ровно по одному разу")
    protected = {column.stage_id for column in base if column.protected_order}
    if _groups(order, protected) != _groups([column.stage_id for column in current.columns], protected):
        raise TemplateConflict("crm_stage_order", "Нельзя менять порядок контрольных колонок и переносить стадии через них")

    overrides = []
    for column in change.columns:
        inherited = by_id[column.stage_id]
        values = column.model_dump(exclude={"stage_id"})
        changed = {field: value for field, value in values.items() if value != getattr(inherited, field)}
        if "color" in changed and HEX_COLOR.fullmatch(column.color) is None:
            raise TemplateConflict("crm_stage_color", "Укажите цвет в виде #RRGGBB", stage_id=inherited.code)
        if changed:
            overrides.append(ColumnOverride(stage_id=column.stage_id, code=inherited.code, **changed))
    previous = ColumnSnapshot.model_validate(latest.template) if latest is not None else None
    snapshot = ColumnSnapshot(
        catalog_token=current.catalog_token, order=order, overrides=overrides,
        base_order=list(by_id) if previous is not None and previous.base_order is not None else None,
    )
    excluded = {"stage_change", "base_order"}
    if previous is None or previous.model_dump(exclude=excluded) != snapshot.model_dump(exclude=excluded):
        latest = await _store_version(session, editor, funnel, current.version, change.reason, snapshot)
    return _view(organization_id, funnel, latest, base)


async def change_stage(
    session, editor: CRMConfigAuthority, funnel: str, change: StageChange, *, retire_id: int | None = None,
) -> ColumnVersion:
    _require_actor(editor, change)
    await lock_stage_catalog(session, editing=True)
    if not await organization_stage_schema(session):
        raise CRMConfigContextConflict("Стадии юрлица недоступны в текущей версии базы")
    organization_id = editor.organization_id
    latest = await _latest(session, organization_id, funnel)
    current = _view(organization_id, funnel, latest, await _base_columns(session, organization_id, funnel))
    request_key = str(change.request_key)
    digest = sha256(dumps(
        {"command": change.model_dump(mode="json"), "retire_id": retire_id},
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode()).hexdigest()
    prior = await session.scalar(select(CRMCardTemplateVersion).where(
        CRMCardTemplateVersion.organization_id == organization_id,
        CRMCardTemplateVersion.entity == ENTITY,
        CRMCardTemplateVersion.funnel == funnel,
        CRMCardTemplateVersion.template["stage_change"]["request_key"].as_string() == request_key,
    ).limit(1))
    if prior is not None:
        if (prior.actor_user_id != editor.actor_user_id or prior.installation_revision != editor.installation_revision
                or prior.template["stage_change"]["digest"] != digest):
            raise CRMConfigContextConflict("Ключ операции уже использован с другими данными")
        return current
    _require_baseline(current, change)
    if not current.columns:
        raise CRMConfigTargetNotFound("Воронка не найдена")

    if retire_id is not None:
        row = await session.scalar(select(CrmOrganizationStage).join(Stage, Stage.code == CrmOrganizationStage.code)
                                   .where(Stage.id == retire_id, Stage.funnel == funnel,
                                          CrmOrganizationStage.organization_id == organization_id,
                                          CrmOrganizationStage.retired_at.is_(None)))
        if row is None:
            raise CRMConfigTargetNotFound("Дополнительная стадия юрлица не найдена")
        row.retired_at = datetime.now(timezone.utc)
        try:
            await session.flush()
        except IntegrityError as exc:
            if "used by a deal, history or a published rule" not in str(exc.orig):
                raise
            raise CRMConfigContextConflict("Стадия используется в сделке, истории переходов или действующем правиле") from exc
    else:
        if not isinstance(change, StageAddition):
            raise TypeError("Stage addition requires its title")
        if len(current.columns) >= 512:
            raise CRMConfigContextConflict("Достигнут предел колонок воронки")
        stage_rows = (await session.execute(select(Stage.kind, Stage.sort_order).where(
            Stage.id.in_([column.stage_id for column in current.columns]),
        ).order_by(Stage.sort_order, Stage.id))).all()
        terminal_order = next((row.sort_order for row in stage_rows if row.kind in {"won", "lost", "cond_lost"}), None)
        positions = [row.sort_order for row in stage_rows if row.kind == "normal"
                     and (terminal_order is None or row.sort_order < terminal_order)]
        if not positions:
            raise CRMConfigContextConflict("В воронке нет рабочего этапа перед завершением")
        code = ORGANIZATION_STAGE_PREFIX + sha256(f"{organization_id}:{funnel}:{request_key}".encode()).hexdigest()[:25]
        stage = Stage(code=code, title=change.title, funnel=funnel, sort_order=max(positions))
        session.add(stage)
        await session.flush()
        session.add(CrmOrganizationStage(code=code, organization_id=organization_id))
        await session.flush()

    base = await _base_columns(session, organization_id, funnel)
    by_id = {column.stage_id: column for column in base}
    order = [column.stage_id for column in current.columns if column.stage_id in by_id]
    if retire_id is None:
        base_order = list(by_id)
        position = base_order.index(stage.id)
        successor_id = base_order[position + 1] if position + 1 < len(base_order) else None
        order.insert(order.index(successor_id) if successor_id is not None else len(order), stage.id)
    saved_overrides = ColumnSnapshot.model_validate(latest.template).overrides if latest else []
    snapshot = ColumnSnapshot(
        catalog_token=_catalog_token(base), order=order, base_order=list(by_id),
        overrides=[row for row in saved_overrides if row.stage_id in by_id],
        stage_change=StageChangeReceipt(request_key=request_key, digest=digest),
    )
    version = await _store_version(session, editor, funnel, current.version, change.reason, snapshot)
    return _view(organization_id, funnel, version, base)
