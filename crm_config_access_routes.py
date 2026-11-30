"""Organization-scoped access to the shared CRM card editor."""

from collections.abc import AsyncIterator
from hashlib import sha256
from hmac import compare_digest
from json import dumps
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from config.settings import get_settings
from core.db.errors import TRANSACTION_RETRY_DETAIL, is_retryable_transaction_error
from core.domain.installation import PlatformInstallation
from core.runtime.core import Core
from core.runtime.deps import get_core, get_session
from core.services.auth import CurrentUser, get_current_user
from modules.accounting.models import Organization
from modules.sales import crm_config_templates as templates
from modules.sales import crm_board_columns, crm_stage_rules
from modules.sales.crm_config_access import (
    CRMConfigAccessError,
    CRMConfigAppointment,
    CRMConfigAuthority,
    CRMConfigContextConflict,
    CRMConfigTargetNotFound,
    authorize_crm_config,
    manage_crm_config_appointment,
)
from modules.sales.crm_deal_rules import DealRulePreview, preview_deal_rules
from modules.sales.models import Stage
from modules.sales.stages import FUNNELS, lock_stage_catalog

router = APIRouter(tags=["Настройки CRM"])
organization_router = APIRouter(prefix="/organizations/{org_id}/crm-config")

Identifier = Annotated[int, Path(gt=0, le=2147483647)]
InstallationRevision = Annotated[int, Query(gt=0, le=2147483647)]
Funnel = Annotated[str, Query(max_length=32)]
PublishReason = Annotated[str, StringConstraints(strip_whitespace=True, min_length=3, max_length=500)]


class AppointmentChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    installation_revision: int = Field(strict=True, gt=0, le=2147483647)
    expected_revision: int = Field(strict=True, ge=0, le=2147483647)
    appointed: StrictBool


class TemplateDraft(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(strict=True, ge=0, le=2147483647)
    template: templates.CardTemplate
    expected_actor_user_id: Annotated[int, Field(strict=True, gt=0, le=2147483647)] | None = None


class TemplateChange(TemplateDraft):
    reason: PublishReason


class ReviewedTemplateChange(TemplateChange):
    preview_signature: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
    expected_actor_user_id: int = Field(strict=True, gt=0, le=2147483647)


class RestoreDraft(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(strict=True, gt=0, le=2147483647)
    restored_from: int = Field(strict=True, gt=0, le=2147483647)
    expected_actor_user_id: int = Field(strict=True, gt=0, le=2147483647)


class ReviewedRestore(RestoreDraft):
    reason: PublishReason
    preview_signature: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


class ReviewedPreview(DealRulePreview):
    preview_signature: str


class ReviewedRestorePreview(ReviewedPreview):
    restored_from: int
    candidate: templates.CardTemplate


class ConfiguredFunnel(BaseModel):
    code: str
    title: str


class EditorContext(BaseModel):
    authority: CRMConfigAuthority
    organization_name: str
    funnels: list[ConfiguredFunnel]


class TemplateRestore(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(strict=True, gt=0, le=2147483647)
    restored_from: int = Field(strict=True, gt=0, le=2147483647)
    reason: PublishReason


async def _config_transaction(session: AsyncSession = Depends(get_session)) -> AsyncIterator[AsyncSession]:
    try:
        async with session.begin():
            yield session
    except CRMConfigAccessError as exc:
        raise HTTPException(403, str(exc)) from exc
    except CRMConfigTargetNotFound as exc:
        raise HTTPException(404, str(exc)) from exc
    except CRMConfigContextConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except templates.TemplateConflict as exc:
        raise HTTPException(422, exc.detail) from exc
    except Exception as exc:
        if is_retryable_transaction_error(exc):
            raise HTTPException(409, {
                **TRANSACTION_RETRY_DETAIL,
                "message": "Операция отменена. Перечитайте текущую версию перед повтором",
            }) from exc
        raise


Transaction = Annotated[AsyncSession, Depends(_config_transaction, scope="function")]
Principal = Annotated[CurrentUser, Depends(get_current_user)]


async def _editor(
    org_id: Identifier, installation_revision: InstallationRevision, response: Response,
    session: Transaction, user: Principal,
) -> CRMConfigAuthority:
    response.headers["Cache-Control"] = "private, no-store"
    return await authorize_crm_config(session, org_id, installation_revision, user, auth_mode=get_settings().auth_mode)


Editor = Annotated[CRMConfigAuthority, Depends(_editor)]
ColumnFunnel = Annotated[str, Path(min_length=1, max_length=32)]


@organization_router.get("/stage-observation-rules/{funnel}")
async def read_stage_observation_rules(
    funnel: ColumnFunnel, session: Transaction, editor: Editor,
) -> crm_stage_rules.RulesVersion:
    return await crm_stage_rules.read_rules(session, editor.organization_id, funnel)


@organization_router.put("/stage-observation-rules/{funnel}")
async def save_stage_observation_rules(
    funnel: ColumnFunnel, change: crm_stage_rules.RulesChange, session: Transaction, editor: Editor,
) -> crm_stage_rules.RulesVersion:
    return await crm_stage_rules.save_rules(session, editor, funnel, change)


@organization_router.get("/board-columns/{funnel}")
async def read_board_columns(funnel: ColumnFunnel, session: Transaction, editor: Editor) -> crm_board_columns.ColumnVersion:
    return await crm_board_columns.read_columns(session, editor.organization_id, funnel)


@organization_router.put("/board-columns/{funnel}")
async def publish_board_columns(funnel: ColumnFunnel, change: crm_board_columns.ColumnChange,
                                session: Transaction, editor: Editor) -> crm_board_columns.ColumnVersion:
    return await crm_board_columns.publish_columns(session, editor, funnel, change)


@organization_router.post("/board-columns/{funnel}/stages")
async def add_board_stage(funnel: ColumnFunnel, change: crm_board_columns.StageAddition,
                          session: Transaction, editor: Editor) -> crm_board_columns.ColumnVersion:
    return await crm_board_columns.change_stage(session, editor, funnel, change)


@organization_router.post("/board-columns/{funnel}/stages/{stage_id}/retire")
async def retire_board_stage(funnel: ColumnFunnel, stage_id: Identifier, change: crm_board_columns.StageChange,
                             session: Transaction, editor: Editor) -> crm_board_columns.ColumnVersion:
    return await crm_board_columns.change_stage(session, editor, funnel, change, retire_id=stage_id)


@router.get("/crm-config/context")
async def read_editor_context(response: Response, session: Transaction, user: Principal) -> EditorContext:
    response.headers["Cache-Control"] = "private, no-store"
    installation = await session.get(PlatformInstallation, 1)
    if installation is None:
        raise CRMConfigContextConflict("Сначала выберите юрлицо установки")
    authority = await authorize_crm_config(
        session, installation.organization_id, installation.revision, user, auth_mode=get_settings().auth_mode,
    )
    name = await session.scalar(select(Organization.name).where(Organization.id == authority.organization_id))
    codes = set(await session.scalars(select(Stage.funnel).where(Stage.is_active.is_(True)).distinct()))
    labels = {funnel["code"]: funnel["title"] for funnel in FUNNELS}
    ordered = [code for code in labels if code in codes] + sorted(codes - labels.keys())
    return EditorContext(authority=authority, organization_name=name,
                         funnels=[ConfiguredFunnel(code=code, title=labels.get(code, code)) for code in ordered])


@organization_router.get("/authority")
async def read_editor_authority(
    editor: Editor,
) -> CRMConfigAuthority:
    return editor


@organization_router.get("/specialists/{user_id}")
async def read_specialist_appointment(
    org_id: Identifier, user_id: Identifier, installation_revision: InstallationRevision,
    response: Response, session: Transaction, user: Principal,
) -> CRMConfigAppointment:
    response.headers["Cache-Control"] = "private, no-store"
    return await manage_crm_config_appointment(
        session, org_id, installation_revision, user, user_id, auth_mode=get_settings().auth_mode,
    )


@organization_router.put("/specialists/{user_id}")
async def update_specialist_appointment(
    org_id: Identifier, user_id: Identifier, change: AppointmentChange,
    response: Response, session: Transaction, user: Principal,
) -> CRMConfigAppointment:
    response.headers["Cache-Control"] = "private, no-store"
    return await manage_crm_config_appointment(
        session, org_id, change.installation_revision, user, user_id,
        auth_mode=get_settings().auth_mode, expected_revision=change.expected_revision, appointed=change.appointed,
    )


@organization_router.get("/templates/{entity}")
async def read_current_template(
    entity: templates.Entity, session: Transaction, editor: Editor, funnel: Funnel = "",
) -> templates.CurrentTemplate:
    return await templates.read_current(session, editor, entity, funnel)


@organization_router.get("/templates/{entity}/versions")
async def read_template_history(
    entity: templates.Entity, session: Transaction, editor: Editor, funnel: Funnel = "",
    before: Annotated[int | None, Query(gt=0, le=2147483647)] = None,
) -> list[templates.TemplateVersionInfo]:
    return await templates.read_history(session, editor, entity, funnel, before)


@organization_router.get("/templates/{entity}/versions/{version}")
async def read_template_version(
    entity: templates.Entity, version: Identifier, session: Transaction, editor: Editor, funnel: Funnel = "",
) -> templates.PublishedTemplate:
    return await templates.read_version(session, editor, entity, funnel, version)


def _check_expected_editor(draft: TemplateDraft | RestoreDraft, editor: CRMConfigAuthority) -> None:
    if draft.expected_actor_user_id is not None and draft.expected_actor_user_id != editor.actor_user_id:
        raise HTTPException(409, "Изменилась учётная запись. Откройте редактор заново")


async def _review_deal_template(draft, session, editor, core, funnel) -> ReviewedPreview:
    _check_expected_editor(draft, editor)
    source = draft.restored_from if isinstance(draft, RestoreDraft) else None
    if source is not None and source >= draft.expected_version:
        raise HTTPException(422, "Выберите предыдущую версию шаблона")
    # Keep new or reactivated stages from appearing between validation and the aggregate read.
    await lock_stage_catalog(session)
    try:
        latest, current, candidate, stages = await templates.prepare_template_change(
            session, editor, "deal", funnel, expected_version=draft.expected_version,
            template=draft.template if isinstance(draft, TemplateDraft) else None, restored_from=source,
        )
    except templates.TemplateVersionConflict as exc:
        raise HTTPException(409, detail={
            "code": "crm_template_version_conflict", "fieldId": None, "stageId": None,
            "ruleVersion": exc.version, "message": str(exc),
        }) from exc
    report = await preview_deal_rules(
        session, core, editor.organization_id, funnel, latest.version if latest else 0, current, candidate, stages,
    )
    fingerprint = {
        "editor": editor.actor_user_id,
        "authority": editor.authority,
        "grant_revision": editor.grant_revision,
        "installation_revision": editor.installation_revision,
        "template": candidate.model_dump(mode="json"),
        "report": report.model_dump(mode="json", exclude={"as_of"}),
    }
    if source is not None:
        fingerprint["restored_from"] = source
    signature = sha256(dumps(fingerprint, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    if source is not None:
        return ReviewedRestorePreview(
            **report.model_dump(), preview_signature=signature, restored_from=source, candidate=candidate,
        )
    return ReviewedPreview(**report.model_dump(), preview_signature=signature)


@organization_router.post("/templates/deal/preview")
async def preview_deal_template(
    draft: TemplateDraft | RestoreDraft, session: Transaction, editor: Editor,
    core: Annotated[Core, Depends(get_core)], funnel: Funnel,
) -> ReviewedRestorePreview | ReviewedPreview:
    return await _review_deal_template(draft, session, editor, core, funnel)


@organization_router.put("/templates/deal/reviewed")
async def apply_reviewed_deal_template(
    change: ReviewedTemplateChange | ReviewedRestore, session: Transaction, editor: Editor,
    core: Annotated[Core, Depends(get_core)], funnel: Funnel,
) -> templates.PublishedTemplate:
    report = await _review_deal_template(change, session, editor, core, funnel)
    if not compare_digest(change.preview_signature, report.preview_signature):
        raise HTTPException(409, detail={
            "code": "crm_template_preview_changed", "fieldId": None, "stageId": None,
            "ruleVersion": report.rule_version,
            "message": "Правила или охват изменились. Запустите предпросмотр ещё раз",
        })
    unbound = report.unsupported_field_ids
    if unbound:
        raise HTTPException(422, detail={
            "code": "crm_template_rule_not_connected", "fieldId": unbound[0], "stageId": None,
            "ruleVersion": report.rule_version, "message": "Правило ещё не подключено к операции CRM",
        })
    return await templates.apply_version(
        session, editor, "deal", funnel, expected_version=change.expected_version,
        reason=change.reason,
        template=change.template if isinstance(change, ReviewedTemplateChange) else None,
        restored_from=change.restored_from if isinstance(change, ReviewedRestore) else None,
        reviewed_actions=True,
    )


@organization_router.put("/templates/{entity}")
async def apply_template(
    entity: templates.Entity, change: TemplateChange, session: Transaction, editor: Editor, funnel: Funnel = "",
) -> templates.PublishedTemplate:
    _check_expected_editor(change, editor)
    return await templates.apply_version(
        session, editor, entity, funnel, expected_version=change.expected_version,
        reason=change.reason, template=change.template,
    )


@organization_router.post("/templates/{entity}/restore")
async def restore_template(
    entity: templates.Entity, change: TemplateRestore, session: Transaction, editor: Editor, funnel: Funnel = "",
) -> templates.PublishedTemplate:
    return await templates.apply_version(
        session, editor, entity, funnel, expected_version=change.expected_version,
        reason=change.reason, restored_from=change.restored_from,
    )


router.include_router(organization_router)
