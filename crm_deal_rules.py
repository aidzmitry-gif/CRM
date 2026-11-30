"""Validate published deal rules and preview a draft against the same rules."""

import re
from datetime import date, datetime, timezone

from fastapi import HTTPException
from pydantic import BaseModel
from sqlalchemy import and_, or_, select, text
from sqlalchemy.orm import load_only

from config.access import is_package_allowed, is_super
from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog, User
from core.services.auth import CurrentUser, has_permission
from core.services.crm_work_intake import deal_intake_sources
from modules.hr.models import Employee
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.crm_config_templates import CardTemplate, CRMCardTemplateVersion, TemplateStage
from modules.sales.current_step import current_step_task_id, step_sources_available
from modules.sales.custom_card_fields import (
    CustomCardField,
    CustomCardUpdate,
    DealCustomCardValues,
    apply_custom_delta,
    custom_values_available,
    direct_card_values_available,
    filled_custom_value,
    supported_custom_field,
    visible_custom_fields,
)
from modules.sales.deal_receiving import DealReceivingMethod, receiving_method_available
from modules.sales.meeting_step import bind_meeting_step, current_meeting_binding
from modules.sales.models import Deal, DealDocument, DealNextStepBinding, DealTask, Stage
from modules.sales.schemas import DealCardRuleProblem, DealCardRulesOut, DealCardStepScope
from modules.sales.stages import stage_scope_filter
from modules.sales.work_intake import (
    card_intake_organization,
    direct_intake,
    has_book_ownership,
    lead_card_organization,
    lead_card_values_available,
    without_book_ownership,
)

NATIVE_FIELDS = {
    "title": "title",
    "amount": "amount",
    "priority": "priority",
    "probability": "probability",
    "owner": "owner_id",
    "closeDate": "expected_close_date",
    "deadline": "ship_deadline",
    "nextStep": "next_step",
    "nextDate": "next_step_at",
}
SUPPORTED_FIELDS = {*NATIVE_FIELDS, "client"}


def _filled(value):
    return bool(value.strip()) if isinstance(value, str) else value is not None


def _calendar_date(value: str) -> bool:
    try:
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            date.fromisoformat(value)
        elif re.fullmatch(r"[0-9]{1,2}\.[0-9]{1,2}\.[0-9]{4}", value):
            datetime.strptime(value, "%d.%m.%Y")
        else:
            return False
    except ValueError:
        return False
    return True


def _utc_naive(value):
    return value.astimezone(timezone.utc).replace(tzinfo=None) if value and value.tzinfo else value


async def _task_context(session, deal, values, meeting, *, lock):
    step = values.get("next_step", deal.next_step)
    due = _utc_naive(values.get("next_step_at", deal.next_step_at))
    unchanged = (step, due) == (deal.next_step, _utc_naive(deal.next_step_at))
    task = meeting
    if task is None and unchanged:
        atomic, scheduled = await step_sources_available(session)
        intake = await deal_intake_sources(session)
        task_id = await session.scalar(select(
            current_step_task_id(atomic, scheduled, intake_enabled=intake),
        ).select_from(Deal).where(Deal.id == deal.id))
        if task_id is not None:
            query = select(DealTask).where(DealTask.id == task_id)
            if lock:
                query = query.with_for_update()
            task = await session.scalar(query.execution_options(populate_existing=True))
    if task is None:
        return None, None
    query = (
        select(User).join(Employee, Employee.id == User.employee_id)
        .where(User.employee_id == task.assignee_id, User.status == "active", Employee.status == "active")
    )
    if lock:
        query = query.with_for_update(read=True, of=(User, Employee))
    assignee = await session.scalar(query.execution_options(populate_existing=True))
    return task, assignee


def _task_problem(core, deal, values, task, assignee, as_of, *, allow_expired=False):
    due = _utc_naive(values.get("next_step_at", deal.next_step_at))
    if task is None or task.deal_id != deal.id or task.status not in {"open", "in_progress"}:
        return "Выберите действующую задачу этой сделки"
    if due is None or _utc_naive(task.due_at) != due:
        return "Укажите дату и время задачи"
    if not allow_expired and due <= _utc_naive(as_of):
        return "Срок задачи прошёл. Назначьте следующий шаг или перенесите срок с причиной"
    if assignee is not None and (get_settings().auth_mode != "oidc" or assignee.keycloak_user_id):
        roles = [assignee.role] if assignee.role else []
        identity = CurrentUser(assignee.username, roles)
        owner_id = values.get("owner_id", deal.owner_id)
        visible = is_super(roles) or assignee.deal_visibility == "all" or (
            assignee.deal_visibility == "own" and assignee.employee_id == owner_id
        )
        if visible and is_package_allowed("sales", roles) and has_permission(core, identity, "sales.deal.read"):
            return None
    return "Назначьте действующего исполнителя с доступом к сделке"


async def renewable_funnel_step_task(session, core, deal, *, lock=False):
    if deal.closed_date or not _filled(deal.next_step):
        return None
    task, assignee = await _task_context(session, deal, {}, None, lock=lock)
    if task is None or task.source_ref is not None:
        return None
    if _task_problem(core, deal, {}, task, assignee, datetime.now(timezone.utc), allow_expired=True):
        return None
    return task


async def renew_funnel_step_deadline(session, core, deal, user, payload):
    task = await renewable_funnel_step_task(session, core, deal, lock=True)
    if task is None or task.id != payload.expected_task_id:
        raise HTTPException(409, "Связанная задача изменилась. Обновите сведения о переводе")
    try:
        due = _utc_naive(payload.next_step_at)
    except OverflowError:
        raise HTTPException(422, "Неверный срок задачи") from None
    now = _utc_naive(datetime.now(timezone.utc))
    if due <= now:
        raise HTTPException(422, "Укажите будущий срок задачи")
    previous_due = task.due_at
    if previous_due > now:
        raise HTTPException(409, "У связанной задачи уже действует срок. Обновите сведения о переводе")

    atomic, meeting = await step_sources_available(session)
    bound_meeting = meeting and await current_meeting_binding(session, deal.id) == task.id
    task.due_at = deal.next_step_at = due
    # Date edits normally clear the exact binding. Restore only the source locked above.
    if bound_meeting:
        await bind_meeting_step(session, deal, task)
    elif atomic:
        await session.flush()
        session.add(DealNextStepBinding(deal_id=deal.id, task_id=task.id))

    from modules.sales.next_step_command import SALES_TASK_EDITED

    deadline = {"before": previous_due.isoformat(), "after": due.isoformat()}
    reason = "Истёк срок задачи при подготовке перевода между воронками"
    session.add_all([
        AuditLog(actor=user.username, action=SALES_TASK_EDITED, entity_ref=f"task:{task.id}", detail={
            "deal_id": deal.id, "changed_fields": ["due_at"], "due_at": deadline, "reason": reason,
            "confirmed_due_at": due.replace(tzinfo=timezone.utc).isoformat(),
        }),
        AuditLog(actor=user.username, action="sales.deal.fields_updated", entity_ref=f"deal:{deal.id}", detail={
            "schema_version": 1, "deal_number": deal.number, "task_id": task.id,
            "organization_id": payload.organization_id, "changes": {"next_step_at": deadline}, "reason": reason,
        }),
    ])
    await session.flush()


def _required_fields(template, stage_id, *, terminal):
    if template is None:
        return ()
    return tuple(
        field for field in template.fields
        if not field.archived and field.rule.mode == "required" and not (terminal and field.rule.require_task)
        and (not field.rule.stages or stage_id in field.rule.stages)
    )


def _needs_task(fields, terminal):
    return not terminal and any(field.rule.require_task for field in fields)


def _rule_problems(fields, deal, values, task_problem, custom_values=None):
    problems = {}
    for field in fields:
        if custom_values is not None and supported_custom_field(field):
            if not filled_custom_value(field, custom_values.get(field.id)):
                problems[field.id] = f"Заполните поле «{field.label}»"
            continue
        if field.id not in SUPPORTED_FIELDS:
            problems[field.id] = f"«{field.label}»: поле ещё не подключено к сделке"
            continue
        if field.id == "client":
            value = deal.crm_client_id or values.get("counterparty_id", deal.counterparty_id)
        else:
            column = NATIVE_FIELDS[field.id]
            value = values.get(column, getattr(deal, column))
        if not _filled(value):
            problems[field.id] = f"Заполните поле «{field.label}»"
        elif field.id in {"deadline", "closeDate"} and not _calendar_date(value.strip()):
            problems[field.id] = f"Укажите корректную дату в поле «{field.label}»"
        elif field.rule.require_task and task_problem:
            problems[field.id] = task_problem
    return problems


async def _published_rules(session, deal_id, funnel, stage_code, *, lock_stage, book_only=False):
    if session.get_bind().dialect.name != "postgresql":
        return None, None
    organization_id = await session.scalar(
        select(DealOwnership.organization_id).where(DealOwnership.deal_id == deal_id),
    )
    if organization_id is None and not book_only:
        organization_id = await card_intake_organization(session, deal_id)
        if organization_id is not None:
            current = select(PlatformInstallation.id).where(
                PlatformInstallation.id == 1, PlatformInstallation.organization_id == organization_id,
            )
            if lock_stage:
                current = current.with_for_update(read=True)
            if await session.scalar(current) is None:
                if lock_stage:
                    raise HTTPException(409, "Откройте юрлицо этой сделки перед сохранением")
                return None, None
    if organization_id is None or not await session.scalar(
        text("SELECT to_regclass('sales.crm_card_template_version') IS NOT NULL"),
    ):
        return None, None
    version = await session.scalar(
        select(CRMCardTemplateVersion).where(
            CRMCardTemplateVersion.organization_id == organization_id,
            CRMCardTemplateVersion.entity == "deal",
            CRMCardTemplateVersion.funnel == funnel,
        ).order_by(CRMCardTemplateVersion.version.desc()).limit(1),
    )
    if version is None:
        return None, None
    query = (
        select(Stage.id, Stage.kind).where(
            Stage.funnel == funnel, Stage.code == stage_code, Stage.is_active.is_(True),
            await stage_scope_filter(session, organization_id),
        )
    )
    if lock_stage:
        query = query.with_for_update(read=True)
    return version, (await session.execute(query)).one_or_none()


async def _published_problems(
    session, core, fields, deal, values, *, terminal, meeting=None, lock, custom_values=None,
):
    problem = None
    if _needs_task(fields, terminal) and _filled(values.get("next_step", deal.next_step)):
        task, assignee = await _task_context(session, deal, values, meeting, lock=lock)
        problem = _task_problem(core, deal, values, task, assignee, datetime.now(timezone.utc))
    return _rule_problems(fields, deal, values, problem, custom_values)


async def read_deal_card_rules(session, core, deal, user, *, target=None) -> DealCardRulesOut | None:
    """Project current or target rules only after the caller scopes the deal."""
    funnel, stage_code = target if target is not None else (deal.funnel, deal.stage)
    version, stage = await _published_rules(session, deal.id, funnel, stage_code, lock_stage=False)
    if version is None:
        return None
    template = CardTemplate.model_validate(version.template)
    fields = _required_fields(template, stage.id, terminal=stage.kind in {"won", "lost"}) if stage else ()
    required = [field.id for field in fields]
    inactive_blocks = {block.id for block in template.blocks if not block.active}
    hidden = [
        field.id for field in template.fields if field.id in SUPPORTED_FIELDS and field.id not in required
        and (not field.visible or field.archived or field.block in inactive_blocks)
    ]
    custom = visible_custom_fields(template)
    stored = None
    values = None
    if custom and await custom_values_available(session):
        stored = await session.get(DealCustomCardValues, (deal.id, funnel))
        values = stored.values if stored else {}
    problems = await _published_problems(
        session, core, fields, deal, {}, terminal=stage.kind in {"won", "lost"}, lock=False, custom_values=values,
    ) if stage else {}
    strict = {field.id for field in fields if _needs_task((field,), stage.kind in {"won", "lost"})}
    can_edit = has_permission(core, user, "sales.deal.write")
    step_scope = None
    if strict and can_edit:
        # CRM writers need the identity of this deal's current installation, not accounting read access.
        revision = await session.scalar(select(PlatformInstallation.revision).where(
            PlatformInstallation.id == 1, PlatformInstallation.organization_id == version.organization_id,
        ))
        if revision is not None:
            step_scope = DealCardStepScope(organization_id=version.organization_id, installation_revision=revision)
    return DealCardRulesOut(
        step_scope=step_scope, owner_missing=deal.owner_id is None,
        custom_revision=stored.revision if stored else 0,
        custom_fields=[CustomCardField(id=key, label=field.label, block=block, type=field.type, value=values.get(key))
                       for key, (field, block) in custom.items()] if values is not None else [],
        version=version.version, stage_available=stage is not None, required=required, hidden=hidden,
        can_edit=can_edit, can_assign_owner=can_edit and is_super(user.roles), requires_task=bool(strict),
        problems=[
            DealCardRuleProblem(field_id=field_id, message=message, task_required=field_id in strict)
            for field_id, message in problems.items()
        ],
    )


async def require_deal_rules(session, core, deal, funnel, stage_code, values, *, meeting=None, expected_version=None,
                             require_task_rule=False, custom_update: CustomCardUpdate | None = None):
    """Called while holding the organization and deal locks, before writes."""
    version, stage = await _published_rules(session, deal.id, funnel, stage_code, lock_stage=True)
    if expected_version is not None and (version.version if version else 0) != expected_version:
        raise HTTPException(409, detail={
            "code": "crm_deal_rule_version_changed", "message": "Правила карточки изменились. Обновите сделку.",
        })
    if version is None:
        return {}, None
    if stage is None:
        raise HTTPException(409, detail={
            "code": "crm_deal_rule_stage_unavailable", "fieldId": None, "stageId": None, "ruleVersion": version.version,
            "message": "Обновите сделку: текущий этап отсутствует в справочнике воронки",
        })
    template = CardTemplate.model_validate(version.template)
    fields = _required_fields(template, stage.id, terminal=stage.kind in {"won", "lost"})
    if require_task_rule and not _needs_task(fields, stage.kind in {"won", "lost"}):
        raise HTTPException(409, "Этап больше не требует связанной задачи. Обновите карточку")
    changes, custom_values, stored = {}, None, None
    if custom_update is not None or any(supported_custom_field(field) for field in fields):
        if await custom_values_available(session):
            stored = await session.get(DealCustomCardValues, (deal.id, funnel), populate_existing=True)
            custom_values = stored.values if stored else {}
        if custom_update is not None:
            if custom_values is None:
                raise HTTPException(409, "Хранилище пользовательских полей пока недоступно")
            custom_values, changes = apply_custom_delta(template, stored, custom_update, version.version, stage.id)
    problems = await _published_problems(
        session, core, fields, deal, values, terminal=stage.kind in {"won", "lost"},
        meeting=meeting, lock=True, custom_values=custom_values,
    )
    if problems:
        first_field = next(iter(problems))
        first_requires_task = any(field.id == first_field and field.rule.require_task for field in fields)
        raise HTTPException(422, detail={
            "code": "crm_deal_rule_fields_required", "fieldId": first_field,
            **({"taskRequired": True} if first_requires_task else {}),
            "stageId": stage.id, "ruleVersion": version.version,
            "message": ". ".join(problems.values()),
            "fields": [{"fieldId": field_id, "message": message} for field_id, message in problems.items()],
        })
    if custom_update is None:
        return {}, None
    if changes:
        if stored is None:
            stored = DealCustomCardValues(deal_id=deal.id, funnel=funnel, revision=1, values=custom_values)
            session.add(stored)
        else:
            stored.revision += 1
            stored.values = custom_values
    return changes, CustomCardUpdate(
        revision=stored.revision if stored else 0,
        values={key: custom_values.get(key) for key in custom_update.values},
    )


async def require_invoice_deal_rules(session, core, deal):
    """Check the current CRM action rules inside the invoice transaction."""
    await _require_action_deal_rules(session, core, deal, action="invoice")


async def require_shipment_deal_rules(session, core, organization_id, source):
    """Validate the deal of the exact locked invoice before a new stock issue."""
    if session.get_bind().dialect.name != "postgresql":
        return
    if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
        raise HTTPException(409, "Для выдачи требуется актуальная транзакция READ COMMITTED")
    deal = await session.scalar(
        select(Deal).join(DealOwnership, DealOwnership.deal_id == Deal.id)
        .join(DealDocument, DealDocument.deal_id == Deal.id)
        .where(
            DealOwnership.organization_id == organization_id, DealDocument.id == source["document_id"],
            DealDocument.kind == "invoice", DealDocument.version == source["version"],
            DealDocument.content_sha256 == source["content_sha256"],
        ).execution_options(populate_existing=True)
    )
    if deal is None or source.get("organization_id") != organization_id or source.get("deal_id") != deal.id:
        raise HTTPException(409, "Счёт не соответствует сделке и организации выдачи")
    await _require_action_deal_rules(session, core, deal, action="ship")


async def _require_action_deal_rules(session, core, deal, *, action):
    version, stage = await _published_rules(session, deal.id, deal.funnel, deal.stage, lock_stage=True, book_only=True)
    if version is None:
        return
    template = CardTemplate.model_validate(version.template)
    rules = tuple(
        field for field in template.fields
        if not field.archived and field.rule.mode == "action" and field.rule.action == action
    )
    if not rules:
        return
    if stage is None:
        raise HTTPException(409, "Обновите сделку: текущий этап отсутствует в справочнике воронки")
    fields = tuple(field for field in rules if not field.rule.stages or stage.id in field.rule.stages)
    invoice = action == "invoice"
    code = "invoice_deal_fields_required" if invoice else "shipment_deal_fields_required"
    operation = "счёта" if invoice else "выдачи товара"
    if any(field.rule.condition != "any" for field in fields):
        if not await receiving_method_available(session):
            raise HTTPException(409, f"Условия доставки или самовывоза для {operation} пока не подключены")
        receiving = await session.get(DealReceivingMethod, deal.id, populate_existing=True)
        if receiving is None or receiving.method is None:
            raise HTTPException(422, detail={
                "code": code,
                "message": f"Для {operation} требуется подтверждённый способ получения. "
                           "Выберите его в блоке «Доставка» карточки сделки.",
            })
        fields = tuple(field for field in fields if field.rule.condition in {"any", receiving.method})
    values = None
    if any(supported_custom_field(field) for field in fields) and await custom_values_available(session):
        stored = await session.get(DealCustomCardValues, (deal.id, deal.funnel), populate_existing=True)
        values = stored.values if stored else {}
    terminal = stage.kind in {"won", "lost"}
    if core is None and _needs_task(fields, terminal):
        raise HTTPException(409, f"Не удалось проверить задачу сделки для {operation}")
    problems = await _published_problems(
        session, core, fields, deal, {}, terminal=terminal, lock=True, custom_values=values,
    )
    if problems:
        raise HTTPException(422, detail={
            "code": code,
            "message": ". ".join(problems.values()) + ". Исправьте данные в карточке сделки и "
                       + ("снова откройте счёт." if invoice else "повторите выдачу товара."),
        })


class RuleImpact(BaseModel):
    evaluated: int = 0
    blocked_before: int = 0
    blocked_after: int = 0
    newly_blocked: int = 0
    newly_unblocked: int = 0
    deals_with_new_problems: int = 0

    def count(self, before, after):
        self.evaluated += 1
        self.blocked_before += bool(before)
        self.blocked_after += bool(after)
        self.newly_blocked += bool(after and not before)
        self.newly_unblocked += bool(before and not after)
        self.deals_with_new_problems += bool(after.keys() - before.keys())


class StageRuleImpact(RuleImpact):
    stage: TemplateStage


class DealRulePreview(RuleImpact):
    organization_id: int
    funnel: str
    rule_version: int
    as_of: datetime
    missing_stage_deals: int = 0
    stages: list[StageRuleImpact]
    action_field_ids: list[str]
    unsupported_field_ids: list[str]


async def unsupported_action_rule_ids(session, template):
    fields = [field for field in template.fields if not field.archived and field.rule.mode == "action"]
    with_custom = any(supported_custom_field(field) for field in fields) and await custom_values_available(session)
    with_receiving = any(field.rule.condition != "any" for field in fields) and await receiving_method_available(session)
    return [
        field.id for field in fields
        if (field.rule.condition != "any" and not with_receiving)
        or (field.id not in SUPPORTED_FIELDS and not (with_custom and supported_custom_field(field)))
    ]


async def preview_deal_rules(session, core, organization_id, funnel, version, current, draft, stages):
    by_stage = {stage.id: StageRuleImpact(stage=stage) for stage in stages}
    required_before = {stage.id: _required_fields(current, stage.id, terminal=stage.terminal) for stage in stages}
    required_after = {stage.id: _required_fields(draft, stage.id, terminal=stage.terminal) for stage in stages}
    strict_stages = {
        stage.id for stage in stages
        if _needs_task(required_before[stage.id] + required_after[stage.id], stage.terminal)
    }
    custom_required = any(supported_custom_field(field) for fields in (*required_before.values(), *required_after.values())
                          for field in fields)
    with_custom = custom_required and await custom_values_available(session)
    report = DealRulePreview(
        organization_id=organization_id, funnel=funnel, rule_version=version, as_of=datetime.now(timezone.utc),
        stages=list(by_stage.values()),
        action_field_ids=[field.id for field in draft.fields if not field.archived and field.rule.mode == "action"],
        unsupported_field_ids=[
            field.id for field in draft.fields
            if not field.archived and field.rule.mode == "required" and field.id not in SUPPORTED_FIELDS
            and not (with_custom and supported_custom_field(field))
        ] + await unsupported_action_rule_ids(session, draft),
    )
    organization_scope = has_book_ownership(organization_id)
    if await direct_card_values_available(session):
        organization_scope = or_(
            organization_scope, and_(without_book_ownership(), direct_intake(organization_id)),
        )
    if await lead_card_values_available(session):
        organization_scope = or_(organization_scope, and_(
            without_book_ownership(), lead_card_organization(Deal.id) == organization_id,
        ))
    matches = (
        select(Deal, Stage.id).select_from(Deal)
        .outerjoin(Stage, and_(
            Stage.funnel == Deal.funnel, Stage.code == Deal.stage, Stage.is_active.is_(True),
            await stage_scope_filter(session, organization_id),
        ))
        .where(organization_scope, Deal.funnel == funnel)
        .options(load_only(Deal.id, Deal.crm_client_id, Deal.counterparty_id, *(
            getattr(Deal, column) for column in NATIVE_FIELDS.values()
        ), raiseload=True))
    )
    if with_custom:
        matches = matches.add_columns(DealCustomCardValues.values).outerjoin(
            DealCustomCardValues, and_(DealCustomCardValues.deal_id == Deal.id, DealCustomCardValues.funnel == Deal.funnel),
        )
    if strict_stages:
        atomic, scheduled = await step_sources_available(session)
        intake = await deal_intake_sources(session)
        matches = (
            matches.add_columns(DealTask, User)
            .outerjoin(DealTask, and_(Stage.id.in_(strict_stages), DealTask.id == current_step_task_id(
                atomic, scheduled, intake_enabled=intake,
            )))
            .outerjoin(Employee, and_(Employee.id == DealTask.assignee_id, Employee.status == "active"))
            .outerjoin(User, and_(User.employee_id == Employee.id, User.status == "active"))
            .options(
                load_only(DealTask.id, DealTask.deal_id, DealTask.status, DealTask.due_at, raiseload=True),
                load_only(User.id, User.username, User.employee_id, User.role, User.deal_visibility,
                          User.keycloak_user_id, raiseload=True),
            )
        )
    rows = await session.stream(matches.execution_options(yield_per=256))
    try:
        async for deal, stage_id, *context in rows:
            if stage_id not in by_stage:
                report.missing_stage_deals += 1
                continue
            custom_values = (context.pop(0) or {}) if with_custom else None
            problem = _task_problem(core, deal, {}, *context, report.as_of) if stage_id in strict_stages else None
            before = _rule_problems(required_before[stage_id], deal, {}, problem, custom_values)
            after = _rule_problems(required_after[stage_id], deal, {}, problem, custom_values)
            by_stage[stage_id].count(before, after)
            report.count(before, after)
    finally:
        await rows.close()
    return report
