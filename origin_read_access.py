"""Read authorization for persisted deal-item origin snapshots."""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException
from fastapi.routing import APIRoute
from sqlalchemy import select, tuple_
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.exceptions import HTTPException as StarletteHTTPException

from config.settings import get_settings
from core.services.auth import has_permission
from modules.accounting.gateway import AccountingService
from modules.accounting.service import AccountingError
from modules.hr.models import Employee
from modules.sales.access import get_deal_access_for_user
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.models import Deal
from modules.wms.models import WarehouseDirectory, WarehouseEmployeeAccess


@dataclass(frozen=True)
class WarehouseNameLockPlan:
    names: tuple[str, ...]
    directory: tuple[tuple[int, int, str], ...]


async def _directory_name_facts(session, pairs, *, lock=False, write=False):
    if not pairs:
        return ()
    statement = select(WarehouseDirectory.organization_id, WarehouseDirectory.id,
                       WarehouseDirectory.name).where(
        tuple_(WarehouseDirectory.organization_id, WarehouseDirectory.id).in_(sorted(pairs)),
    ).order_by(WarehouseDirectory.organization_id, WarehouseDirectory.id)
    if lock:
        # A rename outside the name-lock protocol must not make this transaction
        # wait for a previously unknown name while it already owns a global SKU.
        statement = statement.with_for_update(read=not write, nowait=True, of=WarehouseDirectory)
    try:
        rows = (await session.execute(statement.execution_options(populate_existing=True))).all()
    except DBAPIError as exc:
        code = getattr(exc.orig, "sqlstate", None) or getattr(exc.orig, "pgcode", None)
        if code == "55P03":
            await session.rollback()
            raise HTTPException(409, "Справочник складов изменяется; повторите сверку") from exc
        raise
    facts = tuple((row[0], row[1], row[2]) for row in rows)
    if {(org, warehouse) for org, warehouse, _name in facts} != set(pairs):
        raise HTTPException(409, "Идентичность сохранённого склада требует сверки")
    return facts


async def capture_warehouse_name_plan(session, names=(), warehouse_pairs=()):
    """Capture all historical/payload names plus current Directory aliases, without locks."""
    pairs = set(warehouse_pairs)
    if any(type(org) is not int or org <= 0 or type(warehouse) is not int or warehouse <= 0
           for org, warehouse in pairs):
        raise HTTPException(409, "Идентичность складов требует сверки")
    with session.no_autoflush:
        directory = await _directory_name_facts(session, pairs)
    complete = set(names) | {name for _org, _warehouse, name in directory}
    if any(not isinstance(name, str) or len(name) > 128 for name in complete):
        raise HTTPException(409, "Точные имена складов требуют сверки")
    return WarehouseNameLockPlan(tuple(sorted(complete)), directory)


async def verify_warehouse_name_plan(session, plan: WarehouseNameLockPlan, *, lock=False, write=False):
    pairs = {(org, warehouse) for org, warehouse, _name in plan.directory}
    with session.no_autoflush:
        actual = await _directory_name_facts(session, pairs, lock=lock, write=write)
    if actual != plan.directory:
        raise HTTPException(409, "Идентичность складов изменилась; повторите сверку")


async def lock_warehouse_name_plan(session, plan: WarehouseNameLockPlan):
    from modules.wms.origin_tracking import lock_warehouse_names

    if plan.names:
        await lock_warehouse_names(session, plan.names)
    await verify_warehouse_name_plan(session, plan)


def require_warehouse_names(plan: WarehouseNameLockPlan, names):
    if not set(names).issubset(plan.names):
        raise HTTPException(409, "Появился новый склад; повторите сверку до блокировки SKU")


def _require_clean_active_read(session: AsyncSession) -> None:
    transaction = session.sync_session.get_transaction()
    nested = session.sync_session.get_nested_transaction()
    if (
        not session.is_active
        or not session.in_transaction()
        or transaction is None
        or not transaction.is_active
        or (nested is not None and not nested.is_active)
        or session.new
        or session.dirty
        or session.deleted
    ):
        raise HTTPException(409, "Исторические данные требуют повторной сверки")


def _ordered_ids(values: Iterable[int], *, label: str) -> tuple[int, ...]:
    supplied = tuple(values)
    if any(type(value) is not int or value <= 0 for value in supplied):
        raise HTTPException(409, f"{label} требуют повторной сверки")
    return tuple(sorted(set(supplied)))


async def authorize_origin_read_context(
    session: AsyncSession,
    core,
    claimed_user,
    organization_ids: Sequence[int],
    deal_ids: Sequence[int],
) -> tuple[Any, int, Any, dict[int, Deal]]:
    """Lock historical org/deal scopes, then resolve current persisted Sales identity."""
    _require_clean_active_read(session)
    organizations = _ordered_ids(organization_ids, label="Организации источника")
    deals = _ordered_ids(deal_ids, label="Сделки")
    if not organizations or not deals:
        raise HTTPException(409, "Исторические данные требуют повторной сверки")

    # Keep all organization locks ahead of every Deal, User, and Employee lock.
    accounting = AccountingService()
    with session.no_autoflush:
        for organization_id in organizations:
            try:
                await accounting.source_member(session, organization_id, claimed_user)
            except HTTPException as exc:
                if exc.status_code in {401, 403, 404}:
                    raise HTTPException(403, "Нет доступа к историческому источнику") from exc
                raise
            except AccountingError as exc:
                raise HTTPException(403, "Нет доступа к историческому источнику") from exc

        locked_rows = (await session.scalars(
            select(Deal)
            .where(Deal.id.in_(deals))
            .order_by(Deal.id)
            .with_for_update(read=True, of=Deal)
            .execution_options(populate_existing=True)
        )).all()
        locked_deals = {row.id: row for row in locked_rows}
        if set(locked_deals) != set(deals):
            raise HTTPException(404, "Сделка не найдена")

        auth_mode = get_settings().auth_mode
        if auth_mode not in {"dev", "oidc"}:
            raise HTTPException(403, "Доступ к историческому источнику запрещён")
        try:
            persisted_user, effective_user = await _current_sales_identity(
                session, claimed_user, auth_mode=auth_mode, user_lock="share",
            )
        except CatalogPriceAuthorizationError as exc:
            raise HTTPException(403, "Доступ к историческому источнику запрещён") from exc
        if not has_permission(core, effective_user, "sales.deal.read"):
            raise HTTPException(403, "Доступ к историческому источнику запрещён")

        if type(persisted_user.employee_id) is not int or persisted_user.employee_id <= 0:
            raise HTTPException(403, "Доступ к историческому источнику запрещён")
        employee = await session.scalar(
            select(Employee)
            .where(Employee.id == persisted_user.employee_id)
            .with_for_update(read=True, of=Employee)
            .execution_options(populate_existing=True)
        )
        if employee is None or employee.status != "active":
            raise HTTPException(403, "Доступ к историческому источнику запрещён")

        access = await get_deal_access_for_user(session, effective_user)
        if access.own_only and any(
            deal.owner_id != access.employee_id for deal in locked_deals.values()
        ):
            raise HTTPException(404, "Сделка не найдена")

    return effective_user, employee.id, access, locked_deals


async def authorize_origin_read_warehouses(
    session: AsyncSession,
    employee_id: int,
    warehouse_pairs: Sequence[tuple[int, int]],
) -> None:
    """Share-lock exact historical directory/grant rows without live-stock checks."""
    _require_clean_active_read(session)
    supplied_pairs = tuple(warehouse_pairs)
    if (
        type(employee_id) is not int
        or employee_id <= 0
        or any(
            not isinstance(pair, tuple)
            or len(pair) != 2
            or type(pair[0]) is not int
            or pair[0] <= 0
            or type(pair[1]) is not int
            or pair[1] <= 0
            for pair in supplied_pairs
        )
    ):
        raise HTTPException(409, "Сохранённые партии требуют повторной сверки")
    pairs = tuple(sorted(set(supplied_pairs)))
    if not pairs:
        raise HTTPException(409, "Сохранённые партии требуют повторной сверки")

    warehouse_ids = sorted({warehouse_id for _organization_id, warehouse_id in pairs})
    with session.no_autoflush:
        rows = (await session.execute(
            select(
                WarehouseDirectory.organization_id,
                WarehouseDirectory.id,
                WarehouseEmployeeAccess.can_read,
            )
            .join(
                WarehouseEmployeeAccess,
                WarehouseEmployeeAccess.warehouse_id == WarehouseDirectory.id,
            )
            .where(
                WarehouseDirectory.id.in_(warehouse_ids),
                WarehouseEmployeeAccess.employee_id == employee_id,
            )
            .order_by(WarehouseDirectory.organization_id, WarehouseDirectory.id)
            .with_for_update(read=True, of=[WarehouseDirectory, WarehouseEmployeeAccess])
            .execution_options(populate_existing=True)
        )).all()

    granted = {
        (row.organization_id, row.id)
        for row in rows
        if row.can_read is True
    }
    if granted != set(pairs):
        raise HTTPException(403, "Нет доступа к сохранённым партиям")


async def authorize_origin_command_warehouses(
    session: AsyncSession,
    employee_id: int,
    historical_pairs: Sequence[tuple[int, int]],
    selected_scopes: dict[int, Any] | None = None,
) -> None:
    """Share-lock historic read and fresh select grants in one stable pair order."""
    _require_clean_active_read(session)
    if type(employee_id) is not int or employee_id <= 0:
        raise HTTPException(403, "Доступ к выбранному источнику запрещён")
    history = tuple(historical_pairs)
    if any(
        not isinstance(pair, tuple) or len(pair) != 2
        or type(pair[0]) is not int or pair[0] <= 0
        or type(pair[1]) is not int or pair[1] <= 0
        for pair in history
    ):
        raise HTTPException(409, "Сохранённые партии требуют повторной сверки")
    historical = set(history)
    scopes = selected_scopes or {}
    if not isinstance(scopes, dict):
        raise HTTPException(403, "Доступ к выбранному складу требует повторной проверки")

    from modules.wms.warehouse_access import (
        WarehouseAccessScope,
        validate_warehouse_access_scope,
    )

    selected: dict[tuple[int, int], str] = {}
    for warehouse_id, scope in scopes.items():
        if (type(warehouse_id) is not int or warehouse_id <= 0
                or not isinstance(scope, WarehouseAccessScope)):
            raise HTTPException(403, "Доступ к выбранному складу требует повторной проверки")
        validate_warehouse_access_scope(session, scope.organization_id, scope)
        if (
            scope.employee_id != employee_id
            or scope.warehouse_ids != (warehouse_id,)
            or not isinstance(scope.warehouse_names, tuple)
            or len(scope.warehouse_names) != 1
            or not isinstance(scope.warehouse_names[0], str)
            or not scope.warehouse_names[0]
        ):
            raise HTTPException(403, "Доступ к выбранному складу требует повторной проверки")
        pair = (scope.organization_id, warehouse_id)
        if pair in selected:
            raise HTTPException(409, "Выбранные склады требуют повторной проверки")
        selected[pair] = scope.warehouse_names[0]

    pairs = tuple(sorted(historical | set(selected)))
    if not pairs:
        return
    warehouse_ids = sorted({warehouse_id for _organization_id, warehouse_id in pairs})
    organization_ids = sorted({organization_id for organization_id, _warehouse_id in pairs})
    with session.no_autoflush:
        rows = (await session.execute(
            select(
                WarehouseDirectory.organization_id,
                WarehouseDirectory.id,
                WarehouseDirectory.name,
                WarehouseDirectory.is_active,
                WarehouseEmployeeAccess.can_read,
                WarehouseEmployeeAccess.can_select,
            )
            .select_from(WarehouseDirectory)
            .join(
                WarehouseEmployeeAccess,
                WarehouseEmployeeAccess.warehouse_id == WarehouseDirectory.id,
            )
            .where(
                WarehouseDirectory.organization_id.in_(organization_ids),
                WarehouseDirectory.id.in_(warehouse_ids),
                WarehouseEmployeeAccess.employee_id == employee_id,
            )
            .order_by(WarehouseDirectory.organization_id, WarehouseDirectory.id)
            .with_for_update(read=True, of=[WarehouseDirectory, WarehouseEmployeeAccess])
            .execution_options(populate_existing=True)
        )).all()
    rows_by_pair = {(row.organization_id, row.id): row for row in rows}
    if set(rows_by_pair) != set(pairs):
        raise HTTPException(403, "Нет доступа к выбранному источнику")
    for pair in pairs:
        row = rows_by_pair[pair]
        if row.can_read is not True:
            raise HTTPException(403, "Нет доступа к выбранному источнику")
        expected_name = selected.get(pair)
        if expected_name is not None and (
            row.can_select is not True or row.is_active is not True or row.name != expected_name
        ):
            raise HTTPException(403, "Нет доступа к выбранному складу")


async def lock_origin_command_organizations(
    session: AsyncSession,
    accounting,
    claimed_user,
    organization_ids: Sequence[int],
) -> tuple[int, ...]:
    """Lock all origin/context books in stable order before a command locks its Deal."""
    _require_clean_active_read(session)
    organizations = _ordered_ids(organization_ids, label="Организации источника")
    if not organizations:
        return ()
    if accounting is None:
        raise HTTPException(503, "Контекст организации недоступен")
    with session.no_autoflush:
        for organization_id in organizations:
            try:
                await accounting.source_member(session, organization_id, claimed_user)
            except HTTPException as exc:
                if exc.status_code in {401, 403, 404}:
                    raise HTTPException(403, "Нет доступа к историческому источнику") from exc
                raise
            except AccountingError as exc:
                raise HTTPException(403, "Нет доступа к историческому источнику") from exc
    return organizations


async def authorize_origin_command_actor(
    session: AsyncSession,
    core,
    claimed_user,
    deal_ids: Sequence[int],
) -> tuple[Any, int, Any, dict[int, Deal]]:
    """Refresh write identity only after the caller holds organization and Deal locks."""
    _require_clean_active_read(session)
    deals = _ordered_ids(deal_ids, label="Сделки")
    if not deals:
        raise HTTPException(409, "Сделка требует повторной сверки")
    auth_mode = get_settings().auth_mode
    if auth_mode not in {"dev", "oidc"}:
        raise HTTPException(403, "Доступ к источнику запрещён")
    try:
        persisted_user, effective_user = await _current_sales_identity(
            session, claimed_user, auth_mode=auth_mode, user_lock="update",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Доступ к источнику запрещён") from exc
    if not has_permission(core, effective_user, "sales.deal.write"):
        raise HTTPException(403, "Недостаточно прав: sales.deal.write")
    if type(persisted_user.employee_id) is not int or persisted_user.employee_id <= 0:
        raise HTTPException(403, "Доступ к источнику запрещён")
    employee = await session.scalar(
        select(Employee)
        .where(Employee.id == persisted_user.employee_id)
        .with_for_update(of=Employee)
        .execution_options(populate_existing=True)
    )
    if employee is None or employee.status != "active":
        raise HTTPException(403, "Доступ к источнику запрещён")

    access = await get_deal_access_for_user(session, effective_user)
    from modules.sales.access import scope_deals

    rows = (await session.scalars(
        scope_deals(select(Deal).where(Deal.id.in_(deals)), access)
        .order_by(Deal.id)
        .execution_options(populate_existing=True)
    )).all()
    locked_deals = {row.id: row for row in rows}
    if set(locked_deals) != set(deals):
        raise HTTPException(404, "Сделка не найдена")
    return effective_user, employee.id, access, locked_deals


class OriginHistoryNoStoreRoute(APIRoute):
    """Apply private no-store to responses handled inside these four GET routes."""

    async def handle(self, scope, receive, send):
        async def send_private(message):
            if message.get("type") == "http.response.start":
                headers = [
                    (name, value)
                    for name, value in message.get("headers", [])
                    if name.lower() != b"cache-control"
                ]
                headers.append((b"cache-control", b"private, no-store"))
                message = {**message, "headers": headers}
            await send(message)

        try:
            await super().handle(scope, receive, send_private)
        except StarletteHTTPException as exc:
            headers = {
                name: value for name, value in (exc.headers or {}).items()
                if name.lower() != "cache-control"
            }
            headers["Cache-Control"] = "private, no-store"
            exc.headers = headers
            raise
