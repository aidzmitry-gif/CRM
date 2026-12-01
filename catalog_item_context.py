"""Separate, principal-bound catalog ADD. Legacy writers never enter this module."""

from __future__ import annotations

from decimal import Decimal

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from config.access import is_package_allowed
from config.settings import get_settings
from core.domain.models import Sku, User
from core.services import sku_master
from core.services.auth import (
    EffectiveIdentityLookupError,
    has_permission,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from core.services.shipping_payload import canonical_hash
from modules.accounting.models import AccessGrant, Organization
from modules.accounting.routes import subject
from modules.sales.access import get_deal_access_for_user, visible_deal_or_404
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.catalog_price_store import current_price
from modules.sales.catalog_pricing import PriceContractError, bind_price_version
from modules.sales.models import Deal, DealItem, DealItemRequest
from modules.sales.origin_read_access import (
    authorize_origin_command_actor,
    authorize_origin_command_warehouses,
    lock_warehouse_name_plan,
    require_warehouse_names,
    verify_warehouse_name_plan,
)
from modules.sales.schemas import CatalogDealItemCreateV2, DealItemOut

_BOOK_ROLES = {"reader", "accountant", "chief"}


def request_fields(deal_id: int, payload: CatalogDealItemCreateV2) -> dict:
    """Explicit new namespace; the existing v1 canonical builder is untouched."""
    fields = {
        "operation": "catalog_selection_add_v2", "deal_id": deal_id,
        "sku_id": payload.sku_id, "qty": format(payload.qty, ".2f"),
        "catalog_context": payload.catalog_context.model_dump(mode="json"),
        "catalog_price_selection": payload.catalog_price_selection.model_dump(mode="json"),
    }
    for name in ("origin_selection", "repeat_context"):
        value = getattr(payload, name)
        if value is not None:
            fields[name] = value.model_dump(mode="json")
    return fields


async def _require_transaction(session) -> None:
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Catalog ADD v2 requires a clean active transaction")
    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Catalog ADD v2 requires PostgreSQL")
    connection = await session.connection()
    if await connection.get_isolation_level() != "READ COMMITTED":
        raise HTTPException(409, "Catalog ADD v2 requires READ COMMITTED")


async def _identity(session, core, claimed, expected: str, *, locked: bool):
    """A SELECT-only hint admission is followed by an authoritative User lock."""
    mode = get_settings().auth_mode
    if not is_package_allowed("sales", claimed.roles):
        raise HTTPException(403, "Current sales identity is required")
    try:
        if locked:
            actor, effective = await _current_sales_identity(
                session, claimed, auth_mode=mode, user_lock="update",
            )
        else:
            if mode == "oidc" and claimed.keycloak_user_id:
                predicate = User.keycloak_user_id == claimed.keycloak_user_id
                resolver = resolve_effective_oidc_user
            elif (mode == "dev" and not claimed.keycloak_user_id
                  and claimed.username and claimed.username != "anonymous"):
                predicate = User.username == claimed.username
                resolver = resolve_effective_dev_user
            else:
                raise CatalogPriceAuthorizationError("Verified identity required")
            # No row locks, autoflush, or receipt reads before this check.
            actor = await session.scalar(select(User).where(predicate)
                .execution_options(populate_existing=True))
            if actor is None:
                raise CatalogPriceAuthorizationError("Persisted identity required")
            effective = await resolver(claimed, session)
        if (effective.local_status != "active"
                or not is_package_allowed("sales", effective.roles)
                or not has_permission(core, effective, "sales.deal.write")):
            raise CatalogPriceAuthorizationError("Current permission required")
    except (CatalogPriceAuthorizationError, EffectiveIdentityLookupError) as exc:
        raise HTTPException(403, "Current sales identity is required") from exc
    if f"app_user:{actor.id}" != expected:
        raise HTTPException(409, "Учётная запись изменилась. Исходная команда требует сверки")
    return actor, effective, await get_deal_access_for_user(session, effective)


async def _books(session, user, organization_ids, *, lock: bool):
    ordered = sorted(set(organization_ids))
    actor = subject(user)
    query = select(AccessGrant).where(
        AccessGrant.organization_id.in_(ordered), AccessGrant.subject == actor,
    ).order_by(AccessGrant.organization_id, AccessGrant.id)
    rows = (await session.scalars(query.execution_options(populate_existing=True))).all()
    if {row.organization_id for row in rows if row.role in _BOOK_ROLES} != set(ordered):
        raise HTTPException(403, "Нет доступа к организации источника")
    if lock:
        found = (await session.scalars(select(Organization.id)
            .where(Organization.id.in_(ordered)).order_by(Organization.id)
            .with_for_update())).all()
        if set(found) != set(ordered):
            raise HTTPException(403, "Нет доступа к организации источника")
        rows = (await session.scalars(query.with_for_update(read=True, of=AccessGrant)
            .execution_options(populate_existing=True))).all()
        if {row.organization_id for row in rows if row.role in _BOOK_ROLES} != set(ordered):
            raise HTTPException(403, "Нет доступа к организации источника")


def _response(result: DealItemOut) -> JSONResponse:
    return JSONResponse(result.model_dump(mode="json"), status_code=201,
                        headers={"Cache-Control": "private, no-store"})


def _matches_command(result: DealItemOut, payload: CatalogDealItemCreateV2) -> bool:
    price, selected = result.catalog_price, payload.catalog_price_selection
    if (result.sku_id != payload.sku_id or Decimal(str(result.qty)) != payload.qty
            or result.unit_price is not None or price is None
            or price.organization_id != payload.catalog_context.organization_id
            or price.version_id != selected.version_id or price.content_digest != selected.content_digest
            or price.selected_on != selected.selected_on or price.currency != selected.currency):
        return False
    origin = result.origin_selection
    if payload.origin_selection is None:
        return origin is None
    if origin is None or origin.state != "selected":
        return False
    snapshot = origin.snapshot
    return (snapshot.organization_id == payload.catalog_context.organization_id
            and snapshot.installation_revision == payload.catalog_context.installation_revision
            and snapshot.sku_id == payload.sku_id and snapshot.sku_code == result.code
            and Decimal(snapshot.qty) == payload.qty
            and [{key: value for key, value in row.model_dump(mode="json").items()
                  if key != "metadata_rows"} for row in snapshot.warehouses]
            == payload.origin_selection.model_dump(mode="json")["warehouses"])


async def _execute(session, core, claimed, deal_id, payload):
    # Reuse pure projections and the established WMS/repeat checks, never the v1 writer.
    from modules.sales import routes as sales

    expected = payload.catalog_context
    digest = canonical_hash(request_fields(deal_id, payload))
    _actor, effective, access = await _identity(
        session, core, claimed, expected.expected_principal, locked=False,
    )
    await visible_deal_or_404(session, deal_id, access)
    hint_row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.deal_id == deal_id,
        DealItemRequest.request_key == str(payload.request_key),
    ).execution_options(populate_existing=True))
    hint = sales._receipt_facts(hint_row)
    historic_origin = sales._receipt_origin_selection(hint["result"]) if hint else None
    organizations = {expected.organization_id, *sales._origin_organization_ids(historic_origin)}
    source_hint = None
    receipt_only = payload.repeat_context is not None and hint is not None
    source_denial = None
    if payload.repeat_context is not None:
        if payload.repeat_context.target.id != deal_id:
            raise HTTPException(409, "Целевая сделка повторного заказа изменилась")
        if hint is None:
            if not has_permission(core, effective, "sales.deal.read"):
                receipt_only, source_denial = True, HTTPException(403, "Недостаточно прав: sales.deal.read")
            else:
                candidate, source_hint = await sales._prelock_item_origin(
                    session, payload.repeat_context.source_item.id,
                    payload.repeat_context.source.id, access=access,
                )
                if candidate is None:
                    receipt_only, source_denial = True, HTTPException(404, "Исходная позиция не найдена")
                elif source_hint and not await sales._repeat_books_visible(
                    session, effective, source_hint["organization_ids"],
                ):
                    receipt_only, source_denial, source_hint = True, HTTPException(403, "Источник недоступен"), None
    if source_hint:
        organizations.update(source_hint["organization_ids"])
    await _books(session, effective, organizations, lock=True)
    await sales._verify_catalog_context(session, core, effective, expected)
    deal_ids = {deal_id}
    if payload.repeat_context is not None and not receipt_only:
        deal_ids.add(payload.repeat_context.source.id)
    (await session.scalars(select(Deal).where(Deal.id.in_(sorted(deal_ids)))
        .order_by(Deal.id).with_for_update(of=Deal)
        .execution_options(populate_existing=True))).all()
    actor, effective, access = await _identity(
        session, core, claimed, expected.expected_principal, locked=True,
    )
    deal = await visible_deal_or_404(session, deal_id, access)
    await _books(session, effective, organizations, lock=False)
    await sales._verify_catalog_context(session, core, effective, expected)
    needs_employee = (payload.origin_selection is not None or historic_origin is not None
                      or payload.repeat_context is not None)
    employee_id = None
    if needs_employee:
        effective, employee_id, access, deals = await authorize_origin_command_actor(
            session, core, claimed, [deal_id],
        )
        deal = deals[deal_id]
    # A global UUID collision on another Deal never reads or returns its result body.
    recorded_deal = await session.scalar(select(DealItemRequest.deal_id).where(
        DealItemRequest.request_key == str(payload.request_key),
    ).with_for_update(read=True))
    if recorded_deal is not None and recorded_deal != deal_id:
        raise HTTPException(409, "Item request key is already used for another command")
    row = await session.scalar(select(DealItemRequest).where(
        DealItemRequest.deal_id == deal_id,
        DealItemRequest.request_key == str(payload.request_key),
    ).with_for_update(read=True).execution_options(populate_existing=True))
    receipt = sales._receipt_facts(row)
    if receipt is not None:
        origin = sales._receipt_origin_selection(receipt["result"])
        sales._require_origin_organizations_locked(origin, organizations)
        if origin is not None:
            if employee_id is None:
                _effective, employee_id, access, deals = await authorize_origin_command_actor(
                    session, core, claimed, [deal_id],
                )
            await authorize_origin_command_warehouses(
                session, employee_id, sales._origin_warehouse_pairs(origin),
            )
        # Recheck after a historical warehouse wait; no live repeat/source requirement.
        await _identity(session, core, claimed, expected.expected_principal, locked=True)
        if receipt["request_hash"] != digest or (hint is not None and hint != receipt):
            raise HTTPException(409, "Item request key is already used for another command")
        result = DealItemOut.model_validate(receipt["result"])
        if not _matches_command(result, payload):
            raise HTTPException(409, "Сохранённый результат требует сверки")
        return _response(result), False
    if hint is not None or receipt_only:
        raise source_denial or HTTPException(409, "Результат исходной команды требует сверки")
    await sales._check_catalog_deal_owner(session, deal_id, expected.organization_id)
    source = None
    if payload.repeat_context is not None:
        source = await sales._lock_repeat_source(
            session, core, effective, access, deal, payload, source_hint,
        )
    name_plan = await sales._catalog_warehouse_name_plan(
        session, selection=payload.origin_selection, organization_id=expected.organization_id,
        origins=(historic_origin,), facts=(source_hint,),
    )
    await lock_warehouse_name_plan(session, name_plan)
    if source is not None:
        await sales._require_same_live_origin_facts(session, source_hint, source)
    await _identity(session, core, claimed, expected.expected_principal, locked=True)
    await _books(session, effective, organizations, lock=False)
    await sales._verify_catalog_context(session, core, effective, expected)
    sku = await session.scalar(select(Sku).where(Sku.id == payload.sku_id)
        .with_for_update().execution_options(populate_existing=True))
    await verify_warehouse_name_plan(session, name_plan, lock=True)
    if sku is None:
        raise HTTPException(404, "Номенклатура не найдена")
    if not sku.is_active or not sku_master.has_explicit_unit(sku.unit):
        raise HTTPException(409, "Номенклатура или её единица недоступны")
    if source is not None and sales._repeat_source_item(source, sku) != payload.repeat_context.source_item:
        raise HTTPException(409, "Исходный SKU повторного заказа изменился")
    scopes = {}
    if payload.origin_selection is not None:
        scopes = await sales._prepare_new_origin_scopes(
            session, core, effective, expected.organization_id, payload.origin_selection,
        )
        require_warehouse_names(name_plan, (row.warehouse for row in payload.origin_selection.warehouses))
    if needs_employee:
        await authorize_origin_command_warehouses(
            session, employee_id, source_hint["warehouse_pairs"] if source_hint else (), scopes,
        )
    actor, effective, access = await _identity(
        session, core, claimed, expected.expected_principal, locked=True,
    )
    await visible_deal_or_404(session, deal_id, access)
    await _books(session, effective, organizations, lock=False)
    await sales._verify_catalog_context(session, core, effective, expected)
    selection = payload.catalog_price_selection
    try:
        version = await current_price(session, organization_id=expected.organization_id,
            sku_id=payload.sku_id, currency=selection.currency, on=selection.selected_on)
        if version is None or version.state != "active":
            raise PriceContractError("Current price required")
        version = bind_price_version(version, version_id=selection.version_id,
                                     content_digest=selection.content_digest)
        price = sales._catalog_price_projection(version, organization_id=expected.organization_id,
            sku_id=payload.sku_id, selected_on=selection.selected_on, qty=payload.qty)
    except PriceContractError as exc:
        raise HTTPException(409, "Выбранная цена каталога изменилась или недоступна") from exc
    origin = None
    if payload.origin_selection is not None:
        origin = await sales._capture_origin_selection(session, core, expected.organization_id,
            expected.installation_revision, sku, payload.qty, payload.origin_selection, scopes,
            name_plan=name_plan)
        await sales._refresh_origin_command_actor(session, core, claimed, deal_id, employee_id,
                                                 organization_id=expected.organization_id)
    await _identity(session, core, claimed, expected.expected_principal, locked=True)
    # First DML: all prior operations only read/lock and recheck current authority.
    item = DealItem(deal_id=deal_id, sku_id=payload.sku_id, qty=payload.qty,
        unit_price=None, catalog_price_version_id=version.id,
        catalog_price_selected_on=selection.selected_on, origin_selection=origin)
    session.add(item)
    await session.flush()
    result = await sales._build_item_out(session, item, deal.counterparty, price)
    await sales._record_item_change(session, deal, item, effective.username, "added",
                                   None, sales._item_values(item), sku)
    session.add(DealItemRequest(request_key=str(payload.request_key), deal_id=deal_id,
        request_hash=digest, result=result.model_dump(mode="json"), actor=effective.username))
    core.event_bus.emit(session, "sales.item.changed",
        {"deal_id": deal_id, "action": "added", "entity_ref": f"deal:{deal_id}"})
    await session.flush()
    return _response(result), True


async def add_catalog_item_v2(session, core, claimed, deal_id: int, payload: CatalogDealItemCreateV2):
    """One transaction, including response materialization; replay never commits."""
    try:
        with session.no_autoflush:
            await _require_transaction(session)
            response, written = await _execute(session, core, claimed, deal_id, payload)
        if written:
            await session.commit()
        else:
            await session.rollback()
        return response
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Item request key conflict") from exc
    except BaseException:
        await session.rollback()
        raise
