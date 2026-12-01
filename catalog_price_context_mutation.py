"""Strict currency CAS, separate from the legacy mixed DealUpdate endpoint.

An acknowledgement belongs to this HTTP attempt only. There is no operation
receipt, retry protocol, or monotonic revision hidden behind deal_edit_token.
"""

from __future__ import annotations

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from sqlalchemy import select

from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog
from core.domain.reference import Currency
from modules.accounting.models import Organization
from modules.sales.access import visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_item_context import _identity as _catalog_identity
from modules.sales.catalog_price_context import _authorized_deal_price_identity, deal_edit_token
from modules.sales.catalog_price_store import current_price_settings
from modules.sales.models import Deal
from modules.sales.schemas import (
    DealCatalogPriceCurrencyPatchV2,
    DealCatalogPriceCurrencyPatchV2Out,
    DealCatalogPriceIdentityV2,
)


async def _require_transaction(session) -> None:
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Catalog currency PATCH v2 requires a clean active transaction")
    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Catalog currency PATCH v2 requires PostgreSQL")
    connection = await session.connection()
    if await connection.get_isolation_level() != "READ COMMITTED":
        raise HTTPException(409, "Catalog currency PATCH v2 requires READ COMMITTED")


def _deal_identity(deal: Deal) -> DealCatalogPriceIdentityV2:
    return DealCatalogPriceIdentityV2(**{
        name: getattr(deal, name) for name in DealCatalogPriceIdentityV2.model_fields
    })


async def _execute(session, core, claimed, deal_id: int, payload: DealCatalogPriceCurrencyPatchV2):
    if payload.expected_deal_identity.id != deal_id:
        raise HTTPException(422, "Expected deal identity must match the route")
    # This proven helper's unlocked branch does SELECTs only. Do not use its
    # User UPDATE branch: this writer holds User SHARE without a lock upgrade.
    _hint_actor, _hint_user, access = await _catalog_identity(
        session, core, claimed, payload.expected_principal, locked=False,
    )
    await visible_deal_or_404(session, deal_id, access)

    # No lock_deal() here: its id=id UPDATE would precede the identity/CAS gates.
    organization = await session.scalar(select(Organization).where(
        Organization.id == payload.organization_id,
    ).with_for_update().execution_options(populate_existing=True))
    if organization is None:
        raise HTTPException(404, "Organization not found")
    installation = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != organization.id
            or installation.revision != payload.installation_revision
            or installation.organization_unp != organization.unp):
        raise HTTPException(409, "Организация изменилась. Обновите контекст подбора")
    deal = await session.scalar(select(Deal).where(Deal.id == deal_id)
                                .with_for_update(of=Deal)
                                .execution_options(populate_existing=True))
    if deal is None:
        raise HTTPException(404, "Сделка не найдена")
    actor_id, user, _current_access = await _authorized_deal_price_identity(
        session, core, claimed, deal, permission="sales.deal.write",
    )
    principal = f"app_user:{actor_id}"
    if principal != payload.expected_principal:
        raise HTTPException(409, "Учётная запись изменилась. Исходная команда требует сверки")
    identity = _deal_identity(deal)
    if identity != payload.expected_deal_identity:
        raise HTTPException(409, "Связи сделки изменились. Обновите контекст подбора")
    ownership = await session.get(DealOwnership, deal_id, populate_existing=True)
    if ownership is not None and ownership.organization_id != organization.id:
        raise HTTPException(409, "Сделка закреплена за другим юрлицом")
    # Organization serializes default-setting publications; installation, Deal
    # and User locks keep all preceding admission facts stable through commit.
    default = await current_price_settings(session, organization_id=organization.id)
    if default.revision != payload.expected_organization_default_revision:
        raise HTTPException(409, "Настройка валюты организации изменилась. Обновите условия")
    if deal_edit_token(deal) != payload.expected_edit_token:
        raise HTTPException(409, "Deal fields changed; refresh before saving")
    selected_currency = payload.catalog_price_currency
    effective_currency = selected_currency if selected_currency is not None else default.currency
    if effective_currency is not None:
        currency = await session.scalar(select(Currency).where(
            Currency.code == effective_currency,
        ).with_for_update(read=True).execution_options(populate_existing=True))
        if selected_currency is not None and (currency is None or not currency.is_active):
            raise HTTPException(422, "Catalog price currency does not exist or is inactive")
        if currency is None or type(currency.is_active) is not bool:
            raise HTTPException(409, "Referenced organization price currency is unavailable")
        # Explicit null may restore an inactive organization preference. It is
        # not replaced or treated as eligible for selecting a new catalog price.

    before = deal.catalog_price_currency
    written = before != selected_currency
    if written:
        # First DML. No other deal fields, selected item prices or documents move.
        deal.catalog_price_currency = selected_currency
        session.add(AuditLog(
            actor=user.username, action="sales.deal.fields_updated", entity_ref=f"deal:{deal.id}",
            detail={"schema_version": 1, "deal_number": deal.number,
                    "organization_id": ownership.organization_id if ownership else None,
                    "changes": {"catalog_price_currency": {
                        "before": before, "after": selected_currency,
                    }}},
        ))
        await session.flush()
        await session.refresh(deal)
        if deal.catalog_price_currency != selected_currency or _deal_identity(deal) != identity:
            raise RuntimeError("Catalog currency result differs from the locked command")
    result = DealCatalogPriceCurrencyPatchV2Out(
        deal_id=deal.id, current_principal=principal,
        organization_id=organization.id, installation_revision=installation.revision,
        organization_default_revision=default.revision, deal_identity=identity,
        expected_edit_token=payload.expected_edit_token,
        catalog_price_currency=deal.catalog_price_currency, edit_token=deal_edit_token(deal),
    )
    # JSON validation and serialization both happen before commit. This is an
    # acknowledgement, not persisted evidence for a later GET or unknown retry.
    return JSONResponse(result.model_dump(mode="json"),
                        headers={"Cache-Control": "private, no-store"}), written


async def update_deal_price_currency_v2(
    session, core, claimed, deal_id: int, payload: DealCatalogPriceCurrencyPatchV2,
):
    try:
        with session.no_autoflush:
            await _require_transaction(session)
            response, written = await _execute(session, core, claimed, deal_id, payload)
        if written:
            await session.commit()
        else:
            await session.rollback()
        return response
    except BaseException:
        await session.rollback()
        raise
