"""Deal catalog currency preference and its authenticated current read context."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from decimal import Decimal
from typing import Literal
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.reference import Currency
from core.services.auth import CurrentUser, has_permission
from modules.accounting.service import lock_organization
from modules.sales.access import DealAccess, get_deal_access_for_user, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.catalog_price_store import current_price_settings
from modules.sales.models import Deal
from modules.sales.schemas import (
    DealCatalogPriceContextOut,
    DealCatalogPriceContextV2Out,
    DealCatalogPriceCurrencyOption,
    DealCatalogPriceIdentityV2,
)


def deal_edit_token(deal: Deal, *, card: bool = False) -> str:
    """Fence edited values while keeping the published catalog token stable."""
    fields = (
        "title", "amount", "next_step", "deal_date", "ship_deadline",
        "penalty_rate_pct", "penalty_cap_pct", "penalty_terms", "catalog_price_currency",
    )
    if card:
        fields += (
            "expected_close_date", "probability", "priority", "funnel", "stage",
            "counterparty", "counterparty_id", "branch_id", "crm_client_id", "owner_id",
        )
    snapshot = {
        key: format(value, "f") if isinstance(value := getattr(deal, key), Decimal) else value
        for key in fields
    }
    snapshot["next_step_at"] = deal.next_step_at.isoformat(timespec="microseconds") if deal.next_step_at else None
    raw = json.dumps({"version": 4 if card else 3, "deal_id": deal.id, "fields": snapshot},
                     sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


async def _authorized_deal_price_identity(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    deal: Deal,
    *,
    permission: Literal["sales.deal.read", "sales.deal.write"],
) -> tuple[int, CurrentUser, DealAccess]:
    """Caller holds Deal first; lock and recheck persisted identity and own scope."""
    try:
        persisted_user, effective_user = await _current_sales_identity(
            session, claimed_user, auth_mode=get_settings().auth_mode,
            user_lock="share",
        )
    except CatalogPriceAuthorizationError as exc:
        raise HTTPException(403, "Current catalog price identity is required") from exc
    if not has_permission(core, effective_user, permission):
        raise HTTPException(403, f"Current permission is required: {permission}")
    access = await get_deal_access_for_user(session, effective_user)
    if access.own_only and deal.owner_id != access.employee_id:
        raise HTTPException(404, "Сделка не найдена")
    return persisted_user.id, effective_user, access


async def authorize_deal_price_identity(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    deal: Deal,
    *,
    permission: Literal["sales.deal.read", "sales.deal.write"],
) -> tuple[CurrentUser, DealAccess]:
    """Preserve the existing authorization contract used by the legacy PATCH."""
    _user_id, effective_user, access = await _authorized_deal_price_identity(
        session, core, claimed_user, deal, permission=permission,
    )
    return effective_user, access


async def validate_deal_price_currency(session: AsyncSession, currency: str | None) -> None:
    """Hold the selected active currency through the caller's PATCH transaction."""
    if currency is None:
        return
    row = await session.scalar(
        select(Currency).where(Currency.code == currency)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )
    if row is None or not row.is_active:
        raise HTTPException(422, "Catalog price currency does not exist or is inactive")


async def read_deal_catalog_price_context(
    session: AsyncSession,
    core,
    claimed_user: CurrentUser,
    initial_access: DealAccess,
    *,
    deal_id: int,
    organization_id: int,
    installation_revision: int,
    context_version: Literal[1, 2] = 1,
) -> DealCatalogPriceContextOut | DealCatalogPriceContextV2Out:
    """Read under Organization -> Deal -> User -> installation locks; never write."""
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Catalog price context requires a clean active session")
    if type(context_version) is not int or context_version not in {1, 2}:
        raise HTTPException(422, "Unsupported catalog price context version")
    with session.no_autoflush:
        if context_version == 2 and session.get_bind().dialect.name == "postgresql":
            connection = await session.connection()
            if await connection.get_isolation_level() != "READ COMMITTED":
                raise HTTPException(409, "Catalog price context v2 requires READ COMMITTED")
        # Hide foreign deals before looking up the requested organization. This
        # preliminary scope is checked again after the current User is locked.
        await visible_deal_or_404(session, deal_id, initial_access)
        organization = await lock_organization(session, organization_id)
        deal = await session.scalar(
            select(Deal).where(Deal.id == deal_id)
            .with_for_update(read=True, of=Deal).execution_options(populate_existing=True)
        )
        if deal is None:
            raise HTTPException(404, "Сделка не найдена")
        user_id, _effective_user, _current_access = await _authorized_deal_price_identity(
            session, core, claimed_user, deal, permission="sales.deal.read",
        )
        ownership = await session.get(DealOwnership, deal_id, populate_existing=True)
        if ownership is not None and ownership.organization_id != organization_id:
            raise HTTPException(409, "Сделка закреплена за другим юрлицом")
        installation = await session.scalar(
            select(PlatformInstallation).where(PlatformInstallation.id == 1)
            .with_for_update(read=True).execution_options(populate_existing=True)
        )
        if (installation is None or installation.organization_id != organization_id
                or installation.revision != installation_revision
                or installation.organization_unp != organization.unp):
            raise HTTPException(409, "Организация изменилась. Обновите контекст подбора")

        default = await current_price_settings(session, organization_id=organization_id)
        if deal.catalog_price_currency is not None:
            currency, source = deal.catalog_price_currency, "deal"
        elif default.currency is not None:
            currency, source = default.currency, "organization"
        else:
            currency, source = None, "none"
        # An inactive chosen currency remains the chosen currency. Missing FK
        # data or failed reference reads raise; neither causes a fallback.
        # One statement observes availability and choices together, using scalar
        # columns rather than potentially stale Currency objects in the identity map.
        currency_rows = (await session.execute(
            select(Currency.code, Currency.title, Currency.is_active)
            .where(or_(Currency.is_active.is_(True), Currency.code == currency))
            .order_by(Currency.code)
        )).all()
        active = None
        available_currencies = []
        selected_found = currency is None
        for code, title, is_active in currency_rows:
            if type(is_active) is not bool:
                raise RuntimeError("Currency activity is unavailable")
            if code == currency:
                active = is_active
                selected_found = True
            # ref_currency.code is String(8); historical non-price codes are
            # valid reference data, but cannot be submitted to the price setter.
            if is_active and re.fullmatch(r"[A-Z]{3}", code, flags=re.ASCII) is not None:
                available_currencies.append(DealCatalogPriceCurrencyOption(code=code, title=title))
        if not selected_found:
            raise RuntimeError("Referenced catalog price currency is missing")
        result = DealCatalogPriceContextOut(
            deal_id=deal.id, organization_id=organization_id,
            installation_revision=installation.revision,
            catalog_price_currency=deal.catalog_price_currency,
            organization_default_currency=default.currency,
            organization_default_revision=default.revision,
            currency=currency, currency_source=source, currency_active=active,
            available_currencies=available_currencies,
            as_of=datetime.now(ZoneInfo("Europe/Minsk")).date(),
            edit_token=deal_edit_token(deal),
        )
        if context_version == 2:
            return DealCatalogPriceContextV2Out(
                **result.model_dump(), current_principal=f"app_user:{user_id}",
                deal_identity=DealCatalogPriceIdentityV2(**{
                    name: getattr(deal, name) for name in DealCatalogPriceIdentityV2.model_fields
                }),
            )
        return result
