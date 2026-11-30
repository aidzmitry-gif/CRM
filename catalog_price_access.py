"""Authorize an organization-scoped catalog price publication."""

from __future__ import annotations

from typing import Literal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from config.access import ONBOARDING_ROLE, is_package_allowed
from core.domain.installation import PlatformInstallation
from core.domain.models import User
from core.services.auth import (
    GUEST,
    CurrentUser,
    EffectiveIdentityLookupError,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from modules.accounting.service import lock_organization
from modules.sales.catalog_price_models import CatalogPriceAccessGrant
from modules.sales.catalog_price_store import (
    CatalogPriceSettings,
    CatalogPriceSettingsCommand,
    PricePublicationCommand,
    PricePublicationConflict,
    publish_price,
    save_price_settings,
)


class CatalogPriceAuthorizationError(PermissionError):
    """The current persisted identity cannot publish for this organization."""


async def _current_sales_identity(
    session: AsyncSession,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
    user_lock: Literal["update", "share"],
) -> tuple[User, CurrentUser]:
    """Resolve one trusted identity after acquiring its requested row lock."""
    if auth_mode == "oidc":
        if not claimed_user.keycloak_user_id:
            raise CatalogPriceAuthorizationError("A verified Keycloak subject is required")
        user_filter = User.keycloak_user_id == claimed_user.keycloak_user_id
        resolve_identity = resolve_effective_oidc_user
    elif auth_mode == "dev":
        if claimed_user.keycloak_user_id or not claimed_user.username or claimed_user.username == "anonymous":
            raise CatalogPriceAuthorizationError("A named dev identity is required")
        user_filter = User.username == claimed_user.username
        resolve_identity = resolve_effective_dev_user
    else:
        raise CatalogPriceAuthorizationError("Unsupported authentication mode")

    if not is_package_allowed("sales", claimed_user.roles):
        raise CatalogPriceAuthorizationError("Sales module access is required")

    persisted_user = await session.scalar(
        select(User).where(user_filter)
        .with_for_update(read=user_lock == "share")
        .execution_options(populate_existing=True)
    )
    if persisted_user is None:
        raise CatalogPriceAuthorizationError("A persisted user is required")

    try:
        effective_user = await resolve_identity(claimed_user, session)
    except EffectiveIdentityLookupError as exc:
        raise CatalogPriceAuthorizationError("Current identity could not be verified") from exc
    if (
        effective_user.local_status != "active"
        or GUEST in effective_user.roles
        or ONBOARDING_ROLE in effective_user.roles
        or not is_package_allowed("sales", effective_user.roles)
    ):
        raise CatalogPriceAuthorizationError("Current sales identity is not eligible")
    if auth_mode == "oidc" and effective_user.keycloak_user_id != claimed_user.keycloak_user_id:
        raise CatalogPriceAuthorizationError("The Keycloak subject changed")
    if auth_mode == "dev" and effective_user.username != claimed_user.username:
        raise CatalogPriceAuthorizationError("The dev identity changed")

    return persisted_user, effective_user


async def authorize_catalog_price_reader(
    session: AsyncSession,
    organization_id: int,
    expected_installation_revision: int,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
) -> None:
    """Authorize a sales reader and hold fresh User/installation share locks."""
    await _current_sales_identity(
        session, claimed_user, auth_mode=auth_mode, user_lock="share",
    )
    installation = await session.scalar(
        select(PlatformInstallation).where(PlatformInstallation.id == 1)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )
    if installation is None:
        raise PricePublicationConflict("saved installation context is unavailable")
    if installation.organization_id != organization_id:
        raise CatalogPriceAuthorizationError("Catalog price access denied")
    if installation.revision != expected_installation_revision:
        raise PricePublicationConflict("saved installation organization or revision changed")


async def authorize_catalog_price_writer(
    session: AsyncSession,
    organization_id: int,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
) -> User:
    """Lock organization, current user, then grant for either catalog price writer."""
    await lock_organization(session, organization_id)
    persisted_user, effective_user = await _current_sales_identity(
        session, claimed_user, auth_mode=auth_mode, user_lock="update",
    )

    grant = await session.scalar(
        select(CatalogPriceAccessGrant).where(
            CatalogPriceAccessGrant.organization_id == organization_id,
            CatalogPriceAccessGrant.user_id == persisted_user.id,
        ).with_for_update().execution_options(populate_existing=True)
    )
    if grant is None or not grant.is_active:
        raise CatalogPriceAuthorizationError("An active organization price grant is required")
    if grant.authority == "director":
        if persisted_user.role != "director" or "director" not in effective_user.roles:
            raise CatalogPriceAuthorizationError("Current director role is required")
    elif grant.authority != "price_responsible":
        raise CatalogPriceAuthorizationError("Unsupported organization price authority")

    return persisted_user


async def publish_price_as_user(
    session: AsyncSession,
    command: PricePublicationCommand,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
):
    """Authorize before replay lookup; the caller owns commit or rollback."""
    persisted_user = await authorize_catalog_price_writer(
        session, command.organization_id, claimed_user, auth_mode=auth_mode,
    )
    return await publish_price(session, command, actor=f"app_user:{persisted_user.id}")


async def save_price_settings_as_user(
    session: AsyncSession,
    command: CatalogPriceSettingsCommand,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
) -> CatalogPriceSettings:
    """Revalidate current price authority before every write or exact replay."""
    persisted_user = await authorize_catalog_price_writer(
        session, command.organization_id, claimed_user, auth_mode=auth_mode,
    )
    return await save_price_settings(session, command, actor=f"app_user:{persisted_user.id}")
