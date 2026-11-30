"""SELECT-only v2 invoice/preparation admission, before any receipt or DML.

The caller owns commit/rollback. Legacy invoice and binding routes do not use
this guard. A context is a current precondition, not a durable recovery receipt.
"""

from dataclasses import dataclass
from typing import Literal

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from sqlalchemy import select

from config.access import is_package_allowed
from config.settings import get_settings
from core.domain.installation import PlatformInstallation
from core.domain.models import User
from core.services.auth import (
    CurrentUser,
    EffectiveIdentityLookupError,
    has_permission,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from modules.accounting.models import AccessGrant, Organization
from modules.sales.access import DealAccess, get_deal_access_for_user, visible_deal_or_404
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    _current_sales_identity,
)
from modules.sales.models import Deal
from modules.sales.schemas import DealCatalogPriceIdentityV2, InvoiceOwnerContextV2


@dataclass(frozen=True)
class LockedInvoiceOwner:
    deal: Deal
    user: CurrentUser
    actor: str
    access: DealAccess
    context: InvoiceOwnerContextV2


async def require_transaction(session) -> None:
    if not session.is_active or session.new or session.dirty or session.deleted:
        raise HTTPException(409, "Invoice v2 requires a clean active transaction")
    if session.get_bind().dialect.name != "postgresql":
        raise HTTPException(503, "Invoice v2 requires PostgreSQL")
    connection = await session.connection()
    if await connection.get_isolation_level() != "READ COMMITTED":
        raise HTTPException(409, "Invoice v2 requires READ COMMITTED")


async def _identity(session, core, claimed, expected, permission, *, locked):
    mode = get_settings().auth_mode
    try:
        if not is_package_allowed("sales", claimed.roles):
            raise CatalogPriceAuthorizationError("Sales access required")
        if locked:
            persisted, effective = await _current_sales_identity(
                session, claimed, auth_mode=mode, user_lock="update",
            )
        else:
            if mode == "oidc" and claimed.keycloak_user_id:
                predicate, resolve = User.keycloak_user_id == claimed.keycloak_user_id, resolve_effective_oidc_user
            elif mode == "dev" and not claimed.keycloak_user_id and claimed.username not in {None, "", "anonymous"}:
                predicate, resolve = User.username == claimed.username, resolve_effective_dev_user
            else:
                raise CatalogPriceAuthorizationError("Verified identity required")
            persisted = await session.scalar(select(User).where(predicate)
                .execution_options(populate_existing=True))
            if persisted is None:
                raise CatalogPriceAuthorizationError("Persisted identity required")
            effective = await resolve(claimed, session)
        if (effective.local_status != "active" or not is_package_allowed("sales", effective.roles)
                or not has_permission(core, effective, permission)):
            raise CatalogPriceAuthorizationError("Current permission required")
    except (CatalogPriceAuthorizationError, EffectiveIdentityLookupError) as exc:
        raise HTTPException(403, "Current invoice identity and permission are required") from exc
    if f"app_user:{persisted.id}" != expected:
        raise HTTPException(409, "Invoice principal changed; retain the original command for reconciliation")
    return effective, await get_deal_access_for_user(session, effective)


async def lock_owner_context(
    session, core, claimed, deal_id: int, context: InvoiceOwnerContextV2, *,
    permission: Literal["sales.deal.read", "sales.deal.write"] = "sales.deal.write",
    chief: bool = False, require_ownership: bool = True,
) -> LockedInvoiceOwner:
    # No receipt, UPDATE(id=id), autoflush or unscoped lock before admission hints.
    if context.expected_deal_identity.id != deal_id:
        raise HTTPException(422, "Invoice owner context must match the route deal")
    effective, access = await _identity(
        session, core, claimed, context.expected_principal, permission, locked=False,
    )
    await visible_deal_or_404(session, deal_id, access)
    gateway = getattr(core.services, "accounting", None)
    operation = "source_owner_authority" if chief else "source_member"
    if gateway is None or not callable(getattr(gateway, operation, None)):
        raise HTTPException(503, "Organization authority is unavailable")
    # Existing authority rejects foreign books before acquiring Organization UPDATE.
    hinted_actor = await getattr(gateway, operation)(session, context.organization_id, effective)
    grant = await session.scalar(select(AccessGrant).where(
        AccessGrant.organization_id == context.organization_id, AccessGrant.subject == hinted_actor,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    allowed_roles = {"chief"} if chief else {"reader", "accountant", "chief"}
    if grant is None or grant.role not in allowed_roles:
        raise HTTPException(403, "Current organization authority is required")
    organization = await session.get(Organization, context.organization_id, populate_existing=True)
    if organization is None:
        raise HTTPException(404, "Organization not found")
    installation = await session.scalar(select(PlatformInstallation).where(PlatformInstallation.id == 1)
        .with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != organization.id
            or installation.revision != context.installation_revision
            or installation.organization_unp != organization.unp):
        raise HTTPException(409, "Invoice installation context changed")
    deal = await session.scalar(select(Deal).where(Deal.id == deal_id).with_for_update(of=Deal)
        .execution_options(populate_existing=True))
    if deal is None:
        raise HTTPException(404, "Deal not found")
    effective, access = await _identity(
        session, core, claimed, context.expected_principal, permission, locked=True,
    )
    await visible_deal_or_404(session, deal_id, access)
    identity = DealCatalogPriceIdentityV2(**{
        name: getattr(deal, name) for name in DealCatalogPriceIdentityV2.model_fields
    })
    if identity != context.expected_deal_identity:
        raise HTTPException(409, "Invoice deal bindings changed; retain the original command")
    # Reentrant Organization lock, fresh persisted actor, and current chief/member.
    actor = await getattr(gateway, operation)(session, context.organization_id, effective)
    if require_ownership:
        from modules.sales.accounting_ownership import DealOwnership

        owner = await session.get(DealOwnership, deal_id, populate_existing=True)
        if owner is None or owner.organization_id != context.organization_id:
            raise HTTPException(409, "Confirm exact deal organization ownership before issuing")
    return LockedInvoiceOwner(deal, effective, actor, access, context)


def response_context(context: InvoiceOwnerContextV2) -> dict:
    return {"current_principal": context.expected_principal,
            "organization_id": context.organization_id,
            "installation_revision": context.installation_revision,
            "deal_identity": context.expected_deal_identity.model_dump(mode="json")}


def private_response(context: InvoiceOwnerContextV2, result: dict, *, status_code=200) -> JSONResponse:
    # Force all encoding before the caller commits. No lazy ORM serialization.
    return JSONResponse(jsonable_encoder({"version": 2, "context": response_context(context), **result}),
                        status_code=status_code, headers={"Cache-Control": "private, no-store"})
