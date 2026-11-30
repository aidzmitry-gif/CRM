"""Explicit, immutable book ownership of a CRM deal; legacy routes are separate."""
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import (
    JSON,
    DateTime,
    ForeignKey,
    Integer,
    String,
    and_,
    cast,
    event,
    func,
    literal,
    or_,
    select,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

from config.access import is_package_allowed
from config.settings import get_settings
from core.db.base import Base
from core.domain.installation import CrmDirectDealIntake, CrmWorkIntake
from core.runtime.deps import get_core, get_session
from core.services.auth import (
    EffectiveIdentityLookupError,
    get_current_user,
    require_permission,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from core.services.crm_work_intake import deal_intake_sources
from modules.sales import invoice_owner_context as owner_v2
from modules.sales.access import DealAccess, get_deal_access, get_deal_access_for_user, scope_deals
from modules.sales.catalog_price_models import CatalogPriceVersionRow
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.catalog_price_store import snapshot as snapshot_catalog_price
from modules.sales.catalog_pricing import PriceContractError
from modules.sales.models import (
    CallDealCreationReceipt,
    Deal,
    DealDocument,
    DealItem,
    DealItemRequest,
)
from modules.sales.schemas import (
    DealItemOriginSelectionOut,
    OwnershipClaimV2In,
    OwnershipPreviewV2In,
)


class DealOwnership(Base):
    __tablename__ = "deal_ownership"
    __table_args__ = {"schema": "sales"}
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), primary_key=True)
    organization_id: Mapped[int] = mapped_column(Integer, index=True)
    snapshot: Mapped[dict] = mapped_column(JSON)
    evidence: Mapped[str] = mapped_column(String(1000))
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def immutable(*args):
    raise ValueError("Confirmed sales organization cannot be changed or deleted")


event.listen(DealOwnership, "before_update", immutable)
event.listen(DealOwnership, "before_delete", immutable)


class ClaimInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    expected_snapshot: dict
    evidence: str = Field(min_length=1, max_length=1000)


async def transaction(session=Depends(get_session)):
    try:
        yield session
        await session.commit()
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Concurrent sales organization assignment") from exc
    except ValueError as exc:
        await session.rollback()
        raise HTTPException(422, str(exc)) from exc
    except Exception:
        await session.rollback()
        raise


async def context(org_id: int, session=Depends(transaction, scope="function"), core=Depends(get_core), user=Depends(get_current_user)):
    if not is_package_allowed("sales", user.roles):
        raise HTTPException(403, "Sales access required")
    return await _chief_book_context(session, core, org_id, user)


async def invoice_review_context(
    org_id: int, session=Depends(transaction, scope="function"), core=Depends(get_core), user=Depends(get_current_user),
):
    book, _ = await _invoice_review_book(session, core, org_id, user)
    return book


async def _invoice_review_book(session, core, org_id, user):
    if not (is_package_allowed("sales", user.roles) or is_package_allowed("accounting", user.roles)):
        raise HTTPException(403, "Sales or Accounting access required")
    book = await _chief_book_context(session, core, org_id, user)
    user = await _current_book_user(session, user)
    if not (is_package_allowed("sales", user.roles) or is_package_allowed("accounting", user.roles)):
        raise HTTPException(403, "Sales or Accounting access required")
    return book, user


async def invoice_settlement_context(
    org_id: int, session=Depends(transaction, scope="function"), core=Depends(get_core), user=Depends(get_current_user),
):
    claimed_sales = is_package_allowed("sales", user.roles)
    (_, actor), current = await _invoice_review_book(session, core, org_id, user)
    sales_access = is_package_allowed("sales", current.roles)
    if ((current.keycloak_user_id or current.username) != actor or current.crm_restricted
            or current.local_status not in {None, "active"} or (claimed_sales and not sales_access)):
        raise HTTPException(403, "Current invoice settlement access required")
    access = await get_deal_access_for_user(session, current) if sales_access else None
    return session, actor, access


async def invoice_receipt_context(
    org_id: int, session=Depends(transaction, scope="function"), core=Depends(get_core), user=Depends(get_current_user),
):
    if not is_package_allowed("accounting", user.roles):
        raise HTTPException(403, "Accounting access required")
    _, actor = await _chief_book_context(session, core, org_id, user)
    user = await _current_book_user(session, user)
    if ((user.keycloak_user_id or user.username) != actor or user.crm_restricted
            or user.local_status not in {None, "active"}
            or not is_package_allowed("accounting", user.roles)):
        raise HTTPException(403, "Current Accounting access required")
    # Accounting-only chiefs are limited to verified incoming receipts in this book.
    access = await get_deal_access_for_user(session, user) if is_package_allowed("sales", user.roles) else None
    return session, actor, access


async def _current_book_user(session, user):
    try:
        if user.keycloak_user_id:
            return await resolve_effective_oidc_user(user, session)
        if get_settings().auth_mode == "dev":
            return await resolve_effective_dev_user(user, session)
    except EffectiveIdentityLookupError as exc:
        raise HTTPException(403, "Current staff access could not be verified") from exc
    return user


async def _chief_book_context(session, core, org_id, user):
    gateway = getattr(core.services, "accounting", None)
    if gateway is None:
        raise HTTPException(503, "Organization service is unavailable")
    actor = await gateway.source_owner_authority(session, org_id, user)
    return session, actor


async def snapshot(session, deal_id, access, *, refresh=False):
    deal_query = scope_deals(select(Deal).where(Deal.id == deal_id), access).with_for_update()
    if refresh:
        deal_query = deal_query.execution_options(populate_existing=True)
    deal = await session.scalar(deal_query)
    if deal is None:
        raise HTTPException(404, "Deal not found")
    document_query = select(DealDocument).where(DealDocument.deal_id == deal_id).order_by(DealDocument.id).with_for_update()
    if refresh:
        document_query = document_query.execution_options(populate_existing=True)
    documents = (await session.scalars(document_query)).all()
    return {"deal_id": deal.id, "number": deal.number, "counterparty": deal.counterparty,
            "owner_id": deal.owner_id,
            "documents": [{"id": d.id, "version": d.version, "number": d.number,
                           "kind": d.kind, "amount": str(d.amount), "content_sha256": d.content_sha256,
                           "superseded_by_id": d.superseded_by_id} for d in documents]}


async def _require_intake_org(session, deal_id: int, organization_id: int) -> None:
    sources = await deal_intake_sources(session)
    if sources.call:
        call_org = await session.scalar(select(CallDealCreationReceipt.organization_id).where(
            CallDealCreationReceipt.deal_id == deal_id,
        ))
        if call_org is not None and call_org != organization_id:
            raise HTTPException(409, "Сделка создана из звонка в другом юрлице.")
    if sources.direct:
        direct_org = await session.scalar(
            select(CrmDirectDealIntake.organization_id).where(CrmDirectDealIntake.deal_id == deal_id),
        )
        if direct_org is not None and direct_org != organization_id:
            raise HTTPException(409, "Сделка создана на доске другого юрлица.")
    if sources.lead:
        # Sales can commit the deterministic deal before the lead relay
        # writes its backlink. Protect confirmation in that window as well.
        foreign = await session.scalar(
            select(CrmWorkIntake.lead_id)
            .join(Deal, or_(
                CrmWorkIntake.deal_id == Deal.id,
                and_(CrmWorkIntake.deal_id.is_(None),
                     Deal.number == literal("CRM-LEAD-") + cast(CrmWorkIntake.lead_id, String)),
            ))
            .where(Deal.id == deal_id, CrmWorkIntake.organization_id != organization_id)
            .limit(1)
        )
        if foreign is not None:
            raise HTTPException(409, "Сделка принята в другом юрлице. Проверьте исходную заявку.")


async def _require_catalog_bindings_for_org(session, deal_id: int, organization_id: int) -> None:
    rows = (await session.execute(
        select(
            DealItem.sku_id, DealItem.unit_price, DealItem.catalog_price_version_id,
            DealItem.catalog_price_selected_on, CatalogPriceVersionRow, DealItem.origin_selection,
        )
        .outerjoin(CatalogPriceVersionRow,
                   CatalogPriceVersionRow.id == DealItem.catalog_price_version_id)
        .where(DealItem.deal_id == deal_id)
        .execution_options(populate_existing=True)
    )).all()
    for sku_id, unit_price, version_id, selected_on, row, raw_origin_selection in rows:
        if version_id is not None or selected_on is not None:
            if (version_id is None or selected_on is None or unit_price is not None or row is None
                    or row.id != version_id):
                raise HTTPException(409, "Deal catalog selection does not match assigned organization")
            try:
                version = snapshot_catalog_price(row)
            except (PriceContractError, ValueError, TypeError) as exc:
                raise HTTPException(409, "Deal catalog selection requires reconciliation") from exc
            if (version.organization_id != organization_id or version.sku_id != sku_id
                    or version.state != "active" or version.effective_from > selected_on
                    or version.gross_unit is None or version.vat_rate is None or version.vat_basis is None):
                raise HTTPException(409, "Deal catalog selection does not match assigned organization")
        if raw_origin_selection is not None:
            try:
                selection = DealItemOriginSelectionOut.model_validate(raw_origin_selection)
            except (ValueError, TypeError) as exc:
                raise HTTPException(409, "Deal origin selection requires reconciliation") from exc
            if (selection.snapshot.organization_id != organization_id
                    or selection.snapshot.sku_id != sku_id):
                raise HTTPException(409, "Deal origin selection does not match assigned organization")

    # Immutable append receipts remain readable after an item is cleared or deleted.
    # Do not let a later organization claim expose source facts from another book.
    receipt_results = (await session.scalars(select(DealItemRequest.result).where(
        DealItemRequest.deal_id == deal_id,
    ).execution_options(populate_existing=True))).all()
    for result in receipt_results:
        if not isinstance(result, dict) or "origin_selection" not in result:
            continue
        try:
            selection = DealItemOriginSelectionOut.model_validate(result["origin_selection"])
        except (ValueError, TypeError) as exc:
            raise HTTPException(409, "Deal origin receipt requires reconciliation") from exc
        if selection.snapshot.organization_id != organization_id:
            raise HTTPException(409, "Deal origin receipt does not match assigned organization")


router = APIRouter(tags=["Юрлица документов продаж"])


@router.get("/organizations/{org_id}/deals/{deal_id}/ownership-preview")
async def preview(org_id: int, deal_id: int, ctx=Depends(context), access: DealAccess = Depends(get_deal_access)):
    current = await snapshot(ctx[0], deal_id, access)
    owner = await ctx[0].get(DealOwnership, deal_id)
    if owner is not None and owner.organization_id != org_id:
        raise HTTPException(404, "Deal not found in this organization")
    return {"snapshot": current, "assigned": owner is not None}


@router.post("/organizations/{org_id}/deals/{deal_id}/ownership", status_code=201)
async def claim(org_id: int, deal_id: int, data: ClaimInput, ctx=Depends(context), access: DealAccess = Depends(get_deal_access)):
    session, actor = ctx
    current = await snapshot(session, deal_id, access)
    owner = await session.get(DealOwnership, deal_id)
    if owner is not None:
        if owner.organization_id != org_id:
            raise HTTPException(404, "Deal not found in this organization")
        if owner.snapshot != data.expected_snapshot or owner.evidence != data.evidence:
            raise HTTPException(409, "Ownership already confirmed with different evidence")
    else:
        if current != data.expected_snapshot:
            raise HTTPException(409, "Deal or documents changed; review again")
        await _require_intake_org(session, deal_id, org_id)
        await _require_catalog_bindings_for_org(session, deal_id, org_id)
        owner = DealOwnership(deal_id=deal_id, organization_id=org_id, snapshot=current, evidence=data.evidence, actor=actor)
        session.add(owner)
        await session.flush()
    return {"deal_id": owner.deal_id, "organization_id": owner.organization_id,
            "snapshot": owner.snapshot, "evidence": owner.evidence, "actor": owner.actor}


async def _lock_owner_v2(session, core, user, org_id, deal_id, context):
    await owner_v2.require_transaction(session)
    if context.organization_id != org_id:
        raise HTTPException(422, "Ownership context must match the route organization")
    return await owner_v2.lock_owner_context(
        session, core, user, deal_id, context,
        permission="sales.deal.read", chief=True, require_ownership=False,
    )


async def preview_ownership_v2(
    org_id: int, deal_id: int, data: OwnershipPreviewV2In,
    session=Depends(get_session), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")),
):
    try:
        with session.no_autoflush:
            locked = await _lock_owner_v2(session, core, user, org_id, deal_id, data.context)
            current = await snapshot(session, deal_id, locked.access, refresh=True)
            owner = await session.get(DealOwnership, deal_id, populate_existing=True)
            if owner is not None and owner.organization_id != org_id:
                raise HTTPException(404, "Deal not found in this organization")
            return owner_v2.private_response(data.context, {
                "result": {"snapshot": current, "assigned": owner is not None},
            })
    finally:
        await session.rollback()


async def claim_ownership_v2(
    org_id: int, deal_id: int, data: OwnershipClaimV2In,
    session=Depends(get_session), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")),
):
    try:
        with session.no_autoflush:
            locked = await _lock_owner_v2(session, core, user, org_id, deal_id, data.context)
            current = await snapshot(session, deal_id, locked.access, refresh=True)
            owner = await session.get(DealOwnership, deal_id, populate_existing=True)
            replayed = owner is not None
            if owner is not None:
                if owner.organization_id != org_id:
                    raise HTTPException(404, "Deal not found in this organization")
                if owner.snapshot != data.expected_snapshot or owner.evidence != data.evidence:
                    raise HTTPException(409, "Ownership already confirmed with different evidence")
            else:
                if current != data.expected_snapshot:
                    raise HTTPException(409, "Deal or documents changed; review again")
                await _require_intake_org(session, deal_id, org_id)
                await _require_catalog_bindings_for_org(session, deal_id, org_id)
                owner = DealOwnership(deal_id=deal_id, organization_id=org_id,
                                      snapshot=current, evidence=data.evidence, actor=locked.actor)
                session.add(owner)
                await session.flush()
            # Admission-only v2: existing immutable binding facts keep their old shape.
            rendered = owner_v2.private_response(data.context, {"result": {
                "deal_id": owner.deal_id, "organization_id": owner.organization_id,
                "snapshot": owner.snapshot, "evidence": owner.evidence, "actor": owner.actor,
            }}, status_code=201)
        if replayed:
            await session.rollback()
        else:
            await session.commit()
        return rendered
    except IntegrityError as exc:
        await session.rollback()
        raise HTTPException(409, "Concurrent sales organization assignment") from exc
    except BaseException:
        await session.rollback()
        raise


router.add_api_route(
    "/organizations/{org_id}/deals/{deal_id}/ownership-preview-v2", preview_ownership_v2,
    methods=["POST"], route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/organizations/{org_id}/deals/{deal_id}/ownership-v2", claim_ownership_v2,
    methods=["POST"], status_code=201, route_class_override=PrivateNoStoreRoute,
)
