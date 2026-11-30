"""Local invoice issuance: one original, exact ERP reserve and outbox transaction.

No 1C/legacy stock or global seller/buyer lookup. The immutable receipt is the
authority for local-issued source facts, not a client-supplied snapshot marker.
"""

import math
from contextlib import nullcontext
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Context, Decimal, InvalidOperation, localcontext

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy import JSON, DateTime, ForeignKey, Integer, String, event, func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.db.errors import TRANSACTION_RETRY_DETAIL, is_retryable_transaction_error
from core.domain.models import Counterparty, CounterpartyBranch, Sku, User
from core.services import sku_master
from core.services.auth import (
    EffectiveIdentityLookupError,
    has_permission,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from core.services.config import get_settings
from core.services.wms import origin_allocation_payload
from modules.sales import document_branding, documents
from modules.sales import invoice_owner_context as owner_v2
from modules.sales.access import get_deal_access_for_user, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.catalog_price_models import CatalogPriceVersionRow
from modules.sales.catalog_price_store import current_price
from modules.sales.catalog_price_store import snapshot as snapshot_catalog_price
from modules.sales.catalog_pricing import (
    PriceContractError,
    bind_price_version,
    calculate_gross_line,
)
from modules.sales.client_document_register import DealClientBinding
from modules.sales.crm_deal_rules import require_invoice_deal_rules
from modules.sales.customer_services import ensure_currency, prepare_service_quote
from modules.sales.models import CompanyBranding, Deal, DealDocument, DealItem
from modules.sales.origin_read_access import (
    capture_warehouse_name_plan,
    lock_warehouse_name_plan,
    require_warehouse_names,
    verify_warehouse_name_plan,
)
from modules.sales.schemas import (
    DealItemOriginMetadataRow,
    DealItemOriginSelectionOut,
    DocumentOut,
    InvoiceCatalogPrice,
    InvoiceFollowUpV3In,
    InvoiceIssuanceReconcileIn,
    InvoiceIssuanceV2In,
    InvoiceIssuanceV3In,
    InvoiceIssuanceV3Out,
    InvoiceIssuanceV3ReconcileOut,
    InvoiceIssuanceV3ResultOut,
)
from modules.wms.models import WarehouseDirectory

MODE = "erp_issuance_v1"


class InvoiceIssuanceReceipt(Base):
    __tablename__ = "invoice_issuance_receipt"
    __table_args__ = {"schema": "sales"}
    document_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal_document.id"), primary_key=True, autoincrement=False
    )
    deal_id: Mapped[int] = mapped_column(Integer)
    organization_id: Mapped[int] = mapped_column(Integer)
    document_version: Mapped[int] = mapped_column(Integer)
    content_sha256: Mapped[str] = mapped_column(String(64))
    snapshot_digest: Mapped[str] = mapped_column(String(64))
    reservation_digest: Mapped[str | None] = mapped_column(String(64))
    request_key: Mapped[str] = mapped_column(String(64), unique=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    response: Mapped[dict] = mapped_column(JSON)
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class InvoiceLateReservationReceipt(Base):
    """Separate proof of a later reserve; the issuance receipt remains unchanged."""
    __tablename__ = "invoice_late_reservation_receipt"
    __table_args__ = {"schema": "sales"}
    document_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"), primary_key=True, autoincrement=False)
    organization_id: Mapped[int] = mapped_column(Integer)
    document_version: Mapped[int] = mapped_column(Integer)
    content_sha256: Mapped[str] = mapped_column(String(64))
    issuance_snapshot_digest: Mapped[str] = mapped_column(String(64))
    request_key: Mapped[str] = mapped_column(String(64), unique=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    reservation_digest: Mapped[str] = mapped_column(String(64))
    response: Mapped[dict] = mapped_column(JSON)
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def immutable_receipt(*args):
    raise ValueError("Invoice issuance receipt is immutable")


event.listen(InvoiceIssuanceReceipt, "before_update", immutable_receipt)
event.listen(InvoiceIssuanceReceipt, "before_delete", immutable_receipt)
event.listen(InvoiceLateReservationReceipt, "before_update", immutable_receipt)
event.listen(InvoiceLateReservationReceipt, "before_delete", immutable_receipt)


async def effective_reservation_digest(session, doc, receipt):
    if doc.reserve_mode != "on_order":
        return receipt.reservation_digest
    later = await session.get(InvoiceLateReservationReceipt, doc.id)
    if later is None:
        return None
    if (later.organization_id != receipt.organization_id or later.document_version != doc.version
            or later.content_sha256 != doc.content_sha256 or later.issuance_snapshot_digest != receipt.snapshot_digest):
        raise ValueError("Later reservation does not match the immutable invoice")
    return later.reservation_digest


def receipt_anchor(receipt):
    return {
        "document_id": receipt.document_id,
        "request_key": receipt.request_key,
        "request_hash": receipt.request_hash,
        "snapshot_digest": receipt.snapshot_digest,
    }


async def verified_receipt(session, doc, organization_id):
    if doc is None:
        raise ValueError("Issued document is missing")
    receipt = await session.get(InvoiceIssuanceReceipt, doc.id)
    return verified_receipt_values(doc, organization_id, receipt)


def verified_receipt_values(doc, organization_id, receipt):
    """Shared immutable-original check for async services and ORM guards."""
    if doc is None:
        raise ValueError("Issued document is missing")
    marker = isinstance(doc.snapshot_json, dict) and doc.snapshot_json.get("issuance_mode") == MODE
    if receipt is None:
        if marker or doc.status == "issued":
            raise ValueError("Local issued invoice requires its persisted issuance receipt")
        return None
    if (
        receipt.organization_id != organization_id
        or doc.reserve_mode not in {"stock", "on_order", "service"}
        or (doc.reserve_mode != "stock" and receipt.reservation_digest is not None)
        or (doc.reserve_mode == "stock" and not receipt.reservation_digest)
        or receipt.deal_id != doc.deal_id
        or receipt.document_id != doc.id
        or receipt.document_version != doc.version
        or not marker
        or not doc.issued_at
        or doc.issued_by != receipt.actor
        or receipt.content_sha256 != doc.content_sha256
        or documents.digest(doc.original_html) != receipt.content_sha256
        or documents.digest(doc.snapshot_json) != receipt.snapshot_digest
        or doc.snapshot_json.get("document_id") != doc.id
        or doc.snapshot_json.get("organization_id") != organization_id
        or doc.snapshot_json.get("version") != doc.version
        or Decimal(doc.snapshot_json["amount"]) != doc.amount
    ):
        raise ValueError("Invoice issuance receipt does not match the immutable original")
    return receipt


def unreserved_issuance_anchor(doc, organization_id, receipt):
    verified_receipt_values(doc, organization_id, receipt)
    if (receipt is None or doc.reserve_mode not in {"on_order", "service"} or doc.reserve_status != "unreserved"
            or doc.snapshot_json.get("reserve_mode") != doc.reserve_mode
            or receipt.reservation_digest is not None):
        raise ValueError("Cancellation requires a genuine unreserved ERP original")
    response = receipt.response
    original = response.get("document") if isinstance(response, dict) else None
    if (not isinstance(original, dict) or response.get("status") != "issued"
            or type(response.get("organization_id")) is not int
            or type(response.get("document_version")) is not int
            or type(original.get("id")) is not int or type(original.get("version")) is not int
            or response.get("organization_id") != organization_id
            or response.get("document_version") != doc.version
            or response.get("content_sha256") != doc.content_sha256
            or "reservation_digest" not in response or response["reservation_digest"] is not None
            or original.get("id") != doc.id or original.get("version") != doc.version
            or original.get("content_sha256") != doc.content_sha256
            or original.get("status") != "issued" or original.get("kind") != "invoice"
            or original.get("reserve_status") != "unreserved" or original.get("reserve_mode") != doc.reserve_mode):
        raise ValueError("Initial unreserved issuance response requires reconciliation")
    return receipt_anchor(receipt)


async def is_erp_invoice(session, doc):
    # This is a conservative lifecycle guard, not an authorization decision.
    return (
        doc.status == "issued"
        or (isinstance(doc.snapshot_json, dict) and doc.snapshot_json.get("issuance_mode") == MODE)
        or await session.get(InvoiceIssuanceReceipt, doc.id) is not None
    )


def service(core, name, method):
    value = getattr(core.services, name, None)
    if not callable(getattr(value, method, None)):
        raise HTTPException(503, f"Required invoice service is unavailable: {name}.{method}")
    return value


async def lock_context(session, core, user, access, deal_id, org, *, read_lock=False):
    actor = await service(core, "accounting", "source_member").source_member(session, org, user)
    await visible_deal_or_404(session, deal_id, access)
    if read_lock:
        await session.scalar(
            select(Deal).where(Deal.id == deal_id).with_for_update()
            .execution_options(populate_existing=True)
        )
    else:
        await documents.lock_deal(session, deal_id)
    auth_mode = get_settings().auth_mode
    if auth_mode == "oidc":
        if not getattr(user, "keycloak_user_id", None):
            raise HTTPException(403, "Current sales identity could not be verified")
        identity_filter = User.keycloak_user_id == user.keycloak_user_id
        resolve_identity = resolve_effective_oidc_user
    elif auth_mode == "dev":
        if not getattr(user, "username", None) or user.username == "anonymous":
            raise HTTPException(403, "Current sales identity could not be verified")
        identity_filter = User.username == user.username
        resolve_identity = resolve_effective_dev_user
    else:
        raise HTTPException(403, "Current sales identity could not be verified")
    # Refresh the persisted Sales identity only after the organization and Deal
    # locks. The resolver also preserves the established unlinked dev-super path.
    await session.scalar(
        select(User).where(identity_filter).with_for_update()
        .execution_options(populate_existing=True)
    )
    try:
        effective_user = await resolve_identity(user, session)
    except EffectiveIdentityLookupError as exc:
        raise HTTPException(403, "Current sales identity could not be verified") from exc
    if not has_permission(core, effective_user, "sales.deal.write"):
        raise HTTPException(403, "Недостаточно прав: sales.deal.write")
    fresh_access = await get_deal_access_for_user(session, effective_user)
    deal = await visible_deal_or_404(session, deal_id, fresh_access)
    await session.refresh(deal)
    owner = await session.get(DealOwnership, deal_id)
    if owner is None or owner.organization_id != org:
        raise HTTPException(409, "Confirm exact deal organization ownership before issuing")
    return deal, actor


async def _verify_current_origin_group(session, core, organization_id, sku, group, warehouse_scope=None):
    if (
        warehouse_scope is None
        or warehouse_scope.warehouse_ids is None
        or warehouse_scope.warehouse_names is None
        or group.warehouse_id not in warehouse_scope.warehouse_ids
        or group.warehouse not in warehouse_scope.warehouse_names
    ):
        raise HTTPException(403, "Нет доступа к выбранному складу")
    selected_scope = await service(
        core, "wms_reservations", "restrict_warehouse_access_scope",
    ).restrict_warehouse_access_scope(
        session, warehouse_scope, [group.warehouse_id], "read",
    )
    if (selected_scope.warehouse_ids != (group.warehouse_id,)
            or selected_scope.warehouse_names != (group.warehouse,)):
        raise HTTPException(403, "Нет доступа к выбранному складу")
    gateway = service(core, "wms_reservations", "catalog_origin_choices")
    projection = await gateway.catalog_origin_choices(
        session, organization_id, group.warehouse_id, group.warehouse, sku.id, sku.code,
        include_origin_metadata=True, selected_scope=selected_scope, access_action="read",
    )
    if (not isinstance(projection, dict) or set(projection) != {"origin_choices", "origin_metadata"}
            or not isinstance(projection["origin_choices"], dict)
            or not isinstance(projection["origin_metadata"], dict)):
        raise HTTPException(409, "Saved source selection requires reconciliation")
    choices, metadata = projection["origin_choices"], projection["origin_metadata"]
    digest = choices.get("digest")
    if (set(choices) != {"schema_version", "organization_id", "warehouse_id", "warehouse", "sku_id",
                         "sku_code", "policy", "certified", "choices", "digest"}
            or choices["schema_version"] != 1 or choices["organization_id"] != organization_id
            or choices["warehouse_id"] != group.warehouse_id or choices["warehouse"] != group.warehouse
            or choices["sku_id"] != sku.id or choices["sku_code"] != sku.code
            or choices["policy"] != "receipt_bound_v1" or choices["certified"] is not True
            or not isinstance(digest, str) or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or not isinstance(choices["choices"], list)):
        raise HTTPException(409, "Saved source selection is no longer available")
    accounting = service(core, "accounting", "verify_warehouse_snapshot")
    verified = await accounting.verify_warehouse_snapshot(session, organization_id, {
        "warehouse_id": group.warehouse_id,
        "warehouse": group.warehouse,
        "warehouse_title": group.warehouse_title,
    })
    if (verified.id != group.warehouse_id or verified.name != group.warehouse
            or verified.title != group.warehouse_title):
        raise HTTPException(409, "Saved source warehouse changed; reselect sources")
    if (set(metadata) != {"schema_version", "origin_choices_digest", "rows"}
            or metadata["schema_version"] != 1 or metadata["origin_choices_digest"] != digest
            or not isinstance(metadata["rows"], list)):
        raise HTTPException(409, "Saved source metadata requires reconciliation")
    available = {}
    for row in choices["choices"]:
        if (not isinstance(row, dict) or set(row) != {"source_movement_id", "receipt_line_id", "free"}
                or type(row["source_movement_id"]) is not int
                or not 0 < row["source_movement_id"] <= 2147483647
                or type(row["receipt_line_id"]) is not int
                or not 0 < row["receipt_line_id"] <= 2147483647
                or not isinstance(row["free"], str)):
            raise HTTPException(409, "Saved source choices require reconciliation")
        try:
            free = Decimal(row["free"])
        except (InvalidOperation, ValueError) as exc:
            raise HTTPException(409, "Saved source choices require reconciliation") from exc
        source_id = row["source_movement_id"]
        if (source_id in available or not free.is_finite() or free < 0
                or free >= Decimal("1000000000000") or free != free.quantize(Decimal("0.01"))):
            raise HTTPException(409, "Saved source choices require reconciliation")
        available[source_id] = (row["receipt_line_id"], free)
    current_metadata = {}
    for raw in metadata["rows"]:
        try:
            fact = DealItemOriginMetadataRow.model_validate(raw)
        except ValidationError as exc:
            raise HTTPException(409, "Saved source metadata requires reconciliation") from exc
        pair = (fact.source_movement_id, fact.receipt_line_id)
        if pair in current_metadata:
            raise HTTPException(409, "Saved source metadata is ambiguous")
        current_metadata[pair] = fact.model_dump(mode="json")
    if {(movement_id, line_id) for movement_id, (line_id, _free) in available.items()} != set(current_metadata):
        raise HTTPException(409, "Saved source metadata requires reconciliation")
    saved_metadata = {
        (row.source_movement_id, row.receipt_line_id): row.model_dump(mode="json")
        for row in group.metadata_rows
    }
    if set(saved_metadata) != set((row.source_movement_id, row.receipt_line_id) for row in group.origin_slices):
        raise HTTPException(409, "Saved source metadata requires reconciliation")
    for source_slice in group.origin_slices:
        pair = (source_slice.source_movement_id, source_slice.receipt_line_id)
        current = available.get(source_slice.source_movement_id)
        if (current is None or current[0] != source_slice.receipt_line_id
                or Decimal(source_slice.qty) > current[1]
                or current_metadata.get(pair) != saved_metadata.get(pair)):
            raise HTTPException(409, "Saved source changed or no longer has enough free quantity")


async def require_replacement_source(session, doc, organization_id):
    """A replacement can follow only an exact, completed ERP cancellation."""
    if doc.supersedes_id is None:
        return
    old = await session.scalar(select(DealDocument).where(
        DealDocument.id == doc.supersedes_id,
    ).with_for_update().execution_options(populate_existing=True))
    if (old is None or old.deal_id != doc.deal_id or old.kind != "invoice"
            or old.status != "cancelled"
            or old.superseded_by_id is not None):
        raise HTTPException(409, "Cancel and reconcile the original invoice before replacement")
    from modules.sales.invoice_cancellation import (
        InvoiceCancellationReceipt,
        orm_cancellation_receipt,
    )

    cancellation = await session.scalar(select(InvoiceCancellationReceipt).where(
        InvoiceCancellationReceipt.document_id == old.id,
    ))
    if cancellation is None or cancellation.organization_id != organization_id:
        raise HTTPException(409, "Original invoice has no exact cancellation receipt")
    try:
        if await verified_receipt(session, old, organization_id) is None:
            raise ValueError("Original invoice has no ERP issuance receipt")
        confirmed = await session.run_sync(
            lambda sync: orm_cancellation_receipt(sync.connection(), old)
        )
    except (ValueError, KeyError, TypeError, HTTPException) as exc:
        raise HTTPException(409, "Original invoice cancellation requires reconciliation") from exc
    if not confirmed:
        raise HTTPException(409, "Original invoice release requires reconciliation")
    return old


async def frozen_invoice_item_ids(session, doc, organization_id):
    try:
        receipt = await verified_receipt(session, doc, organization_id)
        lines = doc.snapshot_json.get("lines") if receipt else None
        if not isinstance(lines, list) or not lines or any(not isinstance(line, dict) for line in lines):
            raise ValueError("Missing invoice lines")
        ids = [line["item_id"] for line in lines if line.get("line_kind") != "service"]
        if any(type(item_id) is not int or item_id <= 0 for item_id in ids) or len(ids) != len(set(ids)):
            raise ValueError("Invalid invoice item identities")
        return set(ids)
    except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
        raise HTTPException(409, f"Сверьте строки исходного счёта {doc.number}") from exc


async def require_unclaimed_invoice_items(session, deal_id, organization_id, item_ids, *, draft, replaced):
    prior = (await session.scalars(
        select(DealDocument)
        .where(DealDocument.deal_id == deal_id, DealDocument.kind == "invoice")
        .order_by(DealDocument.id)
        .execution_options(populate_existing=True)
    )).all()
    originals = {
        doc.id: doc for doc in prior
        if doc.status not in {"draft", "rejected"} or doc.original_html is not None or doc.issued_at is not None
    }
    if draft is None and not originals:
        raise HTTPException(409, "Сначала выпустите основной счёт")

    # Only direct ancestors of the replacement may hold the same item IDs.
    ancestors = set()
    source = replaced
    while source is not None:
        ancestors.add(source.id)
        if source.supersedes_id is None:
            break
        previous = originals.get(source.supersedes_id)
        if (previous is None or previous.id in ancestors or previous.version >= source.version
                or previous.superseded_by_id != source.id):
            raise HTTPException(409, f"Сверьте цепочку версий счёта {source.number}")
        source = previous

    for doc in originals.values():
        if doc.id in ancestors or (draft is not None and doc.id == draft.id):
            continue
        # Cancellation keeps the lines attached to the original. A linked
        # replacement can reuse them after the exact cancellation is verified.
        if item_ids & await frozen_invoice_item_ids(session, doc, organization_id):
            raise HTTPException(409, f"Позиции уже включены в счёт {doc.number}")


async def _stock_scope_before_sku(session, core, organization_id, base_scope, allocations):
    """Discover the complete current allowed set without taking directory/SKU locks."""
    if base_scope is None:
        if allocations is not None:
            raise HTTPException(403, "Нет доступа к выбранному складу")
        return None, ()
    names = None if allocations is None else sorted({row.warehouse for row in allocations})
    statement = select(WarehouseDirectory.id).where(
        WarehouseDirectory.organization_id == organization_id,
        WarehouseDirectory.is_active.is_(True),
    ).order_by(WarehouseDirectory.id)
    if names is not None:
        statement = statement.where(WarehouseDirectory.name.in_(names))
    ids = (await session.scalars(statement)).all()
    narrowed = await service(core, "wms_reservations", "restrict_warehouse_access_scope").restrict_warehouse_access_scope(
        session, base_scope, ids, "reserve" if allocations is not None else "read",
    )
    pairs = tuple(sorted(zip(narrowed.warehouse_ids or (), narrowed.warehouse_names or (), strict=True)))
    if names is not None and {name for _id, name in pairs} != set(names):
        raise HTTPException(403, "Нет доступа к выбранному складу")
    return narrowed, pairs


async def candidate(session, core, user, deal, data, doc_id=None, warehouse_scope=None):
    doc = None
    replaced = None
    if doc_id is not None:
        if data.additional:
            raise HTTPException(422, "Дополнительный счёт оформляется отдельно от существующего")
        doc = await session.scalar(
            select(DealDocument)
            .where(DealDocument.id == doc_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if doc is None or doc.deal_id != deal.id or doc.kind != "invoice":
            raise HTTPException(404, "Invoice draft not found")
        if doc.status != "draft" or doc.original_html:
            raise HTTPException(409, "Only an uncaptured invoice draft can be issued")
        if doc.reserve_mode != data.reserve_mode:
            raise HTTPException(409, "Draft supply mode changed; reopen its exact version")
        replaced = await require_replacement_source(session, doc, data.organization_id)
    elif not data.additional:
        if await session.scalar(
            select(DealDocument.id).where(
                DealDocument.deal_id == deal.id, DealDocument.kind == "invoice"
            )
        ):
            raise HTTPException(409, "Invoice already exists; replacement is a separate operation")
    binding = await session.get(DealClientBinding, deal.id)
    if binding is None or binding.organization_id != data.organization_id:
        raise HTTPException(409, "Confirm the exact client binding for this organization")
    buyer = await session.scalar(
        select(Counterparty)
        .where(Counterparty.id == binding.counterparty_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if buyer is None or not buyer.is_active or buyer.merged_into_id is not None:
        raise HTTPException(409, "Buyer must be an active, unmerged bound client")
    from modules.sales.party_identity import validate_crm_document_buyer

    await validate_crm_document_buyer(session, deal, buyer)
    if deal.counterparty_id is not None and deal.counterparty_id != buyer.id:
        raise HTTPException(409, "Selected CRM party differs from the confirmed invoice buyer")
    branch = None
    if deal.branch_id is not None:
        branch = await session.scalar(select(CounterpartyBranch).where(
            CounterpartyBranch.id == deal.branch_id,
        ).with_for_update().execution_options(populate_existing=True))
        if branch is None or not branch.is_active or branch.legal_entity_id != buyer.id:
            raise HTTPException(409, "Selected branch does not belong to the active invoice buyer")
    seller = await service(core, "accounting", "invoice_seller").invoice_seller(
        session, data.organization_id, user, on=data.document_date, currency=data.currency
    )
    if (
        seller["organization_id"] != data.organization_id
        or seller["seller"]["currency"] != data.currency
    ):
        raise HTTPException(409, "Seller identity/currency does not match")
    buyer_facts = {
        "counterparty_id": buyer.id,
        "revision": buyer.revision,
        "name": buyer.legal_name or buyer.name,
        "display_name": buyer.display_name or buyer.name,
        "branch": ({"id": branch.id, "revision": branch.revision,
                    "legal_entity_id": branch.legal_entity_id, "name": branch.name,
                    "address": branch.address, "tax_mode": branch.tax_mode,
                    "portal_branch_code": branch.portal_branch_code} if branch else None),
        "unp": buyer.unp,
        "requisites": buyer.requisites or {},
    }
    buyer_facts["requisites_digest"] = documents.digest(buyer_facts)
    pricing = {row.item_id: row for row in data.pricing}
    item_ids = set(pricing)
    item_query = select(DealItem, Sku).outerjoin(Sku, Sku.id == DealItem.sku_id).where(DealItem.deal_id == deal.id)
    if data.additional:
        item_query = item_query.where(DealItem.id.in_(item_ids))
    elif replaced is not None:
        if await frozen_invoice_item_ids(session, replaced, data.organization_id) != item_ids:
            raise HTTPException(422, "Цены должны точно соответствовать строкам исходного счёта")
        original_services = {line["service_id"]: line["qty"] for line in replaced.snapshot_json["lines"]
                             if line.get("line_kind") == "service"}
        if original_services != {line.service_id: line.quantity for line in data.service_lines}:
            raise HTTPException(422, "Услуги и их количество должны совпадать с исходным счётом")
        item_query = item_query.where(DealItem.id.in_(item_ids))
    rows = (
        await session.execute(
            item_query
            .order_by(DealItem.id)
            .with_for_update(of=DealItem)
            .execution_options(populate_existing=True)
        )
    ).all()
    if {item.id for item, _ in rows} != item_ids:
        if data.additional or replaced is not None:
            raise HTTPException(422, "Укажите действующие строки этого счёта в сделке")
        if data.reserve_mode == "service":
            raise HTTPException(422, "В сделке есть товары. Оформите счёт с товарными строками")
        raise HTTPException(422, "Укажите цены всех товарных позиций сделки")
    if data.service_lines and any(line.line_no > len(rows) for line in getattr(data, "allocations", ())):
        raise HTTPException(422, "Складской резерв оформляется только для товаров")
    if data.additional or doc is not None:
        await require_unclaimed_invoice_items(
            session, deal.id, data.organization_id, item_ids, draft=doc, replaced=replaced,
        )
    if data.additional and any(
        item.catalog_price_version_id is None or type(pricing[item.id]) is not InvoiceCatalogPrice for item, _ in rows
    ):
        raise HTTPException(409, "Выберите позиции и цены дополнительного счёта из каталога")
    catalog_mode = bool(data.service_lines) or any(type(price) is InvoiceCatalogPrice for price in data.pricing)
    mixed_mode = catalog_mode and any(type(price) is not InvoiceCatalogPrice for price in data.pricing)
    if catalog_mode:
        dialect = session.get_bind().dialect.name
        if dialect == "postgresql":
            isolation = await session.scalar(text("SHOW transaction_isolation"))
            if not isinstance(isolation, str) or isolation.lower() != "read committed":
                raise HTTPException(409, "Catalog-price invoice requires PostgreSQL READ COMMITTED")
        elif dialect != "sqlite":
            raise HTTPException(409, "Catalog-price invoice requires a verified transaction isolation")
    bound_items = [item for item, _ in rows if item.catalog_price_version_id is not None]
    if any(type(pricing[item.id]) is not InvoiceCatalogPrice for item in bound_items):
        raise HTTPException(409, "A catalog-bound deal item cannot be issued with a NET price")
    saved_versions = {}
    if bound_items:
        version_ids = {item.catalog_price_version_id for item in bound_items}
        version_rows = (await session.scalars(select(CatalogPriceVersionRow).where(
            CatalogPriceVersionRow.id.in_(version_ids),
        ).execution_options(populate_existing=True))).all()
        try:
            saved_versions = {row.id: snapshot_catalog_price(row) for row in version_rows}
        except PriceContractError as exc:
            raise HTTPException(409, "Saved catalog price requires reconciliation") from exc
        if set(saved_versions) != version_ids:
            raise HTTPException(409, "Saved catalog price requires reconciliation")
    name_plan = None
    stock_pairs = ()
    base_warehouse_scope = warehouse_scope
    allocations = getattr(data, "allocations", None)
    if data.reserve_mode == "stock":
        warehouse_scope, stock_pairs = await _stock_scope_before_sku(
            session, core, data.organization_id, base_warehouse_scope, allocations,
        )
        names = {name for _id, name in stock_pairs}
        directory_pairs = {(data.organization_id, warehouse_id) for warehouse_id, _name in stock_pairs}
        if allocations is not None:
            names.update(row.warehouse for row in allocations)
        for item, _sku in rows:
            if item.origin_selection is None:
                continue
            try:
                saved = DealItemOriginSelectionOut.model_validate(item.origin_selection)
            except (ValidationError, ValueError, TypeError) as exc:
                raise HTTPException(409, "Saved source selection requires reconciliation") from exc
            if saved.snapshot.organization_id != data.organization_id:
                raise HTTPException(409, "Saved source selection belongs to another organization")
            names.update(group.warehouse for group in saved.snapshot.warehouses)
            directory_pairs.update((data.organization_id, group.warehouse_id)
                                   for group in saved.snapshot.warehouses)
        name_plan = await capture_warehouse_name_plan(session, names, directory_pairs)
        await lock_warehouse_name_plan(session, name_plan)
        warehouse_scope, after_wait = await _stock_scope_before_sku(
            session, core, data.organization_id, base_warehouse_scope, allocations,
        )
        if after_wait != stock_pairs:
            raise HTTPException(409, "Доступные склады изменились; повторите предпросмотр")
    sku_ids = {item.sku_id for item, _ in rows}
    locked_skus = (
        await session.scalars(
            select(Sku)
            .where(Sku.id.in_(sku_ids))
            .order_by(Sku.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    ).all()
    skus = {sku.id: sku for sku in locked_skus}
    if data.reserve_mode == "stock":
        await verify_warehouse_name_plan(session, name_plan, lock=True, write=True)
        warehouse_scope, after_sku = await _stock_scope_before_sku(
            session, core, data.organization_id, base_warehouse_scope, allocations,
        )
        if after_sku != stock_pairs:
            raise HTTPException(409, "Доступные склады изменились; повторите предпросмотр")
        # Passing the captured set prevents a preview-without-allocations from
        # discovering and locking a new name after the global SKU locks.
        warehouse_names = sorted(name for _id, name in stock_pairs)
        require_warehouse_names(name_plan, warehouse_names)
        if warehouse_scope is None:
            if allocations is not None:
                raise HTTPException(403, "Нет доступа к выбранному складу")
        elif warehouse_names or allocations is not None:
            warehouse_scope = await service(
                core, "wms_reservations", "invoice_warehouse_access_scope",
            ).invoice_warehouse_access_scope(
                session, data.organization_id, warehouse_scope,
                warehouse_names=warehouse_names,
                action="reserve" if allocations is not None else "read",
            )
            if (allocations is not None
                    and (warehouse_scope is None or warehouse_scope.warehouse_ids is None
                         or set(warehouse_scope.warehouse_names or ()) != set(warehouse_names))):
                raise HTTPException(403, "Нет доступа к выбранному складу")
    lines = []
    origin_checks = []
    for line_no, (item, _) in enumerate(rows, 1):
        sku = skus.get(item.sku_id)
        if (
            sku is None
            or not sku.code
            or not sku.is_active
            or not item.qty.is_finite()
            or item.qty <= 0
            or item.qty >= Decimal("1000000000000")
        ):
            raise HTTPException(
                422, "Invoice goods require an active exact SKU and positive two-place quantity"
            )
        if not sku_master.has_explicit_unit(sku.unit):
            raise HTTPException(
                422,
                f"Товар {sku.code}: единица измерения не указана; заполните карточку SKU и повторите предпросмотр",
            )
        if catalog_mode:
            try:
                with localcontext(Context(prec=40, rounding=ROUND_HALF_UP)):
                    exact_qty = item.qty.quantize(Decimal(".01"), rounding=ROUND_HALF_UP)
            except InvalidOperation:
                exact_qty = None
            quantity_valid = exact_qty is not None and exact_qty == item.qty
            qty_text = format(exact_qty, ".2f") if quantity_valid else None
        else:
            quantity_valid = item.qty == item.qty.quantize(Decimal(".01"))
            qty_text = format(item.qty, ".2f")
        if not quantity_valid:
            raise HTTPException(
                422, "Invoice goods require an active exact SKU and positive two-place quantity"
            )
        price = pricing[item.id]
        common_line = {
            "line_no": line_no,
            "item_id": item.id,
            "sku_id": sku.id,
            "sku_code": sku.code,
            "name": sku.title,
            "unit": sku.unit,
            **documents.current_sku_master_fields(sku),
            **documents.current_sku_physical_fields(sku, item.qty),
            "qty": qty_text,
        }
        try:
            gtin = sku_master.confirmed_edi_gtin(sku.attributes, sku.unit)
        except ValueError as exc:
            raise HTTPException(422, f"Товар {sku.code}: {exc}") from exc
        if gtin is not None:
            common_line["edi_gtin"] = gtin
        if data.reserve_mode == "stock" and item.origin_selection is not None:
            try:
                selection = DealItemOriginSelectionOut.model_validate(item.origin_selection)
            except (ValidationError, ValueError, TypeError) as exc:
                raise HTTPException(409, "Saved source selection requires reconciliation") from exc
            snapshot = selection.snapshot
            if (
                selection.state != "selected"
                or snapshot.organization_id != data.organization_id
                or snapshot.sku_id != sku.id
                or snapshot.sku_code != sku.code
                or snapshot.qty != qty_text
            ):
                raise HTTPException(409, "Saved source selection is stale; select sources again")
            allocations = getattr(data, "allocations", None)
            if allocations is not None:
                matching = [row for row in allocations if row.line_no == line_no]
                allocations_by_warehouse = {row.warehouse: row for row in matching}
                if (len(matching) != len(snapshot.warehouses)
                        or len(allocations_by_warehouse) != len(matching)
                        or set(allocations_by_warehouse) != {row.warehouse for row in snapshot.warehouses}):
                    raise HTTPException(409, "Invoice allocation differs from the saved source selection")
                for group in snapshot.warehouses:
                    allocation = allocations_by_warehouse[group.warehouse]
                    selected_slices = sorted(
                        (row.source_movement_id, row.receipt_line_id, row.qty)
                        for row in group.origin_slices
                    )
                    allocated_slices = sorted(
                        (row.source_movement_id, row.receipt_line_id, row.qty)
                        for row in (allocation.origin_slices or [])
                    )
                    if (allocation.qty != group.qty or allocation.origin_slices is None
                            or allocated_slices != selected_slices):
                        raise HTTPException(409, "Invoice allocation differs from the saved source selection")
            origin_checks.extend(
                (group.warehouse, group.warehouse_id, item.id, sku, group)
                for group in snapshot.warehouses
            )
            # Stock issue captures this marker in the immutable snapshot. The WMS
            # reservation still revalidates exact source capacity in the same transaction.
            common_line.update({
                "origin_selection_version": 1,
                "origin_selection_digest": selection.selection_digest,
            })
        if type(price) is InvoiceCatalogPrice:
            try:
                if item.catalog_price_version_id is not None:
                    selected_on = item.catalog_price_selected_on
                    if selected_on is None or item.unit_price is not None:
                        raise PriceContractError("saved catalog selection is malformed")
                    version = saved_versions[item.catalog_price_version_id]
                    if (price.catalog_price_version_id != item.catalog_price_version_id
                            or price.catalog_price_digest != version.content_digest
                            or version.organization_id != data.organization_id
                            or version.sku_id != sku.id or version.currency != data.currency
                            or version.effective_from > data.document_date
                            or version.effective_from > selected_on or version.state != "active"):
                        raise PriceContractError("invoice selector does not match saved deal item selection")
                # A saved selection is provenance, not permission to issue a NEW
                # invoice with a superseded price. Issued replay never enters here.
                version = await current_price(
                    session, organization_id=data.organization_id, sku_id=sku.id,
                    currency=data.currency, on=data.document_date,
                )
                if version is None or version.state != "active":
                    raise PriceContractError("no active catalog price applies to this invoice")
                version = bind_price_version(
                    version, version_id=price.catalog_price_version_id,
                    content_digest=price.catalog_price_digest,
                )
            except PriceContractError as exc:
                raise HTTPException(409, "Catalog price changed or is unavailable; preview again") from exc
            if version.gross_unit is None or version.vat_rate is None or version.vat_basis is None:
                raise HTTPException(409, "Catalog price facts are incomplete; preview again")
            try:
                gross_line = calculate_gross_line(
                    quantity=qty_text, gross_unit=version.gross_unit, vat_rate=version.vat_rate,
                )
            except PriceContractError as exc:
                raise HTTPException(422, "Catalog invoice line exceeds supported monetary precision") from exc
            version_facts = {
                "id": version.id,
                "content_digest": version.content_digest,
                "revision": version.revision,
                "organization_id": version.organization_id,
                "sku_id": version.sku_id,
                "currency": version.currency,
                "effective_from": version.effective_from.isoformat(),
                "source_evidence": version.source_evidence,
            }
            if item.catalog_price_version_id is not None:
                common_line["catalog_price_selected_on"] = item.catalog_price_selected_on.isoformat()
            common_line.update({
                "gross_unit": version.gross_unit,
                "vat_rate": version.vat_rate,
                "vat_basis": version.vat_basis,
                "catalog_price_version": version_facts,
                "algorithm": gross_line.algorithm,
                "net": gross_line.net_line,
                "tax": gross_line.tax_line,
                "total": gross_line.gross_line,
                "currency": data.currency,
            })
        else:
            with localcontext(Context(prec=40, rounding=ROUND_HALF_UP)) if mixed_mode else nullcontext():
                net = (item.qty * Decimal(price.unit_price_net)).quantize(
                    Decimal(".01"), rounding=ROUND_HALF_UP
                )
                tax = (net * Decimal(price.vat_rate) / 100).quantize(
                    Decimal(".01"), rounding=ROUND_HALF_UP
                )
                common_line.update({
                    "price": price.unit_price_net,
                    "vat_rate": price.vat_rate,
                    "net": format(net, ".2f"),
                    "tax": format(tax, ".2f"),
                    "total": format(net + tax, ".2f"),
                    "currency": data.currency,
                })
        lines.append(common_line)
    if data.service_lines:
        await ensure_currency(session, data.currency)
    for selection in sorted(data.service_lines, key=lambda row: row.service_id):
        quote = await prepare_service_quote(
            session, data.organization_id, selection.service_id, currency=data.currency, as_of=data.document_date,
            quantity=selection.quantity, price_id=selection.price_id, price_digest=selection.price_digest,
        )
        card, price, totals = quote["service"], quote["price"], quote["amounts"]
        lines.append({
            "line_kind": "service", "line_no": len(lines) + 1, "service": card,
            "service_id": card["id"], "service_code": card["code"], "name": card["title"], "unit": card["unit_code"],
            "qty": selection.quantity, "currency": data.currency, "gross_unit": price["gross_unit"],
            "vat_rate": price["vat_rate"], "vat_basis": price["vat_basis"], "service_price_version": price,
            "net": totals["net_line"], "tax": totals["tax_line"], "total": totals["gross_line"],
            "algorithm": totals["algorithm"],
        })
    for _, _, _, selected_sku, group in sorted(origin_checks, key=lambda row: row[:3]):
        require_warehouse_names(name_plan, [group.warehouse])
        await _verify_current_origin_group(
            session, core, data.organization_id, selected_sku, group, warehouse_scope,
        )
    if catalog_mode:
        total_cents = sum(
            int(row["total"].split(".")[0]) * 100 + int(row["total"].split(".")[1])
            for row in lines
        )
        if total_cents >= 100_000_000_000_000:
            raise HTTPException(422, "Invoice amount exceeds supported precision")
        amount_text = f"{total_cents // 100}.{total_cents % 100:02d}"
    else:
        amount = sum((Decimal(row["total"]) for row in lines), Decimal("0"))
        if amount >= Decimal("1000000000000"):
            raise HTTPException(422, "Invoice amount exceeds supported precision")
        amount_text = format(amount, ".2f")
    basis = {
        "deal_id": deal.id,
        "deal_number": deal.number,
        "deal_title": deal.title,
        "document_id": doc_id,
        "document_version": doc.version if doc else 1,
        "organization_id": data.organization_id,
        "document_date": data.document_date.isoformat(),
        "valid_until": data.valid_until.isoformat(),
        "currency": data.currency,
        "seller_profile": {
            k: seller[k] for k in ("profile_id", "revision", "digest", "effective_from")
        },
        "seller": seller["seller"],
        "buyer": buyer_facts,
        "party": {
            "identity_status": "selected", "legal_entity_id": buyer.id,
            "legal_entity_revision": buyer.revision, "legal_name": buyer.legal_name,
            "display_name": buyer.display_name or buyer.name, "legal_entity_unp": buyer.unp,
            "branch_id": branch.id if branch else None,
            "branch_revision": branch.revision if branch else None,
            "branch_legal_entity_id": branch.legal_entity_id if branch else None,
            "branch_name": branch.name if branch else None,
            "branch_address": branch.address if branch else None,
            "branch_tax_mode": branch.tax_mode if branch else None,
            "portal_branch_code": branch.portal_branch_code if branch else None,
        },
        "lines": lines,
        "pricing_evidence": data.pricing_evidence,
        "amount": amount_text,
        "payment_terms": doc.payment_terms if doc else None,
        "delivery_terms": doc.delivery_terms if doc else None,
    }
    fixed_term = data.fixed_payment_term
    if fixed_term is None and doc is not None and doc.supersedes_id and doc.payment_terms:
        original = await session.get(DealDocument, doc.supersedes_id)
        if original and isinstance(original.snapshot_json, dict) and (
            original.snapshot_json.get("fixed_payment_term") and original.snapshot_json.get("payment_terms") == doc.payment_terms
        ):
            from modules.sales.schemas import FixedInvoicePaymentTerm

            try:
                if await verified_receipt(session, original, data.organization_id) is None:
                    raise ValueError("Missing original receipt")
                fixed_term = FixedInvoicePaymentTerm.model_validate(original.snapshot_json["fixed_payment_term"])
            except (ValueError, KeyError, TypeError, ArithmeticError):
                raise HTTPException(409, "Проверьте основание срока оплаты в предыдущей версии счёта") from None
    if fixed_term is not None:
        terms = fixed_term.payment_text()
        if basis["payment_terms"] and basis["payment_terms"] != terms:
            raise HTTPException(409, "В черновике уже указаны другие условия оплаты")
        basis["payment_terms"] = terms
        basis["fixed_payment_term"] = fixed_term.model_dump(mode="json")
    if catalog_mode:
        basis["price_mode"] = "mixed_v1" if mixed_mode else "catalog_gross_v1"
    if data.additional or (replaced is not None and replaced.snapshot_json.get("additional") is True):
        basis["additional"] = True
    # Preserve the historical stock preview hash.
    if data.reserve_mode != "stock":
        basis["reserve_mode"] = data.reserve_mode
    return {**basis, "basis_digest": documents.digest(basis)}, warehouse_scope


async def _lock_owner_v2(session, core, user, deal_id, data, context):
    with session.no_autoflush:
        await owner_v2.require_transaction(session)
        if data.organization_id != context.organization_id:
            raise HTTPException(422, "Invoice command and owner context must use the same organization")
        return await owner_v2.lock_owner_context(session, core, user, deal_id, context)


async def preview(session, core, user, access, deal_id, data, *, owner_context=None):
    try:
        if owner_context is None:
            deal, _ = await lock_context(session, core, user, access, deal_id, data.organization_id)
        else:
            locked = await _lock_owner_v2(session, core, user, deal_id, data, owner_context)
            deal, user, access = locked.deal, locked.user, locked.access
        await require_invoice_deal_rules(session, core, deal)
        base_warehouse_scope = None
        if data.reserve_mode == "stock":
            base_warehouse_scope = await service(
                core, "wms_reservations", "resolve_warehouse_access_scope",
            ).resolve_warehouse_access_scope(session, data.organization_id, user)
        prepared, warehouse_scope = await candidate(
            session, core, user, deal, data, data.document_id,
            warehouse_scope=base_warehouse_scope,
        )
        availability = None
        if data.reserve_mode == "stock":
            if warehouse_scope is None:
                availability = {
                    "organization_id": data.organization_id,
                    "source": "wms_physical",
                    "rows": [],
                    "basis_by_warehouse": {},
                }
            else:
                availability = await service(
                    core, "wms_reservations", "invoice_availability",
                ).invoice_availability(
                    session, data.organization_id,
                    sorted({row["sku_code"] for row in prepared["lines"] if row.get("sku_code")}),
                    warehouse_scope=warehouse_scope,
                )
        result = {**prepared, "reserve_mode": data.reserve_mode, "availability": availability}
        return owner_v2.private_response(owner_context, {"preview": result}) if owner_context else result
    finally:
        await session.rollback()


def canonical_request(deal_id, doc_id, data):
    request = data.model_dump(mode="json", exclude={"kind", "document_id"})
    # Existing immutable receipts were hashed without these new default fields.
    if request["reserve_mode"] == "stock":
        request.pop("reserve_mode")
        request.pop("unreserved_confirmed")
    request["pricing"] = sorted(request["pricing"], key=lambda row: row["item_id"])
    if "service_lines" in request:
        request["service_lines"].sort(key=lambda row: row["service_id"])
    request["allocations"] = sorted(
        [origin_allocation_payload(row, mode="json") for row in data.allocations],
        key=lambda row: (row["line_no"], row["warehouse"]),
    )
    return {"operation": "erp_invoice_issue", "deal_id": deal_id, "document_id": doc_id, **request}


def canonical_request_v2(deal_id, doc_id, data, context):
    return {"operation": "erp_invoice_issue_v2", "context": context.model_dump(mode="json"),
            "command": canonical_request(deal_id, doc_id, data)}


def canonical_request_v3(deal_id, source, doc_id, data, context, follow_up):
    return {
        "operation": "erp_invoice_issue_v3",
        "version": 3,
        "context": context.model_dump(mode="json"),
        "source": source,
        "document_id": doc_id,
        "command": canonical_request(deal_id, doc_id, data),
        "follow_up": None if follow_up is None else follow_up.model_dump(mode="json"),
    }


def _follow_up_due_utc(follow_up: InvoiceFollowUpV3In | None):
    if follow_up is None:
        return None
    try:
        return follow_up.at.astimezone(timezone.utc).replace(tzinfo=None)
    except (OverflowError, ValueError) as exc:
        raise HTTPException(422, "Follow-up due instant is outside the supported range") from exc


def _apply_follow_up_if_empty(deal, follow_up: InvoiceFollowUpV3In | None, due_utc):
    requested = None if follow_up is None else follow_up.model_dump(mode="json")
    if follow_up is None:
        return {"state": "not_requested", "requested": None}
    if deal.next_step not in (None, "") or deal.next_step_at is not None:
        return {"state": "preserved", "requested": requested}
    deal.next_step = follow_up.text
    deal.next_step_at = due_utc
    return {"state": "applied", "requested": requested}


def _v3_response_context(context):
    return owner_v2.response_context(context)


def _private_v3_issue_response(context, request_key, request_hash, result, *, status_code=200):
    payload = InvoiceIssuanceV3Out.model_validate({
        "version": 3,
        "context": _v3_response_context(context),
        "request_key": request_key,
        "request_hash": request_hash,
        "result": result,
    }).model_dump(mode="json")
    return JSONResponse(
        jsonable_encoder(payload), status_code=status_code,
        headers={"Cache-Control": "private, no-store"},
    )


def _private_v3_reconcile_response(context, request_key, request_hash, result):
    payload = InvoiceIssuanceV3ReconcileOut.model_validate({
        "version": 3,
        "context": _v3_response_context(context),
        "request_key": request_key,
        "request_hash": request_hash,
        **result,
    }).model_dump(mode="json")
    return JSONResponse(
        jsonable_encoder(payload), headers={"Cache-Control": "private, no-store"},
    )


def _v3_receipt_matches(doc, organization_id, receipt, follow_up):
    if not _reconciliation_response_matches(doc, organization_id, receipt):
        return False
    try:
        result = InvoiceIssuanceV3ResultOut.model_validate(receipt.response)
    except (ValidationError, TypeError, ValueError):
        return False
    requested = None if follow_up is None else follow_up.model_dump(mode="json")
    saved_request = None if result.follow_up.requested is None else result.follow_up.requested.model_dump(mode="json")
    state_matches = (
        result.follow_up.state == "not_requested" if follow_up is None
        else result.follow_up.state in {"applied", "preserved"}
    )
    return (
        saved_request == requested
        and state_matches
        and result.document.id == doc.id
        and result.organization_id == organization_id
        and result.document_version == receipt.document_version
        and result.content_sha256 == receipt.content_sha256
        and result.reservation_digest == receipt.reservation_digest
    )


def _reconciliation_response_matches(doc, organization_id, receipt):
    response = receipt.response
    original = response.get("document") if isinstance(response, dict) else None
    if not isinstance(original, dict):
        return False
    original_amount = original.get("amount")
    if type(original_amount) not in {int, float} or not math.isfinite(original_amount):
        return False
    return (
        response.get("status") == "issued"
        and type(response.get("organization_id")) is int
        and response["organization_id"] == organization_id
        and type(response.get("document_version")) is int
        and response["document_version"] == receipt.document_version == doc.version
        and response.get("content_sha256") == receipt.content_sha256 == doc.content_sha256
        and response.get("reservation_digest") == receipt.reservation_digest
        and response.get("replayed") is False
        and type(original.get("id")) is int
        and original["id"] == doc.id == receipt.document_id
        and original.get("kind") == "invoice"
        and original.get("status") == "issued"
        and original.get("original_state") == "issued"
        and original.get("content_sha256") == receipt.content_sha256
        and type(original.get("version")) is int
        and original["version"] == receipt.document_version
        and original.get("issued_at") == (doc.issued_at.isoformat() if doc.issued_at else None)
        and original.get("number") == doc.number == doc.snapshot_json.get("number")
        and original.get("reserve_mode") == doc.reserve_mode == doc.snapshot_json.get("reserve_mode", "stock")
        and original.get("reserve_status") == ("reserved" if receipt.reservation_digest else "unreserved")
        and original_amount == float(doc.amount)
    )


def _reconstructed_issuance_result(doc, receipt):
    """Return only issuance fields proven by the immutable snapshot and receipt."""
    reserve_mode = doc.snapshot_json.get("reserve_mode", "stock")
    return {
        "status": "issued",
        "organization_id": receipt.organization_id,
        "document_version": receipt.document_version,
        "content_sha256": receipt.content_sha256,
        "reservation_digest": receipt.reservation_digest,
        "replayed": False,
        "document": {
            "id": receipt.document_id,
            "kind": "invoice",
            "number": doc.snapshot_json["number"],
            "status": "issued",
            "amount": float(doc.amount),
            "reserve_status": "reserved" if receipt.reservation_digest else "unreserved",
            "reserve_mode": reserve_mode,
            "version": receipt.document_version,
            "original_state": "issued",
            "content_sha256": receipt.content_sha256,
            "issued_at": doc.issued_at.isoformat(),
        },
    }


async def reconcile(session, core, user, access, deal_id,
                    data: InvoiceIssuanceReconcileIn | InvoiceIssuanceV2In, *, owner_context=None):
    """Look up only the immutable result of one exact original issuance command."""
    command = data.command
    doc_id = data.document_id
    if (data.source == "create") != (doc_id is None):
        raise HTTPException(422, "Issuance source does not match the document identity")
    request_hash = documents.digest(canonical_request(deal_id, doc_id, command) if owner_context is None
                                    else canonical_request_v2(deal_id, doc_id, command, owner_context))
    try:
        with session.no_autoflush:
            if owner_context is not None:
                await _lock_owner_v2(session, core, user, deal_id, command, owner_context)
            else:
                dialect = session.get_bind().dialect.name
                if dialect == "postgresql":
                    isolation = await session.scalar(text("SHOW transaction_isolation"))
                    if not isinstance(isolation, str) or isolation.lower() != "read committed":
                        raise HTTPException(
                            409, "Invoice issuance reconciliation requires PostgreSQL READ COMMITTED",
                        )
                elif dialect != "sqlite":
                    raise HTTPException(
                        409, "Invoice issuance reconciliation requires a verified transaction isolation",
                    )
                await lock_context(session, core, user, access, deal_id, command.organization_id, read_lock=True)
            prior = await session.scalar(
                select(InvoiceIssuanceReceipt).where(
                    InvoiceIssuanceReceipt.request_key == command.request_key
                )
            )
            if prior is None:
                result = {"state": "not_observed", "receipt": None, "current_document": None}
                return owner_v2.private_response(owner_context, {
                    "request_key": command.request_key, "request_hash": request_hash, **result,
                }) if owner_context else result
            if (
                prior.request_key != command.request_key
                or prior.request_hash != request_hash
                or prior.organization_id != command.organization_id
                or prior.deal_id != deal_id
                or (doc_id is not None and prior.document_id != doc_id)
            ):
                raise HTTPException(409, "Issuance request requires reconciliation")
            doc = await session.scalar(
                select(DealDocument).where(
                    DealDocument.id == prior.document_id,
                    DealDocument.deal_id == deal_id,
                    DealDocument.kind == "invoice",
                ).with_for_update().execution_options(populate_existing=True)
            )
            try:
                verified = await verified_receipt(session, doc, command.organization_id)
            except (ValueError, KeyError, TypeError) as exc:
                raise HTTPException(409, "Issued receipt requires reconciliation") from exc
            if verified is None or not _reconciliation_response_matches(doc, command.organization_id, verified):
                raise HTTPException(409, "Issued receipt requires reconciliation")
            result = {
                "state": "found",
                "receipt": _reconstructed_issuance_result(doc, verified),
                "current_document": DocumentOut.model_validate(doc).model_dump(mode="json"),
            }
            return owner_v2.private_response(owner_context, {
                "request_key": command.request_key, "request_hash": request_hash, **result,
            }) if owner_context else result
    finally:
        # SELECT FOR UPDATE follows issuance's lock order, but this path never commits.
        await session.rollback()


async def reconcile_v3(session, core, user, access, deal_id, data: InvoiceIssuanceV3In):
    """Read-only, actor-scoped reconciliation of one exact invoice+follow-up command."""
    command = data.command
    doc_id = data.document_id
    request_hash = documents.digest(canonical_request_v3(
        deal_id, data.source, doc_id, command, data.context, data.follow_up,
    ))
    try:
        with session.no_autoflush:
            await _lock_owner_v2(session, core, user, deal_id, command, data.context)
            prior = await session.scalar(
                select(InvoiceIssuanceReceipt).where(
                    InvoiceIssuanceReceipt.request_key == command.request_key
                )
            )
            if prior is None:
                return _private_v3_reconcile_response(
                    data.context, command.request_key, request_hash,
                    {"state": "not_observed", "receipt": None, "current_document": None},
                )
            if (
                prior.request_key != command.request_key
                or prior.request_hash != request_hash
                or prior.organization_id != command.organization_id
                or prior.deal_id != deal_id
                or (doc_id is not None and prior.document_id != doc_id)
            ):
                raise HTTPException(409, "Issuance request requires reconciliation")
            doc = await session.scalar(
                select(DealDocument).where(
                    DealDocument.id == prior.document_id,
                    DealDocument.deal_id == deal_id,
                    DealDocument.kind == "invoice",
                ).with_for_update().execution_options(populate_existing=True)
            )
            try:
                verified = await verified_receipt(session, doc, command.organization_id)
            except (ValueError, KeyError, TypeError) as exc:
                raise HTTPException(409, "Issued receipt requires reconciliation") from exc
            if verified is None or not _v3_receipt_matches(
                doc, command.organization_id, verified, data.follow_up,
            ):
                raise HTTPException(409, "Issued V3 receipt requires reconciliation")
            return _private_v3_reconcile_response(
                data.context, command.request_key, request_hash, {
                    "state": "found",
                    "receipt": verified.response,
                    "current_document": DocumentOut.model_validate(doc).model_dump(mode="json"),
                },
            )
    finally:
        await session.rollback()


async def issue(session, core, user, access, deal_id, data, doc_id=None, *, owner_context=None,
                protocol_version=None, follow_up=None):
    if protocol_version is None:
        protocol_version = 2 if owner_context is not None else 1
    if (protocol_version not in {1, 2, 3}
            or (protocol_version == 1 and owner_context is not None)
            or (protocol_version in {2, 3} and owner_context is None)):
        raise ValueError("Invoice protocol version and owner context do not match")
    follow_up_due_utc = _follow_up_due_utc(follow_up) if protocol_version == 3 else None
    try:
        if owner_context is None:
            deal, actor = await lock_context(session, core, user, access, deal_id, data.organization_id)
        else:
            locked = await _lock_owner_v2(session, core, user, deal_id, data, owner_context)
            deal, actor, user, access = locked.deal, locked.actor, locked.user, locked.access
        if protocol_version == 3:
            request_hash = documents.digest(canonical_request_v3(
                deal_id, "create" if doc_id is None else "draft", doc_id,
                data, owner_context, follow_up,
            ))
        else:
            request_hash = documents.digest(canonical_request(deal_id, doc_id, data) if owner_context is None
                                            else canonical_request_v2(deal_id, doc_id, data, owner_context))
        prior = await session.scalar(
            select(InvoiceIssuanceReceipt).where(
                InvoiceIssuanceReceipt.request_key == data.request_key
            )
        )
        if prior is not None:
            if (
                prior.organization_id != data.organization_id
                or prior.deal_id != deal_id
                or prior.request_hash != request_hash
                or (doc_id is not None and prior.document_id != doc_id)
            ):
                raise HTTPException(409, "Issuance key already has a different request/scope")
            # /issue discovers the draft before waiting for the org/deal locks.
            # A competing issuer may have committed its original in that time.
            existing = await session.get(
                DealDocument, prior.document_id, populate_existing=True, with_for_update=True
            )
            try:
                await verified_receipt(session, existing, data.organization_id)
            except (ValueError, KeyError, TypeError) as exc:
                raise HTTPException(409, "Issued receipt requires reconciliation") from exc
            if protocol_version == 3:
                if not _v3_receipt_matches(existing, data.organization_id, prior, follow_up):
                    raise HTTPException(409, "Issued V3 receipt response requires reconciliation")
                rendered = _private_v3_issue_response(
                    owner_context, data.request_key, request_hash,
                    {**prior.response, "replayed": True},
                )
                await session.rollback()
                return rendered
            if owner_context is not None:
                if not _reconciliation_response_matches(existing, data.organization_id, prior):
                    raise HTTPException(409, "Issued receipt response requires reconciliation")
                rendered = owner_v2.private_response(owner_context, {
                    "request_key": data.request_key, "request_hash": request_hash,
                    "result": {**prior.response, "replayed": True},
                })
                await session.rollback()
                return rendered
            await session.commit()
            return {**prior.response, "replayed": True}
        if doc_id is not None and await session.get(InvoiceIssuanceReceipt, doc_id):
            raise HTTPException(409, "Invoice already issued; replay the original request key")
        await require_invoice_deal_rules(session, core, deal)
        base_warehouse_scope = None
        if data.reserve_mode == "stock":
            base_warehouse_scope = await service(
                core, "wms_reservations", "resolve_warehouse_access_scope",
            ).resolve_warehouse_access_scope(session, data.organization_id, user)
        from modules.sales.deal_loss import assert_not_pending
        await assert_not_pending(session, deal_id)
        prepared, warehouse_scope = await candidate(
            session, core, user, deal, data, doc_id,
            warehouse_scope=base_warehouse_scope,
        )
        if (
            prepared["basis_digest"] != data.expected_basis_digest
            or prepared["document_version"] != data.expected_document_version
        ):
            raise HTTPException(409, "Invoice sources changed; obtain and confirm a new preview")
        if data.reserve_mode == "stock" and not data.journal_complete:
            raise HTTPException(422, "Confirm the complete physical journal explicitly")
        gateway = service(core, "wms_reservations", "reserve_invoice") if data.reserve_mode == "stock" else None
        if doc_id is None:
            doc = DealDocument(
                deal_id=deal_id,
                kind="invoice",
                number=f"ERP-INV-{deal.id}",
                version=prepared["document_version"],
                status="draft",
            )
            session.add(doc)
            await session.flush()
            doc.number = f"ERP-INV-{doc.id}"
        else:
            doc = await session.get(DealDocument, doc_id)
        # The singleton branding belongs only to the configured legal seller.
        # Freeze its image in the content-hashed original, not in the historical
        # financial preview/request basis. Exact retries return the saved original.
        logo_data_url = None
        if (prepared["seller"]["unp"] and prepared["seller"]["unp"] == core.config.seller_unp
                and prepared["seller"]["name"] == core.config.seller_name):
            branding = await session.get(CompanyBranding, 1, populate_existing=True)
            if branding is not None:
                logo_data_url = branding.logo_data_url
        branding_attachment = await document_branding.attachment(
            session, data.organization_id, prepared["seller"]["unp"], "invoice", data.document_date,
        )
        documents.capture_erp_invoice(
            doc, prepared, actor, logo_data_url=logo_data_url, attached_branding=branding_attachment,
        )
        doc.status = "issued"
        doc.reserve_status = "reserved" if gateway else "unreserved"
        doc.reserved_at = datetime.now(timezone.utc).replace(tzinfo=None) if gateway else None
        await session.flush()
        source = {
            "document_id": doc.id,
            "deal_id": deal_id,
            "organization_id": data.organization_id,
            "version": doc.version,
            "content_sha256": doc.content_sha256,
            "reserve_status": "reserved",
            "lines": [
                {k: line[k] for k in ("line_no", "sku_code", "qty")} for line in prepared["lines"]
                if line.get("sku_code")
            ],
        }
        reserved = await gateway.reserve_invoice(
            session,
            data.organization_id,
            source,
            {
                "allocations": [origin_allocation_payload(a) for a in data.allocations],
                "evidence": data.evidence,
                "journal_complete": data.journal_complete,
            },
            actor,
            warehouse_scope=warehouse_scope,
        ) if gateway else {"digest": None, "snapshot": {"allocations": []}}
        follow_up_result = None
        if protocol_version == 3:
            follow_up_result = _apply_follow_up_if_empty(deal, follow_up, follow_up_due_utc)
        response = {
            "document": DocumentOut.model_validate(doc).model_dump(mode="json"),
            "status": "issued",
            "organization_id": data.organization_id,
            "document_version": doc.version,
            "content_sha256": doc.content_sha256,
            "reservation_digest": reserved["digest"],
            "replayed": False,
        }
        if protocol_version == 3:
            response["protocol_version"] = 3
            response["follow_up"] = follow_up_result
        receipt = InvoiceIssuanceReceipt(
            document_id=doc.id,
            deal_id=deal_id,
            organization_id=data.organization_id,
            document_version=doc.version,
            content_sha256=doc.content_sha256,
            snapshot_digest=documents.digest(doc.snapshot_json),
            reservation_digest=reserved["digest"],
            request_key=data.request_key,
            request_hash=request_hash,
            response=response,
            actor=actor,
        )
        session.add(receipt)
        await session.flush()
        if doc.supersedes_id is not None:
            old = await session.get(DealDocument, doc.supersedes_id)
            old.superseded_by_id = doc.id
        payload = {
            "schema_version": 1,
            "issuance_mode": MODE,
            "document_id": doc.id,
            "deal_id": deal_id,
            "organization_id": data.organization_id,
            "document_version": doc.version,
            "content_sha256": doc.content_sha256,
            "reservation_digest": reserved["digest"],
            "issuance_receipt": receipt_anchor(receipt),
            "items": reserved["snapshot"]["allocations"],
            "valid_until": doc.valid_until.isoformat(),
            "issued_at": doc.issued_at.isoformat(),
            "by": actor,
            "entity_ref": f"deal:{deal_id}",
        }
        if gateway:
            core.event_bus.emit(session, "sales.stock.reserved", payload)
        core.event_bus.emit(
            session,
            "sales.invoice.issued",
            {
                **payload,
                "reserve_mode": data.reserve_mode,
                "reserve_status": doc.reserve_status,
                "number": doc.number,
                "currency": data.currency,
                "amount": str(doc.amount),
                **({"fixed_payment_term": prepared["fixed_payment_term"]} if "fixed_payment_term" in prepared else {}),
                "buyer_id": prepared["buyer"]["counterparty_id"],
                "seller_profile_id": prepared["seller_profile"]["profile_id"],
            },
        )
        if protocol_version == 3:
            rendered = _private_v3_issue_response(
                owner_context, data.request_key, request_hash, response, status_code=201,
            )
        elif owner_context:
            rendered = owner_v2.private_response(owner_context, {
                "request_key": data.request_key, "request_hash": request_hash, "result": response,
            }, status_code=201)
        else:
            rendered = None
        await session.commit()
        return rendered if owner_context else response
    except IntegrityError as exc:
        await session.rollback()
        if is_retryable_transaction_error(exc):
            raise HTTPException(409, TRANSACTION_RETRY_DETAIL.copy()) from exc
        raise HTTPException(
            409, "Concurrent invoice issuance; replay the original request"
        ) from exc
    except Exception as exc:
        await session.rollback()
        if is_retryable_transaction_error(exc):
            raise HTTPException(409, TRANSACTION_RETRY_DETAIL.copy()) from exc
        raise
    except BaseException:
        if owner_context is not None:
            await session.rollback()
        raise
