"""Read-only, book-scoped document versions for one exact CRM deal.

Client identity and shipment coverage remain explicitly unresolved. This module
does not infer either from names, payment statuses or warehouse pick tasks.
"""
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.runtime.deps import get_core, get_session
from core.services.auth import get_current_user, require_permission
from core.services.logistics import ExactInvoiceIdentity
from modules.sales import documents as originals
from modules.sales.access import get_deal_access, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.client_document_register import client_identity_for_deal
from modules.sales.models import DealDocument
from modules.sales.schemas import document_draft_token

router = APIRouter(tags=["Реестр документов сделки по юрлицу"])


@router.get("/document-register/organizations")
async def document_register_organizations(session=Depends(get_session), core=Depends(get_core),
                                          user=Depends(require_permission("sales.deal.read"))):
    gateway = getattr(core.services, "accounting", None)
    if gateway is None or not callable(getattr(gateway, "source_organizations", None)):
        raise HTTPException(503, "Organization service is unavailable")
    return await gateway.source_organizations(session, user)


async def _visible_book_deal(
    org_id: int = Path(gt=0), deal_id: int = Path(gt=0),
    session=Depends(get_session), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")), access=Depends(get_deal_access),
):
    gateway = getattr(core.services, "accounting", None)
    if gateway is None or not callable(getattr(gateway, "source_member", None)):
        raise HTTPException(503, "Organization service is unavailable")
    try:
        # source_member obtains the organization lock. Never lock/read a deal
        # for this operation before book membership and the organization lock.
        await gateway.source_member(session, org_id, user)
        await visible_deal_or_404(session, deal_id, access)
        yield session, await session.get(DealOwnership, deal_id)
    finally:
        # Read-only request: release the book lock without committing any data.
        await session.rollback()


async def read_context(
    org_id: int = Path(gt=0),
    context: tuple[AsyncSession, DealOwnership | None] = Depends(_visible_book_deal, scope="function"),
):
    session, owner = context
    if owner is None or owner.organization_id != org_id:
        raise HTTPException(404, "Deal not found in this organization")
    return session


async def validate_links(session, deal_id, rows):
    linked = {value for row in rows for value in (row.supersedes_id, row.superseded_by_id)
              if value is not None}
    if not linked:
        return
    valid = set((await session.scalars(select(DealDocument.id).where(
        DealDocument.id.in_(linked), DealDocument.deal_id == deal_id,
    ))).all())
    if linked != valid:
        # Do not expose foreign identifiers, document numbers or existence.
        raise HTTPException(409, "Document version links require reconciliation")


@router.get("/organizations/{org_id}/deals/{deal_id}/inbound-supply")
async def read_deal_inbound_supply(
    org_id: int, deal_id: int, response: Response,
    session=Depends(read_context, scope="function"), core=Depends(get_core),
):
    method = getattr(getattr(core.services, "procurement_source", None), "deal_inbound_supply", None)
    if not callable(method):
        raise HTTPException(503, "Inbound supply information is unavailable")
    response.headers["Cache-Control"] = "private, no-store"
    return {"organization_id": org_id, "deal_id": deal_id,
            "orders": await method(session, org_id, deal_id)}


def serialize(row, org_id):
    snapshot = row.snapshot_json or {}
    currency = snapshot.get("currency")
    contract_invoice = row.contract_invoice
    contract_date = row.contract_date
    return {
        "id": row.id, "deal_id": row.deal_id, "organization_id": org_id,
        "kind": row.kind, "number": row.number, "version": row.version,
        "status": row.status, "amount": str(row.amount),
        "payment_terms": row.payment_terms, "delivery_terms": row.delivery_terms,
        "draft_edit_token": (document_draft_token(row.id, row.payment_terms, row.delivery_terms, contract_invoice,
                                                 contract_date)
                             if row.status == "draft" and not row.original_html else None),
        **({"contract_invoice": contract_invoice} if contract_invoice is not None else {}),
        **({"contract_date": contract_date} if contract_date is not None else {}),
        "currency": currency if isinstance(currency, str) and currency else None,
        "created_at": row.created_at, "issued_at": row.issued_at,
        "valid_until": row.valid_until, "reserve_status": row.reserve_status,
        "expiry_reminder_at": row.reminded_at,
        "onec_ref": row.onec_ref, "original_state": row.original_state,
        "content_sha256": row.content_sha256, "replacement_reason": row.replacement_reason,
        "supersedes_id": row.supersedes_id, "superseded_by_id": row.superseded_by_id,
        "original_available": row.kind in {"invoice", "contract"}
        and row.original_state in {"issued", "approval_copy"}
        and bool(row.snapshot_json and row.content_sha256),
        # Preview stays in the existing editing UI; never used as an original.
        "preview_available": row.kind in {"invoice", "contract"} and row.status == "draft",
    }


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register")
async def list_deal_document_register(
    org_id: int, deal_id: int, response: Response, after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
    kind: Literal["invoice", "contract", "order"] | None = None,
    context: tuple[AsyncSession, DealOwnership | None] = Depends(_visible_book_deal, scope="function"),
    core=Depends(get_core),
    user=Depends(get_current_user),
):
    session, owner = context
    if owner is None:
        # The caller has already passed book membership and CRM visibility.
        # Return only the status, with none of the book's document data.
        raise HTTPException(404, {"code": "deal_organization_pending", "organization_id": org_id, "deal_id": deal_id},
                            headers={"Cache-Control": "private, no-store"})
    if owner.organization_id != org_id:
        raise HTTPException(404, "Deal not found in this organization")
    query = select(DealDocument).where(
        DealDocument.deal_id == deal_id, DealDocument.id > after_id,
    )
    if kind is not None:
        query = query.where(DealDocument.kind == kind)
    rows = (await session.scalars(query.order_by(DealDocument.id).limit(limit + 1))).all()
    page = rows[:limit]
    await validate_links(session, deal_id, page)
    from modules.sales.shipment_register import project

    invoice_ids = [row.id for row in page if row.kind == "invoice"]
    shipments = await project(core, session, org_id, invoice_ids, user)
    paper_waybills = await _waybills(core, session, org_id, invoice_ids, "invoice_paper_waybills")
    electronic_waybills = await _waybills(core, session, org_id, invoice_ids, "invoice_electronic_waybills")
    response.headers["Cache-Control"] = "private, no-store"
    return {
        "organization_id": org_id, "deal_id": deal_id,
        "client_identity": await client_identity_for_deal(session, org_id, deal_id),
        "coverage": {"sales_documents": "available",
                     "settlements": "separate_chief_register", "shipments": shipments["status"],
                     "tn_ttn": shipments["tn_ttn_status"]},
        "shipment_documents": shipments["items"],
        "paper_waybills": paper_waybills,
        "electronic_waybills": electronic_waybills,
        "items": [serialize(row, org_id) for row in page],
        "next_after_id": page[-1].id if len(rows) > limit else None,
    }


async def scoped_document(session, deal_id, doc_id):
    doc = await session.scalar(select(DealDocument).where(
        DealDocument.id == doc_id, DealDocument.deal_id == deal_id,
    ))
    if doc is None:
        raise HTTPException(404, "Document not found in this deal")
    await validate_links(session, deal_id, [doc])
    return doc


_RETURN_TASKS_PATH = "/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}/shipment-acts/{source_key}/return-tasks"


class ReturnTaskHandoff(BaseModel):
    request_key: UUID


@router.get(_RETURN_TASKS_PATH)
async def read_return_tasks(
    org_id: int, deal_id: int, doc_id: int, source_key: UUID, response: Response,
    session=Depends(read_context, scope="function"),
):
    from modules.wms.return_tasks import tasks_for_shipment

    doc = await scoped_document(session, deal_id, doc_id)
    response.headers["Cache-Control"] = "private, no-store"
    return {"tasks": await tasks_for_shipment(session, org_id, doc, str(source_key))}


@router.post(_RETURN_TASKS_PATH)
async def handoff_return_to_warehouse(
    org_id: int, deal_id: int, doc_id: int, source_key: UUID, data: ReturnTaskHandoff, response: Response,
    session=Depends(read_context, scope="function"), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.write")), access=Depends(get_deal_access),
):
    from modules.sales.access import lock_current_deal_writer
    from modules.wms.return_tasks import tasks_for_shipment

    deal = await visible_deal_or_404(session, deal_id, access, lock=True)
    await lock_current_deal_writer(session, core, user, deal)
    doc = await scoped_document(session, deal_id, doc_id)
    tasks = await tasks_for_shipment(session, org_id, doc, str(source_key), data.request_key)
    await session.commit()
    response.headers["Cache-Control"] = "private, no-store"
    return {"tasks": tasks}


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}/shipment-progress")
async def get_invoice_shipment_progress(
    org_id: int, deal_id: int, response: Response, doc_id: int = Path(gt=0),
    session=Depends(read_context, scope="function"), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")),
):
    from modules.sales.shipment_register import invoice_progress

    doc = await scoped_document(session, deal_id, doc_id)
    if doc.kind != "invoice" or doc.status == "draft":
        raise HTTPException(404, "Issued invoice not found")
    response.headers["Cache-Control"] = "private, no-store"
    result = {"organization_id": org_id, "deal_id": deal_id,
              "document_id": doc.id, "document_version": doc.version}
    try:
        exact = ExactInvoiceIdentity(
            organization_id=org_id, document_id=doc.id, expected_version=doc.version,
            expected_content_sha256=doc.content_sha256,
        )
    except ValidationError:
        return {**result, "status": "requires_review", "lines": []}
    return {**result, **await invoice_progress(session, core, exact=exact, deal_id=deal_id,
                                                document=doc, user=user)}


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}/delivery-shipments")
async def get_invoice_delivery_shipments(
    org_id: int, deal_id: int, response: Response,
    doc_id: int = Path(gt=0), after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=50, ge=1, le=100),
    session=Depends(read_context, scope="function"), core=Depends(get_core),
):
    doc = await scoped_document(session, deal_id, doc_id)
    if doc.kind != "invoice" or doc.status == "draft":
        raise HTTPException(404, "Issued invoice not found")
    try:
        exact = ExactInvoiceIdentity(
            organization_id=org_id, document_id=doc.id, expected_version=doc.version,
            expected_content_sha256=doc.content_sha256,
        )
    except ValidationError as exc:
        raise HTTPException(409, "Invoice original requires reconciliation") from exc
    if not doc.original_html or originals.digest(doc.original_html) != exact.expected_content_sha256:
        raise HTTPException(409, "Invoice original requires reconciliation")
    method = getattr(getattr(core.services, "logistics", None), "invoice_delivery_shipments", None)
    if not callable(method):
        raise HTTPException(503, "Delivery information is unavailable")
    rows = await method(session, exact=exact, deal_id=deal_id, after_id=after_id, limit=limit + 1)
    page = rows[:limit]
    from modules.sales.invoice_receipt_coverage import project

    acceptance = await project(session, core.services, exact=exact, deal_id=deal_id, invoice=doc)
    response.headers["Cache-Control"] = "private, no-store"
    return {
        "organization_id": org_id, "deal_id": deal_id,
        "document_id": doc.id, "document_version": doc.version,
        "shipments": page, "next_after_id": page[-1]["shipment_id"] if len(rows) > limit else None,
        **acceptance,
    }


async def _waybills(core, session, org_id, invoice_ids, operation, **selection):
    method = getattr(getattr(core.services, "wms_reservations", None), operation, None)
    if not callable(method):
        return []
    rows = await method(session, org_id, invoice_ids, **selection)
    if any(row["document_id"] not in invoice_ids for row in rows):
        raise HTTPException(503, "Waybill returned an invalid source projection")
    return rows


async def _waybill_invoice_display(session, org_id, doc, row):
    from modules.sales.invoice_issuance import verified_receipt

    result = {**row, "invoice_number": doc.number}
    try:
        receipt = await verified_receipt(session, doc, org_id)
    except (ArithmeticError, KeyError, TypeError, ValueError):
        return result
    if receipt is None:
        return result

    names = {
        (item["line_no"], item["sku_code"]): item["name"]
        for item in doc.snapshot_json.get("lines", [])
        if isinstance(item, dict) and type(item.get("line_no")) is int
        and isinstance(item.get("sku_code"), str)
        and isinstance(item.get("name"), str) and item["name"].strip()
    }
    result["lines"] = [
        {**line, "product_name": names[key]} if (key := (line["line_no"], line["sku_code"])) in names else line
        for line in row["lines"]
    ]
    return result


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}/paper-waybills/{registration_id}")
async def get_deal_paper_waybill(
    org_id: int, deal_id: int, response: Response,
    doc_id: int = Path(gt=0), registration_id: int = Path(gt=0),
    session=Depends(read_context, scope="function"), core=Depends(get_core),
):
    doc = await scoped_document(session, deal_id, doc_id)
    rows = await _waybills(core, session, org_id, [doc.id] if doc.kind == "invoice" else [],
                          "invoice_paper_waybills", registration_id=registration_id)
    if len(rows) != 1 or rows[0]["id"] != registration_id or rows[0]["document_version"] != doc.version:
        raise HTTPException(404, "Paper waybill not found for this invoice")
    response.headers["Cache-Control"] = "private, no-store"
    return {"organization_id": org_id, "deal_id": deal_id, **await _waybill_invoice_display(session, org_id, doc, rows[0])}


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}/electronic-waybills/{submission_id}")
async def get_deal_electronic_waybill(
    org_id: int, deal_id: int, response: Response,
    doc_id: int = Path(gt=0), submission_id: int = Path(gt=0),
    session=Depends(read_context, scope="function"), core=Depends(get_core),
):
    doc = await scoped_document(session, deal_id, doc_id)
    rows = await _waybills(core, session, org_id, [doc.id] if doc.kind == "invoice" else [],
                          "invoice_electronic_waybills", submission_id=submission_id)
    if len(rows) != 1 or rows[0]["id"] != submission_id or rows[0]["document_version"] != doc.version:
        raise HTTPException(404, "Electronic waybill not found for this invoice")
    response.headers["Cache-Control"] = "private, no-store"
    return {"organization_id": org_id, "deal_id": deal_id, **await _waybill_invoice_display(session, org_id, doc, rows[0])}


@router.get("/organizations/{org_id}/deals/{deal_id}/document-register/{doc_id}")
async def get_deal_document_register_item(
    org_id: int, deal_id: int, doc_id: int = Path(gt=0),
    session=Depends(read_context, scope="function"), core=Depends(get_core), user=Depends(get_current_user),
):
    """Exact scoped lookup for a linked version outside the current page/filter."""
    row = await scoped_document(session, deal_id, doc_id)
    data = serialize(row, org_id)
    if row.kind == "invoice":
        authority = getattr(getattr(core.services, "accounting", None), "source_owner_authority", None)
        data["cancellation_allowed"] = False
        if callable(authority):
            try:
                await authority(session, org_id, user)
            except HTTPException as exc:
                if exc.status_code != 403:
                    raise
            else:
                data["cancellation_allowed"] = True
    return data


@router.get("/organizations/{org_id}/deals/{deal_id}/documents/{doc_id}/original",
            response_class=HTMLResponse)
async def get_deal_document_register_original(
    org_id: int, deal_id: int, doc_id: int = Path(gt=0),
    session=Depends(read_context, scope="function"),
):
    doc = await scoped_document(session, deal_id, doc_id)
    return original_response(doc)


@router.get("/organizations/{org_id}/documents/{doc_id}/original", response_class=HTMLResponse)
async def get_book_document_original(
    org_id: int = Path(gt=0), doc_id: int = Path(gt=0),
    session=Depends(get_session), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")), access=Depends(get_deal_access),
):
    """Resolve an exact ledger reference without guessing a deal or its owner."""
    gateway = getattr(core.services, "accounting", None)
    if gateway is None or not callable(getattr(gateway, "source_member", None)):
        raise HTTPException(503, "Organization service is unavailable")
    try:
        await gateway.source_member(session, org_id, user)
        doc = await session.scalar(select(DealDocument).join(
            DealOwnership, DealOwnership.deal_id == DealDocument.deal_id,
        ).where(DealDocument.id == doc_id, DealOwnership.organization_id == org_id))
        if doc is None:
            raise HTTPException(404, "Document not found in this organization")
        await visible_deal_or_404(session, doc.deal_id, access)
        await validate_links(session, doc.deal_id, [doc])
        return original_response(doc)
    finally:
        await session.rollback()


def original_response(doc):
    if doc.kind not in {"invoice", "contract"}:
        raise HTTPException(409, "Saved original is supported only for invoices and contracts")
    if doc.original_state == "draft":
        raise HTTPException(409, "Draft preview is not an original")
    try:
        html = originals.original(doc)
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise HTTPException(409, "Original integrity requires reconciliation") from exc
    return HTMLResponse(html, headers={
        "ETag": f'"{doc.content_sha256}"', "Cache-Control": "private, no-store",
        "X-Document-State": doc.original_state,
    })
