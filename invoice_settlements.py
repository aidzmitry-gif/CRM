"""Accountant-confirmed allocations from posted bank entries to exact invoices.

This register is not a cancellation authorization: historical money and shipment
reconciliation must also be completed before enabling cancellation after refund.
"""
import re
from datetime import date, datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
    event,
    func,
    select,
)
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.runtime.deps import get_core, get_session
from core.services.auth import get_current_user, require_permission
from core.services.logistics import ExactInvoiceIdentity
from modules.accounting import bank_import, fx_invoice_bank_receipt
from modules.accounting import service as accounting_service
from modules.accounting.fx_customer_advance import service_advance_state
from modules.sales.access import DealAccess, get_deal_access, scope_deals
from modules.sales.accounting_ownership import (
    DealOwnership,
    context,
    immutable,
    invoice_receipt_context,
    invoice_settlement_context,
)
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.models import Deal, DealDocument


class InvoiceSettlement(Base):
    __tablename__ = "invoice_settlement"
    __table_args__ = (UniqueConstraint("organization_id", "source_key"),
        CheckConstraint("amount > 0", name="invoice_settlement_positive"),
        CheckConstraint("(direction = 'receipt' AND refund_of IS NULL) OR (direction = 'refund' AND refund_of IS NOT NULL)", name="invoice_settlement_direction"),
        {"schema": "sales"})
    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(Integer, index=True)
    document_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"), index=True)
    source_key: Mapped[str] = mapped_column(String(160))
    bank_entry_id: Mapped[int] = mapped_column(Integer, index=True)
    direction: Mapped[str] = mapped_column(String(10))
    amount: Mapped[Decimal] = mapped_column(Numeric(20, 2))
    refund_of: Mapped[int | None] = mapped_column(ForeignKey("sales.invoice_settlement.id"))
    evidence: Mapped[str] = mapped_column(String(1000))
    snapshot: Mapped[dict] = mapped_column(JSON)
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


event.listen(InvoiceSettlement, "before_update", immutable)
event.listen(InvoiceSettlement, "before_delete", immutable)


class AllocationInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    source_key: str = Field(min_length=1, max_length=160)
    bank_entry_id: int = Field(gt=0, strict=True)
    amount: Decimal = Field(gt=0, max_digits=20, decimal_places=2, allow_inf_nan=False)
    refund_of: int | None = Field(default=None, gt=0, strict=True)
    evidence: str = Field(min_length=1, max_length=1000)

    @field_validator("amount", mode="before")
    @classmethod
    def exact_amount(cls, value):
        if isinstance(value, (float, bool)):
            raise ValueError("Use an exact decimal string")
        return value


router = APIRouter(tags=["Подтверждённые оплаты и возвраты счетов"])


async def settlement_ready(session, organization_id, doc):
    from modules.sales.invoice_issuance import verified_receipt

    if not (doc is not None and doc.kind == "invoice"
            and doc.status in {"issued", "posted", "paid", "cancelled"}
            and doc.content_sha256 and doc.issued_at and doc.original_html
            and isinstance(doc.snapshot_json, dict) and doc.snapshot_json.get("currency") == "BYN"):
        return False
    try:
        receipt = await verified_receipt(session, doc, organization_id)
    except (ValueError, KeyError, TypeError, ArithmeticError):
        return False
    return doc.status != "issued" or receipt is not None


@router.get("/organizations/{org_id}/invoices")
async def invoices(org_id: int, q: str = Query(default="", max_length=64),
                   after_id: int = Query(default=0, ge=0), limit: int = Query(default=50, ge=1, le=100),
                   ctx=Depends(context), access: DealAccess = Depends(get_deal_access)):
    session, _ = ctx
    query = scope_deals(select(DealDocument).join(Deal, Deal.id == DealDocument.deal_id)
        .join(DealOwnership, DealOwnership.deal_id == Deal.id).where(
            DealOwnership.organization_id == org_id, DealDocument.kind == "invoice",
            DealDocument.id > after_id,
        ), access)
    if q.strip():
        query = query.where(DealDocument.number.contains(q.strip(), autoescape=True))
    rows = (await session.scalars(query.order_by(DealDocument.id).limit(limit + 1))).all()
    items = []
    for doc in rows[:limit]:
        ready = await settlement_ready(session, org_id, doc)
        snapshot = doc.snapshot_json if isinstance(doc.snapshot_json, dict) else {}
        buyer, deal = snapshot.get("buyer"), snapshot.get("deal")
        name = buyer.get("name") if isinstance(buyer, dict) else None
        if not isinstance(name, str) or not name:
            name = deal.get("counterparty") if isinstance(deal, dict) else None
        items.append({"id": doc.id, "number": doc.number, "version": doc.version,
            "deal_id": doc.deal_id, "amount": str(doc.amount), "status": doc.status,
            "currency": snapshot.get("currency") if isinstance(snapshot.get("currency"), str) else None,
            "counterparty": name if isinstance(name, str) else None,
            "issued_at": doc.issued_at, "valid_until": doc.valid_until,
            "superseded_by_id": doc.superseded_by_id, "available_for_settlement": ready,
            "unavailable_reason": None if ready else "Нужен подтверждённый выпущенный оригинал счёта в BYN"})
    return {"items": items, "next_after_id": rows[limit - 1].id if len(rows) > limit else None}


async def foreign_receipt_options(
    org_id: int,
    source_transaction_id: int = Query(gt=0, le=2147483647),
    source_digest: str = Query(pattern=r"^[0-9a-f]{64}$"),
    after_id: int = Query(default=0, ge=0, le=2147483647),
    limit: int = Query(default=30, ge=1, le=50),
    ctx=Depends(invoice_receipt_context),
):
    """Find verified originals without creating an invoice allocation or a bank posting."""
    from modules.accounting import fx_bank_settlement_preview, service

    session, _, access = ctx
    try:
        source = await fx_bank_settlement_preview.statement_source(session, org_id, source_transaction_id)
        if bank_import._digest(bank_import.source_snapshot(source)) != source_digest:
            raise service.AccountingError("Строка выписки изменилась. Обновите список.")
        if (source.currency not in {"USD", "EUR"} or source.direction != "receipt"
                or not source.payer_unp or not source.payer_unp.strip()):
            raise service.AccountingError("Нужна входящая строка USD или EUR с УНП плательщика.")
    except service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc

    return await foreign_receipt_matches(session, org_id, source, source_digest,
                                         access=access, after_id=after_id, limit=limit)


_RECEIPT_INVOICE_WORD = r"(?<!\w)(?:invoice|сч[её]т[ау]?)(?!\w)"


def _mentions_receipt_invoice(purpose, number, date_pattern):
    return bool(number and re.search(
        _RECEIPT_INVOICE_WORD + rf"\s+(?:№\s*)?{re.escape(number)}(?:\s+от\s+{date_pattern})?\s*[.)]?\s*\Z",
        purpose, re.IGNORECASE,
    ))


def receipt_invoice_query(org_id, source, after_id=0):
    return (select(DealDocument.id).join(Deal, Deal.id == DealDocument.deal_id)
        .join(DealOwnership, DealOwnership.deal_id == Deal.id).where(
            DealOwnership.organization_id == org_id, DealDocument.kind == "invoice",
            DealDocument.id > after_id, DealDocument.status.in_(("issued", "posted")),
            DealDocument.superseded_by_id.is_(None),
            DealDocument.snapshot_json["currency"].as_string() == source.currency,
            DealDocument.snapshot_json["buyer"]["unp"].as_string() == source.payer_unp,
        ))


def single_invoice_reference(purpose):
    return len(re.findall(_RECEIPT_INVOICE_WORD, purpose, re.IGNORECASE)) == 1


async def exact_receipt_invoice_ids(session, query, purpose):
    if not single_invoice_reference(purpose):
        return []
    rows = await session.stream(query.with_only_columns(DealDocument.id, DealDocument.number)
                                    .execution_options(yield_per=256))
    try:
        return [document_id async for document_id, number in rows
                if _mentions_receipt_invoice(purpose, number, r"\d{2}\.\d{2}\.\d{4}")]
    finally:
        await rows.close()


async def foreign_receipt_matches(
    session, org_id, source, source_digest, *, access=None, after_id=0, limit=50, exact_reference_only=False,
):
    """Match a verified own incoming statement row to current originals in the same book."""
    from modules.accounting import fx_bank_settlement_preview, fx_customer_advance, service
    from modules.accounting.trade_settlement_report import invoice_receivables

    query = receipt_invoice_query(org_id, source, after_id)
    if access is not None:
        query = scope_deals(query, access)
    purpose = source.purpose or ""
    has_single_reference = single_invoice_reference(purpose)
    if exact_reference_only:
        next_after = None
        ids = await exact_receipt_invoice_ids(session, query, purpose)
    else:
        ids = (await session.scalars(query.order_by(DealDocument.id).limit(limit + 1))).all()
        next_after = ids[limit - 1] if len(ids) > limit else None
        ids = ids[:limit]
    items = []
    dimensions = {}
    for document_id in ids:
        try:
            invoice, contract = await fx_customer_advance.verified_invoice_basis(session, org_id, document_id)
        except service.AccountingError:
            continue
        if (invoice["document_status"] == "paid" or invoice["currency"] != source.currency
                or contract["buyer_unp"] != source.payer_unp
                or invoice["document_date"] > source.occurred_on.isoformat()):
            continue
        dimensions[document_id] = fx_invoice_bank_receipt.receipt_dimensions(contract, document_id)
        items.append({"id": document_id, **{key: invoice[key] for key in (
            "number", "version", "currency", "amount", "document_date",
        )}})
    balances = {}
    if items:
        balances = await invoice_receivables(
            session, org_id, dict.fromkeys(dimensions, source.currency), source.occurred_on,
            exact_dimensions=dimensions,
        )
        for item in items:
            balance = balances[item["id"]]
            item["posted_receivable"] = {"status": balance["status"], "amount": balance["amount"]}

    mentioned = []
    if not after_id and next_after is None and has_single_reference:
        for item in items:
            document_date = date.fromisoformat(item["document_date"]).strftime("%d.%m.%Y")
            if _mentions_receipt_invoice(purpose, item["number"], re.escape(document_date)):
                mentioned.append(item["id"])
    suggested = None
    if len(mentioned) == 1:
        document_id = mentioned[0]
        balance = balances[document_id]
        debt = Decimal(balance["amount"] or "0")
        state = None
        fits = True
        if source.amount > debt:
            try:
                state = await service_advance_state(session, org_id, document_id, source.occurred_on)
                fits = state is None or source.amount - debt <= Decimal(state["remaining"])
            except accounting_service.AccountingError:
                fits = False
        if fits and fx_invoice_bank_receipt.supports_receipt_position(balance, remaining_services=state is not None):
            suggested = document_id
    return {"source_transaction_id": source.id, "source_digest": source_digest,
            "currency": source.currency, "items": items, "next_after_id": next_after,
            "suggested_invoice_id": suggested,
            "bank_terms": await fx_bank_settlement_preview.receipt_terms(session, org_id, source)}


router.add_api_route(
    "/organizations/{org_id}/invoices/foreign-receipt-options", foreign_receipt_options, methods=["GET"],
    route_class_override=PrivateNoStoreRoute,
)


def receipt_query(document_id):
    # Even a partial receipt blocks cancellation until full historical
    # reconciliation is implemented; a status flag is not the money register.
    return select(InvoiceSettlement.id).where(
        InvoiceSettlement.document_id == document_id, InvoiceSettlement.direction == "receipt",
    ).limit(1)


async def _scoped_invoice(session, org_id, document_id, access: DealAccess | None):
    deal_query = (
        select(Deal.id)
        .join(DealOwnership, DealOwnership.deal_id == Deal.id)
        .join(DealDocument, DealDocument.deal_id == Deal.id)
        .where(DealOwnership.organization_id == org_id, DealDocument.id == document_id)
    )
    if access is not None:
        deal_query = scope_deals(deal_query, access)
    deal_id = await session.scalar(deal_query.with_for_update(of=Deal))
    if deal_id is None:
        raise HTTPException(404, "Invoice not found in this organization")
    return await session.scalar(select(DealDocument).where(
        DealDocument.id == document_id, DealDocument.deal_id == deal_id,
    ).with_for_update().execution_options(populate_existing=True))


async def foreign_receipt_preview(
    org_id: int, data: fx_invoice_bank_receipt.ForeignInvoiceReceiptInput,
    document_id: int = Path(gt=0, le=2147483647),
    ctx=Depends(invoice_receipt_context),
):
    session, _, access = ctx
    try:
        # The chief book context holds the organization lock before the deal lock.
        doc = await _scoped_invoice(session, org_id, document_id, access)
        if doc is None or doc.kind != "invoice":
            raise HTTPException(404, "Invoice not found in this organization")
        command, split = await fx_invoice_bank_receipt.resolve_command(session, org_id, document_id, data)
        plan = await bank_import.prepare(session, org_id, command)
    except accounting_service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {**plan, "receipt_allocation": split}


async def foreign_receipt_confirm(
    org_id: int, data: fx_invoice_bank_receipt.ForeignInvoiceReceiptConfirmInput,
    document_id: int = Path(gt=0, le=2147483647),
    ctx=Depends(invoice_receipt_context), core=Depends(get_core),
):
    session, actor, access = ctx
    try:
        doc = await _scoped_invoice(session, org_id, document_id, access)
        if doc is None or doc.kind != "invoice":
            raise HTTPException(404, "Invoice not found in this organization")
        receipt = await fx_invoice_bank_receipt.confirm(session, org_id, document_id, data, actor, core.services.event_bus)
    except accounting_service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {"entry_id": receipt.entry_id, "source_transaction_id": receipt.source_transaction_id,
            "invoice_id": document_id, "posted": True}


router.add_api_route(
    "/organizations/{org_id}/invoices/{document_id}/foreign-receipt/preview",
    foreign_receipt_preview, methods=["POST"], route_class_override=PrivateNoStoreRoute,
)
router.add_api_route(
    "/organizations/{org_id}/invoices/{document_id}/foreign-receipt/confirm",
    foreign_receipt_confirm, methods=["POST"], status_code=201, route_class_override=PrivateNoStoreRoute,
)


async def invoice(session, org_id, document_id, access):
    doc = await _scoped_invoice(session, org_id, document_id, access)
    if not await settlement_ready(session, org_id, doc):
        raise HTTPException(409, "An issued immutable invoice is required")
    return doc


@router.post("/organizations/{org_id}/invoices/{document_id}/settlements", status_code=201)
async def allocate(org_id: int, document_id: int, data: AllocationInput, ctx=Depends(invoice_settlement_context),
                   core=Depends(get_core), user=Depends(get_current_user)):
    session, actor, access = ctx  # chief authority holds organization lock before deal/bank reads
    doc = await invoice(session, org_id, document_id, access)
    return await record_allocation(session, org_id, doc, data, actor, core.services.accounting, user)


async def record_allocation(session, org_id, doc, data, actor, accounting, user, *, statement_allocation=None):
    """Record settlement under the caller's scoped invoice and book lock."""
    document_id = doc.id
    existing = await session.scalar(select(InvoiceSettlement).where(
        InvoiceSettlement.organization_id == org_id, InvoiceSettlement.source_key == data.source_key,
    ))
    if existing is not None:
        if (existing.document_id != document_id or existing.bank_entry_id != data.bank_entry_id
                or existing.amount != data.amount or existing.refund_of != data.refund_of or existing.evidence != data.evidence):
            raise HTTPException(409, "Settlement key already used with different facts")
        return {"id": existing.id, "direction": existing.direction, "amount": str(existing.amount)}
    fact = await accounting.bank_settlement(session, org_id, user, data.bank_entry_id)
    if fact["settlement_dimensions"].get("settlement_document") != f"sales:document:{document_id}":
        raise HTTPException(409, "Bank settlement must identify this exact invoice")
    used = await session.scalar(select(func.coalesce(func.sum(InvoiceSettlement.amount), 0)).where(
        InvoiceSettlement.organization_id == org_id, InvoiceSettlement.bank_entry_id == data.bank_entry_id,
    ))
    if used + data.amount > Decimal(fact["amount"]):
        raise HTTPException(409, "Bank amount is already allocated")
    if fact["direction"] == "receipt":
        if data.refund_of is not None:
            raise HTTPException(422, "Receipt cannot reference a refunded receipt")
    else:
        receipt = await session.get(InvoiceSettlement, data.refund_of) if data.refund_of else None
        if receipt is None or receipt.organization_id != org_id or receipt.document_id != document_id or receipt.direction != "receipt":
            raise HTTPException(409, "Refund must reference a confirmed receipt of this invoice")
        original_bank = await accounting.bank_settlement(session, org_id, user, receipt.bank_entry_id)
        if fact["operation_date"] < receipt.snapshot["bank"]["operation_date"]:
            raise HTTPException(409, "Refund predates its receipt")
        refunded = await session.scalar(select(func.coalesce(func.sum(InvoiceSettlement.amount), 0)).where(InvoiceSettlement.refund_of == receipt.id))
        if refunded + data.amount > receipt.amount:
            raise HTTPException(409, "Refund exceeds the original receipt")
        return_paid = await accounting.return_payout_used(session, org_id, document_id, receipt.bank_entry_id)
        if return_paid:
            linked_receipts = select(InvoiceSettlement.id).where(
                InvoiceSettlement.organization_id == org_id, InvoiceSettlement.document_id == document_id,
                InvoiceSettlement.bank_entry_id == receipt.bank_entry_id, InvoiceSettlement.direction == "receipt",
            )
            allocated = await session.scalar(select(func.coalesce(func.sum(InvoiceSettlement.amount), 0)).where(
                InvoiceSettlement.organization_id == org_id, InvoiceSettlement.refund_of.in_(linked_receipts),
            ))
            if return_paid + allocated + data.amount > Decimal(original_bank["amount"]):
                raise HTTPException(409, "Исходная оплата уже использована для возврата покупателю.")
    row = InvoiceSettlement(organization_id=org_id, document_id=document_id,
        **data.model_dump(), direction=fact["direction"], actor=actor,
        snapshot={"bank": fact, "invoice": {"version": doc.version, "content_sha256": doc.content_sha256,
                  "number": doc.number, "amount": str(doc.amount), "currency": "BYN"},
                  **({"statement_allocation": statement_allocation} if statement_allocation is not None else {})})
    session.add(row)
    await session.flush()
    return {"id": row.id, "direction": row.direction, "amount": str(row.amount)}


@router.get("/organizations/{org_id}/invoices/{document_id}/settlements")
async def register(org_id: int, document_id: int, ctx=Depends(invoice_settlement_context),
                   core=Depends(get_core), user=Depends(get_current_user)):
    session, _, access = ctx
    await invoice(session, org_id, document_id, access)
    rows = (await session.scalars(select(InvoiceSettlement).where(
        InvoiceSettlement.organization_id == org_id, InvoiceSettlement.document_id == document_id,
    ).order_by(InvoiceSettlement.id))).all()
    receipt = refund = Decimal("0")
    for row in rows:
        await core.services.accounting.bank_settlement(session, org_id, user, row.bank_entry_id)
        if row.direction == "receipt":
            receipt += row.amount
        else:
            refund += row.amount
    return {"received": str(receipt), "refunded": str(refund), "net_received": str(receipt - refund),
            "cancellation_authorized": False, "reconciliation_required": True,
            "items": [{"id": r.id, "direction": r.direction, "amount": str(r.amount),
                       "bank_entry_id": r.bank_entry_id, "refund_of": r.refund_of,
                       "evidence": r.evidence, "snapshot": r.snapshot} for r in rows]}


@router.get("/organizations/{org_id}/invoices/{document_id}/money-basis")
async def money_basis(org_id: int, document_id: int, ctx=Depends(invoice_settlement_context),
                      core=Depends(get_core), user=Depends(get_current_user)):
    from modules.sales.invoice_money_basis import evaluate_invoice_money_basis

    session, _, access = ctx
    doc = await invoice(session, org_id, document_id, access)
    gateway = core.services.accounting
    if not callable(getattr(gateway, "invoice_bank_basis", None)):
        raise HTTPException(503, "Invoice bank evidence service is unavailable")
    basis = await evaluate_invoice_money_basis(session, org_id, user, doc, gateway)
    return {"organization_id": org_id, "document_id": document_id, "digest": basis.digest,
            "money_state": basis.money_state, "received": format(basis.received, ".2f"),
            "refunded": format(basis.refunded, ".2f"), "blockers": basis.blockers,
            "external_requirements": basis.external_requirements,
            "per_receipt_remaining": [{"receipt_id": row.receipt_id,
                "received": format(row.received, ".2f"), "refunded": format(row.refunded, ".2f"),
                "remaining": format(row.remaining, ".2f")} for row in basis.per_receipt_remaining]}


async def _issued_gross(session, services, invoice, lines, as_of):
    """Value confirmed WMS issues using the issued invoice's unchanged terms."""
    from modules.accounting.shipment_source_valuation import calculate

    read_acts = getattr(getattr(services, "wms_reservations", None), "delivery_issue_acts", None)
    if not callable(read_acts):
        return None
    exact = ExactInvoiceIdentity(
        organization_id=invoice["organization_id"], document_id=invoice["document_id"],
        expected_version=invoice["version"], expected_content_sha256=invoice["content_sha256"],
    )
    try:
        acts = await read_acts(session, exact, None, issued_through=as_of)
        if not acts:
            return None
        shipped_lines = [line for act in acts for line in act["lines"]]
        return calculate({**invoice, "lines": lines}, shipped_lines, ())["totals"]["gross"]
    except (ArithmeticError, AttributeError, KeyError, TypeError, ValueError):
        return None
    except HTTPException as exc:
        if exc.status_code in (409, 503):
            return None
        raise


@router.get("/organizations/{org_id}/invoices/{document_id}/payment-summary")
async def payment_summary(
    org_id: int, document_id: int, response: Response, session=Depends(get_session),
    access: DealAccess = Depends(get_deal_access), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")),
):
    """Project verified invoice payments to the seller without bank details."""
    from modules.sales.invoice_money_basis import evaluate_invoice_money_basis

    response.headers["Cache-Control"] = "private, no-store"
    gateway = getattr(core.services, "accounting", None)
    if not callable(getattr(gateway, "invoice_bank_basis", None)):
        raise HTTPException(503, "Invoice bank evidence service is unavailable")
    try:
        await gateway.source_member(session, org_id, user)
        doc = await _scoped_invoice(session, org_id, document_id, access)
        snapshot = doc.snapshot_json if doc is not None and isinstance(doc.snapshot_json, dict) else {}
        currency = snapshot.get("currency")
        if currency in ("USD", "EUR"):
            try:
                source = await core.services.sales_source.invoice_financial_source(
                    session, document_id, organization_id=org_id,
                    expected_version=doc.version, expected_content_sha256=doc.content_sha256,
                )
            except (ValueError, KeyError, TypeError, ArithmeticError):
                raise HTTPException(409, "Нужен подтверждённый оригинал счёта") from None
            identity = {"organization_id": org_id, "document_id": doc.id,
                        "document_version": doc.version, "currency": source["currency"]}
            if not source["collectible"]:
                return {**identity, "status": "reconciliation_required",
                        "received": None, "refunded": None, "net_received": None,
                        "advance_balance": None, "return_due": None, "return_paid": None, "issued_gross": None}
            buyer = snapshot.get("buyer")
            buyer_unp = buyer.get("unp") if isinstance(buyer, dict) else None
            as_of = datetime.now(ZoneInfo("Europe/Minsk")).date()
            cash = await gateway.foreign_invoice_cash(session, org_id, user, source, buyer_unp, as_of)
            issued_gross = await _issued_gross(session, core.services, source, doc.snapshot_json.get("lines"), as_of)
            return {**identity, **cash, "issued_gross": issued_gross}
        if not await settlement_ready(session, org_id, doc):
            raise HTTPException(409, "An issued immutable invoice is required")
        basis = await evaluate_invoice_money_basis(session, org_id, user, doc, gateway)
        identity = {"organization_id": org_id, "document_id": doc.id,
                    "document_version": doc.version, "currency": "BYN"}
        if basis.money_state == "history_unknown" or "cancelled_invoice_money_review_required" in basis.blockers:
            return {**identity, "status": "reconciliation_required",
                    "received": None, "refunded": None, "net_received": None}
        status = "no_confirmed_payments" if basis.money_state == "no_receipts" else "confirmed"
        return {**identity, "status": status, "received": format(basis.received, ".2f"),
                "refunded": format(basis.refunded, ".2f"),
                "net_received": format(basis.received - basis.refunded, ".2f")}
    finally:
        await session.rollback()


def collectible_receivable(source, basis):
    if not source["collectible"]:
        return {"status": "invoice_unavailable", "amount": None}
    if basis["status"] == "open" and (Decimal(basis["amount"]) > Decimal(source["amount"])
                                       or source["document_status"] == "paid"):
        return {"status": "reconciliation_required", "amount": None}
    return basis


async def foreign_receivable_dimensions(session, doc):
    from modules.sales.reservation_source import SalesReservationSource

    basis = await SalesReservationSource.shipment_transaction_basis(session, doc)
    if basis["status"] != "verified":
        # Existing journal rows require reconciliation until there is a verified package.
        return {}
    return fx_invoice_bank_receipt.receipt_dimensions(basis, doc.id)


async def current_invoice_receivable(session, core, user, access, org_id, document_id, today, *, deal_id=None,
                                     include_evidence=False):
    """Retain the book, deal and invoice locks until the caller finishes its transaction."""
    gateway = core.services.accounting
    await gateway.source_member(session, org_id, user)
    query = scope_deals(
        select(DealDocument).join(Deal, Deal.id == DealDocument.deal_id)
        .join(DealOwnership, DealOwnership.deal_id == Deal.id)
        .where(DealOwnership.organization_id == org_id, DealDocument.id == document_id,
               DealDocument.kind == "invoice").with_for_update(of=Deal), access,
    )
    if deal_id is not None:
        query = query.where(Deal.id == deal_id)
    doc = await session.scalar(query)
    if doc is None:
        raise HTTPException(404, "Invoice not found in this organization")
    try:
        source = await core.services.sales_source.invoice_financial_source(
            session, doc.id, organization_id=org_id, expected_version=doc.version,
            expected_content_sha256=doc.content_sha256,
        )
    except (ValueError, KeyError, TypeError, ArithmeticError):
        raise HTTPException(409, "Нужен подтверждённый оригинал счёта") from None

    basis = {"status": "invoice_unavailable", "amount": None}
    if source["collectible"]:
        options = {"include_evidence": True} if include_evidence else {}
        if source["currency"] in {"USD", "EUR"}:
            options["expected_dimensions"] = await foreign_receivable_dimensions(session, doc)
        basis = await gateway.invoice_receivable(
            session, org_id, user, doc.id, source["currency"], today, **options,
        )
        ledger_digest = basis.pop("ledger_sha256", None)
        basis.pop("open_accounts", None)
        basis = collectible_receivable(source, basis)
        if ledger_digest is not None:
            from modules.sales.next_step_command import command_hash

            basis["evidence_sha256"] = command_hash({
                "document_id": doc.id, "version": source["version"], "content_sha256": doc.content_sha256,
                "currency": source["currency"], "document_status": source["document_status"],
                "balance": basis, "ledger_sha256": ledger_digest,
            })
    return {"organization_id": org_id, "document_id": doc.id, "document_version": source["version"],
            "currency": source["currency"], "as_of": today, **basis,
            **({"fixed_payment_term": source["fixed_payment_term"]} if "fixed_payment_term" in source else {})}


async def posted_receivable(
    org_id: int, document_id: int, session=Depends(get_session),
    access: DealAccess = Depends(get_deal_access), core=Depends(get_core),
    user=Depends(require_permission("sales.deal.read")),
):
    """Expose only the scoped book balance and immutable invoice identity."""
    try:
        return await current_invoice_receivable(
            session, core, user, access, org_id, document_id, datetime.now(ZoneInfo("Europe/Minsk")).date(),
        )
    finally:
        await session.rollback()


router.add_api_route(
    "/organizations/{org_id}/invoices/{document_id}/posted-receivable", posted_receivable, methods=["GET"],
    route_class_override=PrivateNoStoreRoute,
)
