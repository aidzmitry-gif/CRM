"""Original invoice evidence for warehouse event processing."""
from datetime import date
from decimal import Decimal, InvalidOperation

from fastapi import HTTPException
from sqlalchemy import select

from modules.sales.accounting_ownership import DealOwnership
from modules.sales.documents import (
    contract_invoice_reference,
    digest,
    lock_deal,
    package_html,
    require_same_package_parties,
)
from modules.sales.models import DealDocument, DocumentPackage


class SalesReservationSource:
    async def require_lead_conversion_stage(self, session):
        from modules.sales.stages import require_incoming_deal_stage

        await require_incoming_deal_stage(session)

    async def work_refusal_reservations_to_release(self, session, payload, event_id):
        from modules.sales.work_refusal import work_refusal_reservations_to_release

        return await work_refusal_reservations_to_release(session, payload, event_id)

    async def authorize_shipping_deal(self, session, deal_id, user):
        from modules.sales.access import get_deal_access_for_user, visible_deal_or_404

        access = await get_deal_access_for_user(session, user)
        await visible_deal_or_404(session, deal_id, access)

    async def invoice_shipping_source(
        self, session, document_id, *, organization_id,
        expected_version, expected_content_sha256, operation="fulfill", read_only=False,
    ):
        if not isinstance(operation, str) or operation not in {
            "fulfill", "historical_claim", "cancellation", "pickup_receipt", "shipment_progress",
        }:
            raise ValueError("Unknown invoice shipping operation")
        if (read_only and operation not in {"historical_claim", "shipment_progress"}
                or not read_only and operation == "shipment_progress"):
            raise ValueError("Read-only shipping source is for historical discovery")
        if (type(organization_id) is not int or organization_id <= 0
                or type(expected_version) is not int or expected_version <= 0
                or not isinstance(expected_content_sha256, str)
                or len(expected_content_sha256) != 64
                or any(c not in "0123456789abcdef" for c in expected_content_sha256)):
            raise ValueError("Exact invoice organization, version and original hash are required")
        # Discovery is a routing hint only. Avoid taking another organization's
        # source locks when the caller holds the wrong organization lock.
        if await self.invoice_organization(session, document_id) != organization_id:
            raise ValueError("Invoice source identity does not match")
        if operation == "cancellation":
            doc = await session.get(DealDocument, document_id, populate_existing=True)
            if doc is not None and doc.reserve_status == "unreserved":
                # A failure here is unresolved evidence, never a stock fallback.
                return await self._unreserved_cancellation_source(
                    session, document_id, organization_id=organization_id,
                    expected_version=expected_version, expected_content_sha256=expected_content_sha256,
                )
            # Preserve both legacy stock and genuinely later-reserved on-order
            # history, including the exact old source shape and validations.
            operation = "historical_claim"
        facts = await self.invoice_reservation(
            session, document_id, read_only=read_only, include_unreserved=operation == "shipment_progress",
        )
        if (facts["organization_id"] != organization_id
                or facts["version"] != expected_version
                or facts["content_sha256"] != expected_content_sha256):
            raise ValueError("Invoice source identity does not match")
        # invoice_reservation just refreshed this row, under locks for commands.
        doc = await session.get(DealDocument, document_id)
        can_fulfill = (doc.status in {"posted", "paid"}
                       or (doc.status == "issued" and facts.get("issuance_receipt") is not None))
        can_fulfill = can_fulfill and facts["reserve_status"] == "reserved" and doc.superseded_by_id is None
        if operation == "fulfill":
            from modules.sales.deal_loss import pending
            if await pending(session, doc.deal_id):
                raise ValueError("Deal loss request blocks new physical fulfillment")
        if operation == "fulfill" and not can_fulfill:
            raise ValueError("Invoice is terminal or its reservation is released")
        if operation == "pickup_receipt":
            from modules.sales.deal_receiving import DealReceivingMethod, receiving_method_available

            receiving = None
            if await receiving_method_available(session):
                receiving = await session.get(DealReceivingMethod, doc.deal_id, populate_existing=True)
            facts["pickup_revision"] = receiving.revision if receiving and receiving.method == "pickup" else None
        if read_only:
            items = doc.snapshot_json["items"]
            labels = {}
            for line in facts["lines"]:
                number = line["line_no"]
                labels[number] = {
                    key: value for key, value in items[number - 1].items()
                    if key in ("name", "unit") and isinstance(value, str) and value.strip()
                }
            facts["line_labels"] = labels
        if operation == "shipment_progress":
            facts["current_invoice"] = doc.status in {"issued", "posted", "paid"} and doc.superseded_by_id is None
        return {**facts, "document_status": doc.status, "operation": operation,
                "fulfillment_allowed": operation == "fulfill" and can_fulfill}

    async def _unreserved_cancellation_source(
        self, session, document_id, *, organization_id, expected_version, expected_content_sha256,
    ):
        from modules.sales.invoice_issuance import (
            InvoiceLateReservationReceipt,
            unreserved_issuance_anchor,
            verified_receipt,
        )

        facts = await self.invoice_financial_source(
            session, document_id, organization_id=organization_id,
            expected_version=expected_version, expected_content_sha256=expected_content_sha256,
        )
        doc = await session.get(DealDocument, document_id)
        receipt = await verified_receipt(session, doc, organization_id)
        unreserved_issuance_anchor(doc, organization_id, receipt)
        if await session.get(InvoiceLateReservationReceipt, document_id, populate_existing=True) is not None:
            raise ValueError("Cancellation requires a genuine unreserved ERP original")
        if doc.superseded_by_id is not None:
            from modules.sales.invoice_cancellation import orm_cancellation_receipt

            if doc.status != "cancelled" or not await session.run_sync(
                    lambda sync: orm_cancellation_receipt(sync.connection(), doc)):
                raise ValueError("Superseded invoice cancellation requires reconciliation")
        # WMS still verifies that the issued invoice has no stock history.
        return {**facts, "reserve_mode": doc.reserve_mode, "reserve_status": "unreserved",
                "reservation_digest": None, "allocations": [], "operation": "cancellation",
                "fulfillment_allowed": False}

    async def invoice_organization(self, session, document_id):
        if type(document_id) is not int or document_id <= 0:
            raise ValueError("An exact positive invoice ID is required")
        organization_id = await session.scalar(select(DealOwnership.organization_id)
            .join(DealDocument, DealDocument.deal_id == DealOwnership.deal_id)
            .where(DealDocument.id == document_id))
        if type(organization_id) is not int or organization_id <= 0:
            raise ValueError("Invoice organization must be explicitly confirmed")
        return organization_id

    async def shipment_package_event_owner(self, session, payload):
        fields = ("package_id", "deal_id", "invoice_id", "contract_id")
        if any(type(payload.get(k)) is not int or not 0 < payload[k] <= 2147483647 for k in fields):
            return None
        package = await session.get(DocumentPackage, payload["package_id"])
        if (package is None or package.deal_id != payload["deal_id"] or package.invoice_id != payload["invoice_id"]
                or package.contract_id != payload["contract_id"] or package.content_sha256 != payload.get("content_sha256")):
            return None
        invoice, contract = await session.get(DealDocument, package.invoice_id), await session.get(DealDocument, package.contract_id)
        if (invoice is None or contract is None or invoice.deal_id != package.deal_id or contract.deal_id != package.deal_id
                or invoice.kind != "invoice" or contract.kind != "contract"
                or invoice.content_sha256 != payload.get("invoice_sha256")
                or contract.content_sha256 != payload.get("contract_sha256")):
            return None
        return await self.invoice_organization(session, package.invoice_id)

    async def invoice_reservation(self, session, document_id, *, read_only=False, include_unreserved=False):
        if type(document_id) is not int or document_id <= 0:
            raise ValueError("An exact positive invoice ID is required")
        deal_id = await session.scalar(select(DealDocument.deal_id).where(DealDocument.id == document_id))
        if deal_id is None:
            raise ValueError("Reservation invoice does not exist")
        stmt = select(DealDocument).where(DealDocument.id == document_id).execution_options(populate_existing=True)
        if not read_only:
            # Same lock order as invoice lifecycle changes; caller retains locks.
            await lock_deal(session, deal_id)
            stmt = stmt.with_for_update()
        doc = await session.scalar(stmt)
        owner = await session.get(DealOwnership, deal_id, populate_existing=read_only)
        if owner is None or type(owner.organization_id) is not int or owner.organization_id <= 0:
            raise ValueError("Invoice organization must be explicitly confirmed")
        from modules.sales.invoice_issuance import (
            InvoiceLateReservationReceipt,
            effective_reservation_digest,
            receipt_anchor,
            unreserved_issuance_anchor,
            verified_receipt,
        )
        receipt = await verified_receipt(session, doc, owner.organization_id) if doc is not None else None
        unreserved = (read_only and include_unreserved and doc is not None
                      and doc.reserve_mode == "on_order" and doc.reserve_status == "unreserved")
        if (doc is None or doc.deal_id != deal_id or doc.kind != "invoice" or not doc.content_sha256
                or not doc.original_html or not doc.issued_at
                or (doc.status not in {"posted", "paid", "cancelled"} and not (doc.status == "issued" and receipt))
                or (doc.reserve_status not in {"reserved", "released"} and not unreserved)):
            raise ValueError("Issued invoice with a known reservation state is required")
        if digest(doc.original_html) != doc.content_sha256:
            raise ValueError("Original invoice integrity requires reconciliation")
        snapshot = doc.snapshot_json
        lines = snapshot.get("items") if isinstance(snapshot, dict) else None
        if not isinstance(lines, list) or not lines:
            raise ValueError("Original invoice items are required")
        quantities = {}
        stock_lines = []
        for line_no, line in enumerate(lines, 1):
            if not isinstance(line, dict):
                raise ValueError("Original invoice line is invalid")
            sku = line.get("sku_code")
            # Non-stock lines (e.g. services) cannot authorize stock movements.
            if sku is None:
                continue
            if not isinstance(sku, str) or not sku.strip() or len(sku) > 64:
                raise ValueError("Original invoice SKU is invalid")
            raw = line.get("qty")
            if isinstance(raw, (bool, float)):
                raise ValueError("Original invoice quantity must be exact")
            try:
                qty = Decimal(str(raw))
            except (InvalidOperation, ValueError):
                raise ValueError("Original invoice quantity is invalid") from None
            if (not qty.is_finite() or qty <= 0 or qty >= Decimal("1000000000000")
                    or qty != qty.quantize(Decimal("0.01"))):
                raise ValueError("Original invoice quantity is outside the supported range")
            quantities[sku] = quantities.get(sku, Decimal("0")) + qty
            stock_lines.append({"line_no": line_no, "sku_code": sku, "qty": format(qty, ".2f")})
        if not quantities:
            raise ValueError("Invoice contains no stock items")
        qualified = {}
        if unreserved:
            anchor = unreserved_issuance_anchor(doc, owner.organization_id, receipt)
            if await session.get(InvoiceLateReservationReceipt, document_id, populate_existing=True) is not None:
                raise ValueError("Unreserved invoice has a later reservation receipt")
            qualified = {"issuance_receipt": anchor, "reservation_digest": None, "allocations": [],
                         "reserve_mode": doc.reserve_mode}
        elif receipt:
            reservation_digest = await effective_reservation_digest(session, doc, receipt)
            if not reservation_digest:
                raise ValueError("Invoice requires a confirmed reservation before warehouse fulfillment")
            qualified = {"issuance_receipt": receipt_anchor(receipt), "reservation_digest": reservation_digest}
        return {"document_id": doc.id, "deal_id": deal_id, "organization_id": owner.organization_id, **qualified,
                "version": doc.version, "content_sha256": doc.content_sha256,
                "reserve_status": doc.reserve_status,
                "lines": stock_lines,
                "quantities": {sku: format(qty, ".2f") for sku, qty in sorted(quantities.items())}}

    async def invoice_financial_source(
        self, session, document_id, *, organization_id,
        expected_version, expected_content_sha256,
    ):
        """Verify receivable evidence; no reservation, shipment or cash assertion.

        Internal outbox caller holds the explicit organization lock and owns the
        transaction. Refresh source under existing deal/document lock order.
        A delayed issuance event receives current terminal state, never demand
        resurrected from its old payload. Unknown legacy ownership stays held.
        """
        if (type(document_id) is not int or document_id <= 0
                or type(organization_id) is not int or organization_id <= 0
                or type(expected_version) is not int or expected_version <= 0
                or not isinstance(expected_content_sha256, str)
                or len(expected_content_sha256) != 64
                or any(c not in "0123456789abcdef" for c in expected_content_sha256)):
            raise ValueError("Exact financial invoice identity is required")
        if await self.invoice_organization(session, document_id) != organization_id:
            raise ValueError("Financial invoice organization does not match")
        deal_id = await session.scalar(select(DealDocument.deal_id).where(DealDocument.id == document_id))
        if deal_id is None:
            raise ValueError("Financial invoice does not exist")
        await lock_deal(session, deal_id)
        doc = await session.scalar(select(DealDocument).where(DealDocument.id == document_id)
                                   .with_for_update().execution_options(populate_existing=True))
        owner = await session.get(DealOwnership, deal_id, populate_existing=True)
        if (doc is None or doc.deal_id != deal_id or owner is None
                or owner.organization_id != organization_id or doc.kind != "invoice"
                or doc.version != expected_version or doc.content_sha256 != expected_content_sha256
                or doc.status not in {"issued", "posted", "paid", "cancelled", "rejected"}):
            raise ValueError("Financial invoice source identity does not match")
        from modules.sales.invoice_issuance import InvoiceIssuanceReceipt

        receipt = await session.get(InvoiceIssuanceReceipt, doc.id)
        return self.financial_source_values(doc, organization_id, receipt)

    @staticmethod
    def financial_source_values(doc, organization_id, receipt):
        from modules.sales.invoice_issuance import receipt_anchor, verified_receipt_values

        receipt = verified_receipt_values(doc, organization_id, receipt)
        if receipt is None:
            raise ValueError("Financial invoice requires its confirmed issuance receipt")
        snapshot = doc.snapshot_json
        raw_amount = snapshot.get("amount")
        if not isinstance(raw_amount, str):
            raise ValueError("Financial invoice amount must be exact")
        try:
            amount = Decimal(raw_amount)
        except InvalidOperation:
            raise ValueError("Financial invoice amount is invalid") from None
        if (not amount.is_finite() or amount < 0 or amount >= Decimal("1000000000000")
                or amount != amount.quantize(Decimal("0.01")) or amount != doc.amount):
            raise ValueError("Financial invoice amount does not match")
        currency = snapshot.get("currency")
        if (not isinstance(currency, str) or len(currency) != 3
                or any(c not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ" for c in currency)):
            raise ValueError("Financial invoice currency is not confirmed")
        raw_date = snapshot.get("document_date")
        if not isinstance(raw_date, str):
            raise ValueError("Financial invoice operation date is required")
        try:
            operation_date = date.fromisoformat(raw_date)
        except ValueError:
            raise ValueError("Financial invoice operation date is invalid") from None
        if operation_date.isoformat() != raw_date:
            raise ValueError("Financial invoice operation date must be canonical ISO")
        term = None
        if "fixed_payment_term" in snapshot:
            from modules.sales.schemas import FixedInvoicePaymentTerm

            term = FixedInvoicePaymentTerm.model_validate(snapshot["fixed_payment_term"])
            if term.payment_text() != snapshot.get("payment_terms"):
                raise ValueError("Payment deadline does not match the original invoice terms")
        return {"document_id": doc.id, "deal_id": doc.deal_id, "organization_id": organization_id,
                "version": doc.version, "content_sha256": doc.content_sha256,
                "issuance_receipt": receipt_anchor(receipt), "number": doc.number,
                "amount": format(amount, ".2f"), "currency": currency,
                **({"fixed_payment_term": term.model_dump(mode="json")} if term else {}),
                "document_date": raw_date, "issued_at": doc.issued_at,
                "document_status": doc.status, "supersedes_id": doc.supersedes_id,
                "superseded_by_id": doc.superseded_by_id,
                "collectible": doc.status in {"issued", "posted", "paid"} and doc.superseded_by_id is None}

    async def invoice_shipment_valuation_source(
        self, session, document_id, *, organization_id, expected_version, expected_content_sha256,
        read_only=False,
    ):
        if read_only:
            from modules.sales.invoice_issuance import InvoiceIssuanceReceipt

            doc = await session.scalar(select(DealDocument).join(
                DealOwnership, DealOwnership.deal_id == DealDocument.deal_id,
            ).where(
                DealDocument.id == document_id, DealDocument.kind == "invoice",
                DealDocument.version == expected_version, DealDocument.content_sha256 == expected_content_sha256,
                DealOwnership.organization_id == organization_id,
            ).execution_options(populate_existing=True))
            if doc is None:
                raise ValueError("Financial invoice source identity does not match")
            receipt = await session.get(InvoiceIssuanceReceipt, document_id)
            source = self.financial_source_values(doc, organization_id, receipt)
        else:
            source = await self.invoice_financial_source(
                session, document_id, organization_id=organization_id,
                expected_version=expected_version, expected_content_sha256=expected_content_sha256,
            )
            doc = await session.get(DealDocument, document_id)
        lines = doc.snapshot_json.get("lines")
        if not isinstance(lines, list) or not lines or any(not isinstance(row, dict) for row in lines):
            raise ValueError("Issued invoice has no frozen commercial lines")
        fields = ("line_no", "line_kind", "sku_code", "qty", "net", "tax", "total", "currency", "vat_rate")
        return {**source, "lines": [{field: row.get(field) for field in fields} for row in lines],
                "transaction_basis": await self.shipment_transaction_basis(session, doc)}

    @staticmethod
    async def shipment_transaction_basis(session, invoice, *, include_contract_date=False):
        """Read the exact saved package. Write callers hold org/deal/invoice locks."""
        packages = (await session.scalars(select(DocumentPackage).where(
            DocumentPackage.invoice_id == invoice.id,
        ).order_by(DocumentPackage.id).limit(2))).all()
        if len(packages) != 1:
            return {"status": "blocked", "code": "ambiguous_packages" if packages else "missing_package"}
        package = packages[0]
        contract = await session.get(DealDocument, package.contract_id, populate_existing=True)
        try:
            if (package.deal_id != invoice.deal_id or contract is None or contract.deal_id != invoice.deal_id
                    or contract.kind != "contract" or contract.status not in {"issued", "posted", "paid"}
                    or contract.superseded_by_id is not None
                    or type(contract.version) is not int or contract.version < 1
                    or not isinstance(contract.number, str) or not contract.number.strip()):
                raise ValueError("Invalid contract link")
            reference = contract_invoice_reference(contract)
            if reference is not None and reference != (invoice.id, invoice.version):
                raise ValueError("The contract references a different invoice version")
            require_same_package_parties(invoice, contract)
            buyer = invoice.snapshot_json["buyer"]
            if (buyer.get("counterparty_id") != invoice.snapshot_json["party"]["legal_entity_id"]
                    or type(buyer.get("counterparty_id")) is not int or buyer["counterparty_id"] <= 0
                    or not isinstance(buyer.get("name"), str) or not buyer["name"].strip()):
                raise ValueError("Invalid invoice buyer")
            if (digest(package.original_html) != package.content_sha256
                    or package.original_html != package_html(invoice, contract)):
                raise ValueError("Invalid original package")
        except (HTTPException, ValueError, TypeError, KeyError, AttributeError, InvalidOperation):
            return {"status": "blocked", "code": "unverified_package"}
        return {
            "status": "verified", "package_id": package.id, "package_sha256": package.content_sha256,
            "contract_id": contract.id, "contract_version": contract.version,
            "contract_number": contract.number, "contract_sha256": contract.content_sha256,
            "buyer_id": buyer["counterparty_id"], "buyer_name": buyer["name"], "buyer_unp": buyer.get("unp"),
            **({"contract_date": contract.contract_date} if include_contract_date else {}),
        }
