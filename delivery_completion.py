"""Evaluate physical receipt coverage of a deal's current issued invoices."""
from decimal import Decimal

from fastapi import HTTPException
from sqlalchemy import select

from core.services.logistics import ExactInvoiceIdentity
from modules.sales.deal_loss import pending
from modules.sales.models import DealDocument


async def can_close(session, services, *, deal_id, organization_id, trigger):
    if organization_id is None or await pending(session, deal_id) is not None:
        return False
    documents = list(await session.scalars(select(DealDocument).where(
        DealDocument.deal_id == deal_id,
        DealDocument.kind == "invoice",
        DealDocument.superseded_by_id.is_(None),
        DealDocument.status.not_in(("draft", "cancelled")),
    ).order_by(DealDocument.id).execution_options(populate_existing=True)))
    logistics = services.logistics
    originals = services.sales_source
    if not documents:
        return False
    if logistics is None or originals is None:
        raise HTTPException(503, "Сведения о приёмке временно недоступны.")
    trigger_verified = False
    reference, receipt_id = trigger
    for document in documents:
        try:
            exact = ExactInvoiceIdentity(
                organization_id=organization_id, document_id=document.id,
                expected_version=document.version, expected_content_sha256=document.content_sha256,
            )
            facts = await originals.invoice_shipping_source(
                session, **exact.model_dump(), operation="historical_claim",
            )
            items = document.snapshot_json["items"]
            lines = facts["lines"]
            if facts["deal_id"] != deal_id or len(items) != len(lines):
                return False
            totals, proofs = await logistics.accepted_invoice_quantities(session, exact=exact, deal_id=deal_id)
        except ValueError:
            return False
        except HTTPException as error:
            if error.status_code != 409:
                raise
            return False
        expected = {line["line_no"]: Decimal(line["qty"]) for line in lines}
        if totals != expected:
            return False
        trigger_verified = trigger_verified or proofs.get(reference) == receipt_id
    return trigger_verified
