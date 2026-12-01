"""Read model for confirmed quantities of the selected invoice version."""
from decimal import Decimal

from fastapi import HTTPException


async def project(session, services, *, exact, deal_id, invoice):
    gateway = getattr(services.logistics, "invoice_receipt_facts", None)
    if gateway is None:
        return {"quantity_coverage": "unavailable"}
    try:
        totals, _, pickups = await gateway(session, exact=exact, deal_id=deal_id)
        if not totals:
            return {"quantity_coverage": "unknown"}
        if services.sales_source is None:
            return {"quantity_coverage": "unavailable"}
        facts = await services.sales_source.invoice_shipping_source(
            session, **exact.model_dump(), operation="historical_claim", read_only=True,
        )
        expected = {line["line_no"]: Decimal(line["qty"]) for line in facts["lines"]}
        if (facts["deal_id"] != deal_id or not totals.keys() <= expected.keys()
                or any(qty < 0 or qty > expected[number] for number, qty in totals.items())):
            return {"quantity_coverage": "requires_review"}
    except ValueError:
        return {"quantity_coverage": "requires_review"}
    except HTTPException as exc:
        if exc.status_code == 409:
            return {"quantity_coverage": "requires_review"}
        if exc.status_code == 503:
            return {"quantity_coverage": "unavailable"}
        raise

    lines = []
    for line in facts["lines"]:
        number = line["line_no"]
        label = facts["line_labels"][number]
        lines.append({
            "line_no": number, "name": label.get("name") or line["sku_code"], "unit": label.get("unit"),
            "ordered": line["qty"], "received": format(totals[number], ".2f") if number in totals else None,
        })
    coverage = "confirmed_zero"
    if totals == expected:
        coverage = "full"
    elif any(totals.values()):
        coverage = "partial"
    return {
        "quantity_coverage": coverage,
        "acceptance": {
            "lines": lines,
            "pickup_receipts": pickups,
            "has_non_stock_items": len(invoice.snapshot_json["items"]) != len(expected),
        },
    }
