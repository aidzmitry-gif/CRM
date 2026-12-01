"""Read-only shipment projection for deal and client document registers.

Sales owns the register view; WMS remains the source of shipment evidence.
The projection never calls an internal WMS ORM model directly and never labels
an internal act as a statutory TN/TTN.
"""
from collections import defaultdict
from datetime import datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from sqlalchemy import and_, or_, select

from config.access import is_package_allowed
from core.domain.models import User


async def invoice_progress(session, core, *, exact, deal_id, document, user):
    """Read quantities for one issued invoice without using mutable stock balances."""
    services = core.services
    source = getattr(getattr(services, "sales_source", None), "invoice_shipping_source", None)
    acts = getattr(getattr(services, "wms_reservations", None), "invoice_shipments_register", None)
    if not callable(source) or not callable(acts):
        return {"status": "unavailable", "lines": []}
    try:
        invoice = await source(session, **exact.model_dump(), operation="shipment_progress", read_only=True)
        register = await acts(session, exact.organization_id, [exact.document_id], invoice_source=invoice)
        if (invoice["deal_id"] != deal_id or register["status"] != "internal_acts_only"
                or register["tn_ttn_status"] != "not_certified"):
            return {"status": "requires_review", "lines": []}
        lines = {row["line_no"]: row for row in invoice["lines"]}
        ordered = {number: Decimal(row["qty"]) for number, row in lines.items()}
        issued = defaultdict(Decimal)
        warehouses = defaultdict(lambda: defaultdict(Decimal))
        act_ids = set()
        for act in register["items"]:
            if (act["status"] != "verified_internal_act" or act["document_id"] != exact.document_id
                    or act["document_version"] != exact.expected_version
                    or act["content_sha256"] != exact.expected_content_sha256 or act["act_id"] in act_ids
                    or not act["lines"]):
                return {"status": "requires_review", "lines": []}
            act_ids.add(act["act_id"])
            for row in act["lines"]:
                number, quantity = row["line_no"], Decimal(row["qty"])
                if (number not in lines or row["sku_code"] != lines[number]["sku_code"]
                        or not quantity.is_finite() or quantity <= 0 or issued[number] + quantity > ordered[number]):
                    return {"status": "requires_review", "lines": []}
                issued[number] += quantity
                warehouses[number][row["warehouse"]] += quantity

        allocations = defaultdict(dict)
        initial_totals = defaultdict(Decimal)
        reserved_totals = defaultdict(Decimal)
        for row in register["reserves"]:
            number, warehouse = row["line_no"], row["warehouse"]
            initial, reserved = Decimal(row["initial"]), Decimal(row["reserved"])
            if (number not in lines or row["sku_code"] != lines[number]["sku_code"]
                    or warehouse in allocations[number] or not initial.is_finite() or not reserved.is_finite()
                    or initial <= 0 or reserved < 0):
                return {"status": "requires_review", "lines": []}
            released = initial - reserved - warehouses[number].get(warehouse, Decimal(0))
            if released < 0:
                return {"status": "requires_review", "lines": []}
            initial_totals[number] += initial
            reserved_totals[number] += reserved
            allocations[number][warehouse] = {
                "warehouse": warehouse, "reserved": format(reserved, ".2f"), "released": format(released, ".2f"),
            }
        unreserved = invoice["reserve_status"] == "unreserved"
        if (initial_totals != ({} if unreserved else ordered)
                or any(places.keys() - allocations[number].keys() for number, places in warehouses.items())):
            return {"status": "requires_review", "lines": []}
    except (ValueError, KeyError, TypeError, InvalidOperation):
        return {"status": "requires_review", "lines": []}
    except HTTPException as exc:
        if exc.status_code != 409:
            raise
        return {"status": "requires_review", "lines": []}

    inbound = getattr(getattr(services, "procurement_source", None), "deal_inbound_supply", None)
    incoming = None
    if invoice["current_invoice"] and callable(inbound):
        incoming = await inbound(session, exact.organization_id, deal_id, document_id=exact.document_id)

    cargo_lookup = getattr(services.wms_reservations, "invoice_open_cargo", None)
    cargos = []
    if invoice["current_invoice"] and not unreserved and callable(cargo_lookup):
        cargos = await cargo_lookup(session, core, exact, deal_id)
        for cargo in cargos:
            for row in cargo.get("lines", []):
                label = invoice["line_labels"][row["line_no"]]
                row["name"] = label.get("name") or lines[row["line_no"]]["sku_code"]
                row["unit"] = label.get("unit")

    issued_details = await _issued_act_details(session, services.wms_reservations, exact, register["items"])
    amounts = await _byn_invoice_amounts(session, services, exact, document, user, invoice, register["items"])
    return {
        "status": "unreserved" if unreserved else "confirmed",
        "tn_ttn_status": register["tn_ttn_status"],
        "inbound_supply": incoming,
        "lines": [{
            "line_no": number, "sku_code": row["sku_code"],
            "name": invoice["line_labels"][number].get("name") or row["sku_code"],
            "unit": invoice["line_labels"][number].get("unit"),
            "ordered": row["qty"], "issued": format(issued[number], ".2f"),
            "remaining": format(ordered[number] - issued[number], ".2f"),
            "reserved": format(reserved_totals[number], ".2f"),
            "released": format(initial_totals[number] - issued[number] - reserved_totals[number], ".2f"),
            "reserve_by_warehouse": [allocation for _, allocation in sorted(allocations[number].items())],
            "issued_by_warehouse": [
                {"warehouse": warehouse, "issued": format(quantity, ".2f")}
                for warehouse, quantity in sorted(warehouses[number].items())
            ],
        } for number, row in lines.items()],
        "act_ids": sorted(act_ids),
        "open_cargos": cargos,
        "issued_act_details": issued_details,
        **({"byn_amounts": amounts} if amounts is not None else {}),
    }


async def _issued_act_details(session, gateway, exact, acts):
    if not acts:
        return {}
    actors = {act["actor"] for act in acts}
    users = (await session.execute(select(User.username, User.keycloak_user_id, User.full_name).where(
        or_(User.keycloak_user_id.in_(actors), and_(User.keycloak_user_id.is_(None), User.username.in_(actors))),
    ))).all()
    names = defaultdict(list)
    for username, oidc, full_name in users:
        label = (full_name or "").strip()
        names[oidc or username].append(label if label and label not in {username, oidc} else None)
    details = {
        act["act_id"]: {
            "issuer_name": names[act["actor"]][0] if len(names[act["actor"]]) == 1 else None,
            "warehouses": sorted({line["warehouse"] for line in act["lines"]}),
        } for act in acts
    }
    waybills = defaultdict(list)
    for gateway_method in ("invoice_paper_waybills", "invoice_electronic_waybills"):
        read = getattr(gateway, gateway_method, None)
        if not callable(read):
            continue
        try:
            rows = await read(session, exact.organization_id, [exact.document_id])
        except HTTPException as exc:
            if exc.status_code != 409:
                raise
            continue
        for row in rows:
            if row["status"] != "issued" or row["document_id"] != exact.document_id or row["act_id"] not in details:
                continue
            if "series" in row:
                label = f"{'ТН-2' if row['kind'] == 'tn' else 'ТТН-1'} № {row['series']} {row['number']}"
            else:
                label = f"Электронная ТТН-1 № {row['number']}"
            waybills[row["act_id"]].append(label)
    for act_id, labels in waybills.items():
        if len(labels) == 1:
            details[act_id]["waybill"] = labels[0]
    return details


async def _byn_invoice_amounts(session, services, exact, document, user, invoice, acts):
    from modules.sales.invoice_money_basis import evaluate_invoice_money_basis
    from modules.sales.invoice_settlements import collectible_receivable, settlement_ready

    accounting = getattr(services, "accounting", None)
    if not callable(getattr(accounting, "byn_invoice_returns", None)):
        return None
    if not await settlement_ready(session, exact.organization_id, document):
        return None

    org = exact.organization_id
    today = datetime.now(ZoneInfo("Europe/Minsk")).date()
    basis = await evaluate_invoice_money_basis(session, org, user, document, accounting)
    confirmed = basis.money_state not in {"no_receipts", "history_unknown"} \
        and "cancelled_invoice_money_review_required" not in basis.blockers
    paid = basis.received - basis.refunded if confirmed else None
    debt = {"status": "invoice_unavailable", "amount": None}
    if invoice["current_invoice"]:
        debt = collectible_receivable(
            {"collectible": True, "amount": document.amount, "document_status": document.status},
            await accounting.invoice_receivable(session, org, user, document.id, "BYN", today),
        )
    returns = await accounting.byn_invoice_returns(session, org, user, document.id, document.version, acts, today)
    return {"amount": format(document.amount, ".2f"), "received": format(basis.received, ".2f") if confirmed else None,
            "payment_refunded": format(basis.refunded, ".2f") if confirmed and basis.refunded > 0 else None,
            "remaining": format(max(document.amount - paid, Decimal(0)), ".2f") if paid is not None else None,
            "issued_debt": debt["amount"] if debt["status"] in {"open", "settled"} else None,
            "returns": returns}


async def project(core, session, organization_id: int, document_ids: list[int], user) -> dict:
    gateway = getattr(getattr(core, "services", None), "wms_reservations", None)
    method = getattr(gateway, "invoice_shipments_register", None)
    if not callable(method):
        return {"status": "unavailable", "tn_ttn_status": "not_connected", "items": []}
    wms_reader = is_package_allowed("wms", user.roles)
    read_options = {"original_reader": (core, user)} if wms_reader else {}
    result = await method(session, organization_id, document_ids, **read_options)
    if not isinstance(result, dict) or result.get("status") != "internal_acts_only" \
            or result.get("tn_ttn_status") != "not_certified" or not isinstance(result.get("items"), list):
        raise HTTPException(503, "Shipment register returned an invalid source projection")
    if not result["items"]:
        return result
    rows = result["items"]
    authorized_documents = set(document_ids)
    if any(row["document_id"] not in authorized_documents or row["status"] != "verified_internal_act" for row in rows):
        raise HTTPException(503, "Shipment register returned an invalid source projection")
    rows = [{**row, "can_open_wms_original": wms_reader and row.get("can_open_wms_original") is True}
            for row in rows]
    if is_package_allowed("accounting", user.roles):
        return {**result, "items": rows}
    keys = list(dict.fromkeys(row["source_key"] for row in rows))
    lookup = getattr(getattr(core.services, "accounting", None), "sales_shipment_draft_summaries", None)
    summaries = await lookup(session, organization_id, keys) if callable(lookup) else {}
    return {**result, "items": [{**row, "draft_summaries": summaries.get(row["source_key"])} for row in rows]}
