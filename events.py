"""Обработчики событий модуля Sales."""
from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation, localcontext

from sqlalchemy import select, text, update

logger = logging.getLogger("aios.sales")

DEAL_REOPENED_EVENT = "sales.deal.reopened"


def _handoff_deal_id(raw, *, strict: bool) -> int | None:
    """Return a canonical Deal integer; canonical strings are only a legacy fallback."""
    if raw is None or raw == "":
        return None
    value: int | None = None
    if type(raw) is int:
        value = raw
    elif type(raw) is str and raw.isascii() and raw.isdecimal() and 1 <= len(raw) <= 10:
        parsed = int(raw)
        if str(parsed) == raw:
            value = parsed
    if value is not None and 1 <= value <= 2_147_483_647:
        return value
    if strict:
        raise ValueError("sales.deal.won requires a canonical positive 32-bit deal_id")
    return None


_WIN_ID_MAX = 2_147_483_647
_WIN_MONEY_MAX = Decimal("1000000000000")
_WIN_COST_MAX = Decimal("10000000000")
_WIN_GROSS_FORMULA = "sum((DealItem.unit_price - LandedCost.unit_landed_cost_byn) * DealItem.qty)"
_WIN_GROSS_BASIS = "legacy management estimate; no currency conversion"
_WIN_COST_SELECTION = "actual_first_then_fixed_at_desc_then_id_desc"


def _win_snapshot_gross_result(
    items: list[dict], *, landed_cost_snapshot_available: bool,
) -> tuple[str | None, str | None]:
    """Derive the frozen preliminary estimate and its sole valid unavailability reason."""
    if type(landed_cost_snapshot_available) is not bool:
        raise RuntimeError("sales.deal.won snapshot has invalid landed-cost snapshot flag")
    if not items:
        return None, "no_items"
    if not landed_cost_snapshot_available:
        if any(item.get("landed_cost_byn") is not None
               or item.get("landed_cost_provenance") is not None for item in items):
            raise RuntimeError("sales.deal.won snapshot has cost inputs without their source relation")
        return None, "landed_cost_snapshot_unavailable"

    # Numeric(14,2) quantity/price and Numeric(14,4) landed cost produce at most
    # 30 significant digits per line. Add enough guard digits for any row count so
    # signed cancellation and summation do not inherit the process Decimal context.
    with localcontext() as context:
        context.prec = 40 + len(str(max(1, len(items))))
        gross = Decimal("0")
        for item in items:
            if item.get("sku_code") is None:
                return None, "sku_missing"
            unit_price = _win_snapshot_decimal(
                item.get("unit_price"), "unit price", nullable=True, decimal_places=2,
                max_abs=_WIN_MONEY_MAX, min_value=Decimal("0"),
            )
            if unit_price is None:
                return None, "line_price_missing"
            cost = _win_snapshot_decimal(
                item.get("landed_cost_byn"), "landed cost", nullable=True, decimal_places=4,
                max_abs=_WIN_COST_MAX, min_value=Decimal("0"),
            )
            if cost is None:
                source = item.get("landed_cost_provenance")
                if isinstance(source, dict) and source.get("cost_value_valid") is False:
                    return None, "landed_cost_invalid"
                return None, "landed_cost_missing"
            qty = _win_snapshot_decimal(
                item.get("qty"), "item quantity", decimal_places=2,
                max_abs=_WIN_MONEY_MAX, min_value=Decimal("0"), min_exclusive=True,
            )
            assert qty is not None
            gross += (unit_price - cost) * qty

        # Half-up rounding may cross Numeric(14,2)'s exclusive 1e12 limit.
        # Reject at the exact rounding boundary before quantize, then verify the
        # stored two-place result as a second guard. Do not early-bound partial sums:
        # positive and negative lines may legitimately cancel.
        rounding_limit = _WIN_MONEY_MAX - Decimal("0.005")
        if not gross.is_finite() or abs(gross) >= rounding_limit:
            return None, "gross_profit_estimate_out_of_range"
        try:
            rounded = gross.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        except InvalidOperation:
            return None, "gross_profit_estimate_out_of_range"
        if not rounded.is_finite() or abs(rounded) >= _WIN_MONEY_MAX:
            return None, "gross_profit_estimate_out_of_range"
        if rounded == 0:
            rounded = Decimal("0.00")
        return format(rounded, ".2f"), None


def _win_snapshot_decimal(
    raw,
    field: str,
    *,
    nullable: bool = False,
    decimal_places: int | None = None,
    max_abs: Decimal | None = None,
    min_value: Decimal | None = None,
    min_exclusive: bool = False,
) -> Decimal | None:
    if raw is None and nullable:
        return None
    if type(raw) is not str:
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}")
    try:
        value = Decimal(raw)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}") from exc
    if not value.is_finite() or format(value, "f") != raw:
        raise RuntimeError(f"sales.deal.won snapshot has non-canonical {field}")
    if max_abs is not None and abs(value) >= max_abs:
        raise RuntimeError(f"sales.deal.won snapshot has out-of-range {field}")
    if min_value is not None and (value < min_value or (min_exclusive and value == min_value)):
        raise RuntimeError(f"sales.deal.won snapshot has out-of-range {field}")
    if decimal_places is not None:
        if value.as_tuple().exponent < -decimal_places:
            raise RuntimeError(f"sales.deal.won snapshot has invalid scale for {field}")
    return value


def _win_snapshot_iso_date(raw, field: str) -> None:
    if raw is None:
        return
    if not isinstance(raw, str):
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}")
    try:
        if date.fromisoformat(raw).isoformat() != raw:
            raise ValueError
    except ValueError as exc:
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}") from exc


def _win_snapshot_iso_datetime(raw, field: str) -> None:
    if not isinstance(raw, str):
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}")
    try:
        if datetime.fromisoformat(raw).isoformat() != raw:
            raise ValueError
    except ValueError as exc:
        raise RuntimeError(f"sales.deal.won snapshot has invalid {field}") from exc


def _versioned_win_snapshot(payload: dict) -> dict | None:
    """Validate a captured win snapshot; only a wholly absent snapshot is legacy."""
    if not isinstance(payload, dict):
        raise RuntimeError("sales.deal.won event payload is invalid")
    has_version = "sales_snapshot_version" in payload
    has_snapshot = "sales_snapshot" in payload
    if not has_version and not has_snapshot:
        return None
    if not has_version or not has_snapshot or type(payload.get("sales_snapshot_version")) is not int:
        raise RuntimeError("sales.deal.won snapshot envelope is incomplete")
    version = payload["sales_snapshot_version"]
    if version not in {1, 2}:
        raise RuntimeError("Unsupported sales.deal.won snapshot version")

    snapshot = payload["sales_snapshot"]
    required = {
        "deal_id", "number", "counterparty", "amount", "owner", "funnel", "items", "gross_profit",
    }
    if not isinstance(snapshot, dict) or not required.issubset(snapshot):
        raise RuntimeError("sales.deal.won snapshot is incomplete")
    deal_id = _handoff_deal_id(payload.get("deal_id"), strict=True)
    if (type(payload.get("deal_id")) is not int or type(snapshot.get("deal_id")) is not int
            or snapshot["deal_id"] != deal_id):
        raise RuntimeError("sales.deal.won snapshot Deal ID does not match its envelope")
    for key in ("number", "funnel"):
        if not isinstance(snapshot.get(key), str):
            raise RuntimeError(f"sales.deal.won snapshot has invalid {key}")
    for key in ("counterparty", "owner"):
        if snapshot.get(key) is not None and not isinstance(snapshot.get(key), str):
            raise RuntimeError(f"sales.deal.won snapshot has invalid {key}")
    amount = _win_snapshot_decimal(
        snapshot["amount"], "amount", decimal_places=2, max_abs=_WIN_MONEY_MAX,
    )

    envelope_amount = payload.get("amount")
    if type(envelope_amount) not in (int, float):
        raise RuntimeError("sales.deal.won snapshot amount does not match its envelope")
    try:
        parsed_envelope_amount = Decimal(str(envelope_amount))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise RuntimeError("sales.deal.won snapshot amount does not match its envelope") from exc
    if (not parsed_envelope_amount.is_finite() or abs(parsed_envelope_amount) >= _WIN_MONEY_MAX
            or parsed_envelope_amount.quantize(Decimal("0.01")) != parsed_envelope_amount
            or parsed_envelope_amount != amount
            or payload.get("number") != snapshot["number"]
            or payload.get("owner") != snapshot["owner"]
            or payload.get("entity_ref") != f"deal:{deal_id}"):
        raise RuntimeError("sales.deal.won snapshot does not match its event envelope")

    if not isinstance(snapshot["items"], list):
        raise RuntimeError("sales.deal.won snapshot items are invalid")
    seen_item_ids: set[int] = set()
    for item in snapshot["items"]:
        item_required = {
            "item_id", "sku_id", "sku_code", "title", "qty", "unit_price",
            "catalog_price_version_id", "catalog_price_selected_on",
        }
        if not isinstance(item, dict) or not item_required.issubset(item):
            raise RuntimeError("sales.deal.won snapshot contains an incomplete item")
        item_id, sku_id = item["item_id"], item["sku_id"]
        if (type(item_id) is not int or not 1 <= item_id <= _WIN_ID_MAX or item_id in seen_item_ids
                or type(sku_id) is not int or not 1 <= sku_id <= _WIN_ID_MAX):
            raise RuntimeError("sales.deal.won snapshot contains an invalid item identity")
        seen_item_ids.add(item_id)
        if any(item[key] is not None and not isinstance(item[key], str)
               for key in ("sku_code", "title")) or ((item["sku_code"] is None) != (item["title"] is None)):
            raise RuntimeError("sales.deal.won snapshot contains invalid SKU text")
        _win_snapshot_decimal(
            item["qty"], "item quantity", decimal_places=2,
            max_abs=_WIN_MONEY_MAX, min_value=Decimal("0"), min_exclusive=True,
        )
        _win_snapshot_decimal(
            item["unit_price"], "unit price", nullable=True, decimal_places=2,
            max_abs=_WIN_MONEY_MAX, min_value=Decimal("0"),
        )
        price_version_id = item["catalog_price_version_id"]
        selected_on = item["catalog_price_selected_on"]
        if ((price_version_id is None) != (selected_on is None)
                or (price_version_id is not None
                    and (type(price_version_id) is not int
                         or not 1 <= price_version_id <= _WIN_ID_MAX
                         or item["unit_price"] is not None))):
            raise RuntimeError("sales.deal.won snapshot has invalid catalog-price identity")
        _win_snapshot_iso_date(selected_on, "catalog-price date")
        if version == 2:
            item_v2 = {"landed_cost_byn", "landed_cost_provenance"}
            if not item_v2.issubset(item):
                raise RuntimeError("sales.deal.won snapshot contains an incomplete cost input")
            cost = _win_snapshot_decimal(
                item["landed_cost_byn"], "landed cost", nullable=True, decimal_places=4,
                max_abs=_WIN_COST_MAX, min_value=Decimal("0"),
            )
            source = item["landed_cost_provenance"]
            if source is not None:
                source_required = {
                    "source_id", "shipment_id", "fixed_at", "fixed_at_valid", "stage", "fx_rate",
                    "fx_rate_valid", "fx_date", "fx_date_valid", "fx_rate_basis", "cost_value_valid",
                }
                if not isinstance(source, dict) or not source_required.issubset(source):
                    raise RuntimeError("sales.deal.won snapshot has incomplete landed-cost provenance")
                if (type(source["source_id"]) is not int
                        or not 1 <= source["source_id"] <= _WIN_ID_MAX
                        or (source["shipment_id"] is not None and not isinstance(source["shipment_id"], str))
                        or (source["stage"] is not None and not isinstance(source["stage"], str))
                        or type(source["fixed_at_valid"]) is not bool
                        or type(source["fx_rate_valid"]) is not bool
                        or type(source["fx_date_valid"]) is not bool
                        or type(source["cost_value_valid"]) is not bool):
                    raise RuntimeError("sales.deal.won snapshot has invalid landed-cost provenance")
                if source["fixed_at_valid"]:
                    _win_snapshot_iso_datetime(source["fixed_at"], "landed-cost fixed_at")
                elif source["fixed_at"] is not None:
                    raise RuntimeError("sales.deal.won snapshot has inconsistent landed-cost timestamp")
                if source["fx_date_valid"]:
                    _win_snapshot_iso_date(source["fx_date"], "landed-cost FX date")
                elif source["fx_date"] is not None:
                    raise RuntimeError("sales.deal.won snapshot has inconsistent landed-cost FX date")
                if source["fx_rate_basis"] is not None and not isinstance(source["fx_rate_basis"], str):
                    raise RuntimeError("sales.deal.won snapshot has invalid FX basis")
                if source["fx_rate_valid"]:
                    _win_snapshot_decimal(
                        source["fx_rate"], "landed FX rate", nullable=True, decimal_places=6,
                        max_abs=_WIN_MONEY_MAX, min_value=Decimal("0"), min_exclusive=True,
                    )
                elif source["fx_rate"] is not None:
                    raise RuntimeError("sales.deal.won snapshot has inconsistent landed-cost FX rate")
                if (source["cost_value_valid"] != (cost is not None)
                        or (cost is not None and (
                            not source["fixed_at_valid"] or source["shipment_id"] is None
                            or source["stage"] is None or not source["fx_date_valid"]
                        ))):
                    raise RuntimeError("sales.deal.won snapshot has inconsistent landed-cost input")
            elif cost is not None:
                raise RuntimeError("sales.deal.won snapshot omits landed-cost provenance")

    gross_profit = _win_snapshot_decimal(
        snapshot["gross_profit"], "gross profit estimate", nullable=True, decimal_places=2,
        max_abs=_WIN_MONEY_MAX,
    )
    if version == 2:
        if type(snapshot.get("landed_cost_snapshot_available")) is not bool:
            raise RuntimeError("sales.deal.won snapshot has invalid landed-cost snapshot flag")
        provenance = snapshot.get("gross_profit_provenance")
        required_provenance = {
            "formula", "basis", "price_currency", "cost_currency",
            "currency_comparability", "cost_selection", "reason",
        }
        if (snapshot.get("gross_profit_status") not in {"preliminary_estimate", "unavailable"}
                or not isinstance(provenance, dict)
                or not required_provenance.issubset(provenance)
                or provenance["formula"] != _WIN_GROSS_FORMULA
                or provenance["basis"] != _WIN_GROSS_BASIS
                or provenance["price_currency"] != "unknown"
                or provenance["cost_currency"] != "BYN"
                or provenance["currency_comparability"] != "unknown"
                or provenance["cost_selection"] != _WIN_COST_SELECTION
                or (provenance["reason"] is not None and not isinstance(provenance["reason"], str))):
            raise RuntimeError("sales.deal.won snapshot has invalid gross-profit provenance")
        expected_gross, expected_reason = _win_snapshot_gross_result(
            snapshot["items"],
            landed_cost_snapshot_available=snapshot["landed_cost_snapshot_available"],
        )
        expected_status = "preliminary_estimate" if expected_gross is not None else "unavailable"
        if (snapshot["gross_profit_status"] != expected_status
                or provenance["reason"] != expected_reason
                or ((gross_profit is None) != (expected_gross is None))
                or (gross_profit is not None and gross_profit != Decimal(expected_gross))):
            raise RuntimeError("sales.deal.won snapshot has inconsistent gross-profit status")
    return snapshot


async def on_deal_created(payload: dict) -> None:
    """Реакция на создание сделки. Пока только логирует (демонстрация шины событий)."""
    logger.info(
        "Sales: создана сделка %s — %s", payload.get("number"), payload.get("title")
    )


async def on_lead_converted(payload: dict, ctx) -> None:
    """Лид сконвертирован (модуль лидов) → создать сделку (leads → sales).

    Точка интеграции с репозиторием лидов через шину (§2.4/§2.5): модуль лидов не
    импортирует sales — он публикует ``leads.lead.converted``, а sales создаёт
    ``Deal`` (стадия ``new``, ответственный и приоритет из payload) и отвечает
    ``sales.deal.created`` с ``lead_id``/``deal_id``, по которому лид получает
    обратную ссылку на сделку.

    Позиции КП из ``payload.items`` переносятся в ``DealItem`` + сумма сделки —
    иначе конвертация теряет коммерческое предложение (денежный путь L4).
    """
    if ctx is None:
        return
    from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

    lead_id = payload.get("lead_id")
    if not lead_id:
        return
    from modules.sales.models import Deal, DealItem, PriceQuote
    strict = payload.get("crm_link_version") == 1
    if strict:
        from datetime import datetime, timezone

        from core.services.crm_access import CrmAccess
        gateway = ctx.services.crm_clients
        if gateway is None:
            raise RuntimeError("CRM client lookup unavailable")
        await gateway.resolve_link(ctx.session, actor=CrmAccess("own", payload["owner_id"]),
                                   client_id=payload["crm_client_id"], contact_id=payload.get("crm_contact_id"),
                                   expected_owner_id=payload["owner_id"], lock="shared")
        for raw in payload.get("items") or []:
            qty, price = Decimal(str(raw["qty"])), Decimal(str(raw["price"]))
            if not qty.is_finite() or not price.is_finite() or qty <= 0 or price < 0:
                raise ValueError("Invalid confirmed CRM lead money")
        stamp = payload.get("next_step_at")
        next_at = datetime.fromisoformat(stamp) if stamp else None
        if next_at is not None and next_at.tzinfo is not None:
            next_at = next_at.astimezone(timezone.utc).replace(tzinfo=None)
        if len(payload.get("next_step") or "") > 128:
            raise ValueError("CRM next step exceeds deal limit")

    # Идемпотентность (B2): шина at-least-once + синхронный relay_once в convert_lead → событие
    # может прийти дважды; Deal.number unique → повтор вставки = IntegrityError на commit ВНУТРИ
    # relay_once = poison ВСЕЙ шины на тике. Гард по существующей сделке (как в on_deal_won_handoff).
    number = f"CRM-LEAD-{lead_id}"
    def check_replay(existing):
        if strict and (existing.owner_id, existing.crm_client_id, existing.crm_contact_id) != (
            payload["owner_id"], payload["crm_client_id"], payload.get("crm_contact_id")):
            raise ValueError("Conflicting numeric lead conversion")

    existing = (await ctx.session.execute(select(Deal).where(Deal.number == number))).scalar_one_or_none()
    if existing is not None:
        check_replay(existing)
        return

    from modules.sales.stages import (
        DEFAULT_FUNNEL,
        INCOMING_DEAL_STAGE,
        require_incoming_deal_stage,
    )

    funnel = payload.get("funnel") or DEFAULT_FUNNEL
    await require_incoming_deal_stage(ctx.session, funnel)
    deal = Deal(
        number=number,
        title=payload.get("title") or "Лид",
        counterparty=payload.get("counterparty") or "Новый лид",
        owner=payload.get("owner", ""),
        # The producer validated this employee ID before committing conversion.
        # Keep its assignment snapshot if the account changes before delivery.
        # Legacy events have no numeric identity and retain display-only ownership.
        owner_id=payload.get("owner_id"),
        crm_client_id=payload.get("crm_client_id") if strict else None,
        crm_contact_id=payload.get("crm_contact_id") if strict else None,
        next_step=payload.get("next_step") if strict else None,
        next_step_at=next_at if strict else None,
        funnel=funnel,
        stage=INCOMING_DEAL_STAGE,
        priority=payload.get("priority", "Средний"),
    )
    if strict and ctx.session.get_bind().dialect.name == "postgresql":
        from sqlalchemy.exc import IntegrityError
        try:
            async with ctx.session.begin_nested():
                ctx.session.add(deal)
                await ctx.session.flush()
        except IntegrityError:
            existing = (await ctx.session.execute(select(Deal).where(Deal.number == number))).scalar_one_or_none()
            if existing is None:
                raise
            check_replay(existing)
            return
    else:
        ctx.session.add(deal)
        await ctx.session.flush()

    total = Decimal("0")
    for raw in payload.get("items") or []:
        try:
            sku_id = int(raw["sku_id"])
            qty = Decimal(str(raw["qty"])) if strict else Decimal(str(raw.get("qty") or 1))
            price = Decimal(str(raw["price"])) if strict else Decimal(str(raw.get("price") or 0))
        except (KeyError, TypeError, ValueError, InvalidOperation):
            if strict:
                raise
            continue
        if qty <= 0:
            continue
        # LeadItem.price уже учитывает скидку; discount_pct — только справочная метка.
        # Строка сохраняет переданную подтверждённую цену, включая явный ноль.
        # PriceQuote пополняет историю клиента, но не задаёт цену уже созданной строки.
        unit_price = price.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        ctx.session.add(DealItem(deal_id=deal.id, sku_id=sku_id, qty=qty, unit_price=unit_price))
        sku_code = (raw.get("sku_code") or "").strip()
        if unit_price > 0 and sku_code:
            ctx.session.add(
                PriceQuote(sku_code=sku_code, counterparty=deal.counterparty, price=unit_price)
            )
        # Сумма сделки совпадает с сохранёнными ценами строк и нетто будущего счёта.
        line = (unit_price * qty).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        total += line
    deal.amount = total

    lineage = {}
    if getattr(ctx, "event_id", None) is not None:
        from core.domain.models import OutboxEvent

        source_id = ctx.event_id
        source = await ctx.session.get(OutboxEvent, source_id) if type(source_id) is int and source_id > 0 else None
        if (type(source_id) is not int or source_id <= 0 or source is None
                or source.event_type != "leads.lead.converted"
                or source.version != 1 or not isinstance(source.payload, dict)
                or type(source.payload.get("lead_id")) is not int
                or source.payload["lead_id"] != lead_id):
            raise ValueError("Conversion source event identity does not match")
        lineage["source_converted_event_id"] = source_id
        converted_by = source.payload.get("converted_by")
        if strict and isinstance(converted_by, str) and 0 < len(converted_by) <= 128:
            from modules.sales.repository import record_initial_stage

            record_initial_stage(ctx.session, deal, by=converted_by)
    ctx.services.event_bus.emit(
        ctx.session,
        "sales.deal.created",
        {
            "number": deal.number,
            "title": deal.title,
            "lead_id": lead_id,
            "deal_id": deal.id,
            "entity_ref": f"deal:{deal.id}",
            **lineage,
        },
    )
    logger.info("Sales: из лида %s создана сделка %s (%d поз.)", lead_id, deal.number, len(payload.get("items") or []))


async def on_payment_paid(payload: dict, ctx) -> None:
    """Apply a confirmed payment only to its exact invoice identity.

    Legacy ref-only events are accepted only for a unique invoice number.
    A deal ID alone is never sufficient and never transfers money to a revision.
    """
    if ctx is None:
        return
    from modules.sales.documents import lock_deal
    from modules.sales.models import DealDocument

    doc_id = payload.get("document_id")
    if doc_id is not None:
        try:
            doc_id = int(doc_id)
        except (TypeError, ValueError):
            return
        docs = (await ctx.session.execute(select(DealDocument).where(DealDocument.id == doc_id))).scalars().all()
    elif payload.get("ref"):
        docs = (await ctx.session.execute(select(DealDocument).where(
            DealDocument.number == payload["ref"], DealDocument.kind == "invoice",
        ))).scalars().all()
    else:
        return
    if len(docs) != 1:
        logger.warning("Payment requires review: missing or ambiguous invoice identity")
        return
    doc = docs[0]
    await lock_deal(ctx.session, doc.deal_id)
    await ctx.session.refresh(doc)
    if doc.kind != "invoice" or doc.status not in {"posted", "paid", "cancelled"}:
        return
    if payload.get("ref") and payload["ref"] != doc.number:
        return
    if payload.get("deal_id") is not None and payload["deal_id"] != doc.deal_id:
        return
    if payload.get("content_sha256") and payload["content_sha256"] != doc.content_sha256:
        return
    if payload.get("document_version") and payload["document_version"] != doc.version:
        return
    if doc.status == "cancelled":
        # Keep the durable source event pending for reconciliation. A late
        # payment cannot resurrect an invoice or its released reservation.
        raise ValueError("Payment for a cancelled invoice requires reconciliation")
    doc.status = "paid"
    # Payment is not a warehouse issue. Keep the reservation until the exact
    # shipment consumes it; paid invoices are excluded from expiry release.
    logger.info("Sales: документ %s помечен оплаченным", doc.number)


async def on_shipment_delivered(payload: dict, ctx) -> None:
    """Legacy unbound events keep their original workflow on deals without invoices."""
    if "entity_ref" not in payload:
        await _close_delivered_deal(payload, ctx, receipt=None)


async def on_delivery_quantities_recorded(payload: dict, ctx) -> None:
    """Run the existing CRM transition after receipt quantities are committed."""
    if (type(payload.get("shipment_id")) is int and payload["shipment_id"] > 0
            and type(payload.get("confirmation_id")) is int and payload["confirmation_id"] > 0
            and payload.get("entity_ref") == f"shipment:{payload['shipment_id']}"):
        await _close_delivered_deal(payload, ctx, receipt=(payload["entity_ref"], payload["confirmation_id"]))


async def on_pickup_receipt_recorded(payload: dict, ctx) -> None:
    if (type(payload.get("act_id")) is int and payload["act_id"] > 0
            and type(payload.get("receipt_id")) is int and payload["receipt_id"] > 0
            and payload.get("entity_ref") == f"physical-act:{payload['act_id']}"):
        await _close_delivered_deal(payload, ctx, receipt=(payload["entity_ref"], payload["receipt_id"]))


async def _close_delivered_deal(payload, ctx, *, receipt):
    if ctx is None:
        return
    deal_id = _handoff_deal_id(payload.get("deal_id"), strict=False)
    if deal_id is None:
        return
    from fastapi import HTTPException

    from core.domain.models import OutboxEvent
    from modules.sales.accounting_ownership import DealOwnership
    from modules.sales.crm_deal_rules import require_deal_rules
    from modules.sales.documents import lock_deal
    from modules.sales.models import Deal, DealDocument
    from modules.sales.repository import record_stage
    from modules.sales.stages import active_board_stages, lock_stage_catalog
    from modules.sales.work_intake import card_intake_organization

    session = ctx.session
    ownership = select(DealOwnership.organization_id).where(DealOwnership.deal_id == deal_id)
    book_org = await session.scalar(ownership)
    if session.get_bind().dialect.name == "postgresql":
        if await session.scalar(text("SHOW transaction_isolation")) != "read committed":
            raise RuntimeError("Delivered deal closure requires PostgreSQL READ COMMITTED")
        org_id = book_org if book_org is not None else await card_intake_organization(session, deal_id)
        if org_id is not None:
            await ctx.services.accounting.lock_event_organization(session, org_id)
        await lock_deal(session, deal_id)
        if await session.scalar(ownership) != book_org:
            raise RuntimeError("Delivered deal organization changed; retry from the current mapping")
    else:
        await lock_deal(session, deal_id)
    deal = await session.get(Deal, deal_id, populate_existing=True)
    if deal is None:
        return
    if receipt is None and await session.scalar(select(DealDocument.id).where(
        DealDocument.deal_id == deal_id, DealDocument.kind == "invoice",
    ).limit(1)) is not None:
        return

    event_id = getattr(ctx, "event_id", None)
    if event_id is not None:
        # Both receipt writers and reopening hold the deal lock until commit.
        # Their outbox IDs therefore order these writes even when relay order differs.
        reopened = await ctx.session.scalar(select(OutboxEvent.id).where(
            OutboxEvent.id > event_id,
            OutboxEvent.event_type == DEAL_REOPENED_EVENT,
            OutboxEvent.payload["entity_ref"].as_string() == f"deal:{deal.id}",
        ).limit(1))
        if reopened is not None:
            logger.info("Sales: приёмка %s сохранена, сделка %s уже возвращена в работу", event_id, deal.id)
            return

    if receipt is not None:
        from modules.sales.delivery_completion import can_close

        if not await can_close(session, ctx.services, deal_id=deal_id, organization_id=book_org, trigger=receipt):
            return

    await lock_stage_catalog(session)
    stages = await active_board_stages(session, deal.funnel)
    success = [stage["id"] for stage in stages if stage["kind"] == "won"]
    if deal.stage in success:
        return
    if receipt is not None and any(stage["id"] == deal.stage and stage["kind"] == "lost" for stage in stages):
        return
    if not success:
        raise ValueError(f"Funnel {deal.funnel!r} has no active success stage for delivered deal {deal_id}")

    try:
        # Terminal rules never load or require an open next-step task.
        await require_deal_rules(session, None, deal, deal.funnel, success[0], {})
    except HTTPException as exc:
        if exc.status_code != 422 or exc.detail.get("code") != "crm_deal_rule_fields_required":
            raise
        fields = [field["fieldId"] for field in exc.detail["fields"]]
        logger.info("Sales: приёмка %s подтверждена, сделка %s ожидает заполнения полей %s", event_id, deal.id, fields)
        return
    record_stage(session, deal, success[0], by="logistics")
    deal.closed_date = deal.closed_date or date.today().strftime("%d.%m.%Y")
    logger.info("Sales: сделка %s закрыта успешно (товар получен)", deal_id)


async def on_deal_won_handoff(payload: dict, ctx) -> None:
    """Сделка выиграна → собрать контракт ``sales.deal.handoff`` для downstream (логистика/
    финансы/офис). Полезная нагрузка: сделка, контрагент, сумма, позиции, ответственный +
    gross_profit (если landed cost подключён). Никакого write в чужие схемы — только событие.

    Идемпотентно: для одной и той же сделки эмитим один handoff (проверяем по audit-журналу
    ``OutboxEvent``-логирование произойдёт раз; повторные won-события ничего не делают).
    """
    if ctx is None:
        return
    snapshot = _versioned_win_snapshot(payload)
    deal_id = _handoff_deal_id(payload.get("deal_id"), strict=True)
    number = payload.get("number")
    if deal_id is None:
        # Старые won-события без deal_id — игнор (закрытие из логистики приходит с deal_id).
        return

    from sqlalchemy import text

    from modules.sales.models import Deal, DealItem

    dialect = ctx.session.get_bind().dialect.name
    if dialect == "postgresql":
        isolation = await ctx.session.scalar(text("SHOW transaction_isolation"))
        if not isinstance(isolation, str) or isolation.lower() != "read committed":
            raise RuntimeError("Sales handoff requires PostgreSQL READ COMMITTED")
    elif dialect != "sqlite":
        raise RuntimeError("Sales handoff requires a verified transaction lock")

    # Check the UPDATE rowcount before reading: if the row is absent, a Deal inserted
    # immediately afterward must not be mistaken for one we actually serialized.
    # This lock coordinates only cooperating handoff producers.
    locked = await ctx.session.execute(
        update(Deal).where(Deal.id == deal_id).values(id=Deal.id)
    )
    if locked.rowcount == 0:
        return
    if locked.rowcount != 1:
        raise RuntimeError("Sales handoff could not confirm the Deal lock")

    if snapshot is None:
        # Historical won events without a snapshot retain their original current-state path.
        deal = (
            await ctx.session.execute(
                select(Deal).where(Deal.id == deal_id).execution_options(populate_existing=True)
            )
        ).scalars().one_or_none()
        if deal is None:
            return
    else:
        # The captured payload is authoritative; only verify that its Deal still exists.
        current_deal_id = await ctx.session.scalar(
            select(Deal.id).where(Deal.id == deal_id).execution_options(populate_existing=True)
        )
        if current_deal_id is None:
            return

    # Idempotency is by canonical Deal ID. Never cast arbitrary outbox JSON in SQL;
    # malformed or unknown historic payloads simply cannot claim this Deal.
    from core.domain.models import OutboxEvent

    already = (
        await ctx.session.execute(
            select(OutboxEvent).where(OutboxEvent.event_type == "sales.deal.handoff")
        )
    ).scalars().all()
    if any(
        isinstance(ev.payload, dict)
        and _handoff_deal_id(ev.payload.get("deal_id"), strict=False) == deal_id
        for ev in already
    ):
        return

    if snapshot is None:
        items_rows = (
            await ctx.session.execute(
                select(DealItem)
                .where(DealItem.deal_id == deal_id)
                .order_by(DealItem.id)
                .execution_options(populate_existing=True)
            )
        ).scalars().all()

        # Legacy rows are resolved at relay time only when no snapshot key exists.
        from core.domain.models import Sku

        sku_ids = [r.sku_id for r in items_rows]
        sku_map: dict[int, Sku] = {}
        if sku_ids:
            sku_map = {
                s.id: s for s in (
                await ctx.session.execute(
                    select(Sku).where(Sku.id.in_(sku_ids)).execution_options(populate_existing=True)
                )
                ).scalars().all()
            }
        items = [
            {
                "sku_code": sku_map[r.sku_id].code if r.sku_id in sku_map else "",
                "title": sku_map[r.sku_id].title if r.sku_id in sku_map else "",
                "qty": float(r.qty),
            }
            for r in items_rows
        ]

        # Legacy events retain the previous best-effort landed-cost calculation.
        gross_profit: float | None = None
        facade = getattr(ctx.services, "landed_cost", None)
        if facade is not None and items:
            codes = sorted({it["sku_code"] for it in items if it["sku_code"]})
            landed = await facade.last_landed_cost_batch(ctx.session, codes)
            gp = Decimal("0")
            for row in items_rows:
                sku = sku_map.get(row.sku_id)
                code = sku.code if sku is not None else ""
                cost_row = landed.get(code)
                cost = cost_row.get("unit_landed_cost_byn") if cost_row is not None else None
                if row.unit_price is None or cost is None:
                    break
                gp += (Decimal(str(row.unit_price)) - Decimal(str(cost))) * Decimal(str(row.qty))
            else:
                gross_profit = float(gp.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        handoff_number = number or deal.number
        counterparty = deal.counterparty
        amount = float(deal.amount)
        owner = deal.owner
        funnel = deal.funnel
    else:
        items = [
            {
                "item_id": item["item_id"],
                "sku_id": item["sku_id"],
                "sku_code": item["sku_code"] or "",
                "title": item["title"] or "",
                "qty": float(_win_snapshot_decimal(item["qty"], "item quantity")),
                "unit_price": item["unit_price"],
                "catalog_price_version_id": item["catalog_price_version_id"],
                "catalog_price_selected_on": item["catalog_price_selected_on"],
                **({
                    "landed_cost_byn": item["landed_cost_byn"],
                    "landed_cost_provenance": item["landed_cost_provenance"],
                } if payload["sales_snapshot_version"] == 2 else {}),
            }
            for item in snapshot["items"]
        ]
        gross_exact = _win_snapshot_decimal(snapshot["gross_profit"], "gross profit", nullable=True)
        gross_profit = float(gross_exact) if gross_exact is not None else None
        handoff_number = snapshot["number"]
        counterparty = snapshot["counterparty"]
        amount = float(_win_snapshot_decimal(snapshot["amount"], "amount"))
        owner = snapshot["owner"]
        funnel = snapshot["funnel"]
        if payload["sales_snapshot_version"] == 2:
            gross_profit_metadata = {
                "gross_profit_status": snapshot["gross_profit_status"],
                "gross_profit_provenance": snapshot["gross_profit_provenance"],
            }
        else:
            gross_profit_metadata = {}

    ctx.services.event_bus.emit(
        ctx.session,
        "sales.deal.handoff",
        {
            "deal_id": deal_id,
            "number": handoff_number,
            "counterparty": counterparty,
            "amount": amount,
            "owner": owner,
            "funnel": funnel,
            "items": items,
            "gross_profit": gross_profit,
            **(gross_profit_metadata if snapshot is not None else {}),
            "actor": "sales",
            "entity_ref": f"deal:{deal_id}",
        },
    )
    logger.info("Sales: handoff по сделке #%s (контрагент=%s, позиций=%d)", deal_id, counterparty, len(items))


async def on_incoming_message_ai(payload: dict, ctx) -> None:
    """AI-агент реагирует на входящее сообщение клиента (§2.5, Итерация 1).

    Обработчик событий с контекстом: при включённом AI генерирует черновик ответа
    через общий шлюз и публикует его событием ``ai.draft.suggested`` (→ audit).
    Так AI работает реактивно (на событие), а не только по кнопке. Выполняется
    в фоне relay; при выключенном AI или входящем не от клиента — ничего не делает.
    """
    if payload.get("direction") != "in" or ctx is None:
        return
    llm = getattr(ctx.services, "llm", None)
    if llm is None or not getattr(llm, "enabled", False):
        return
    deal_id = payload.get("deal_id")
    text = await llm.complete(
        f"Клиент написал по сделке (deal {deal_id}). Составь короткий черновик ответа.",
        system="Ты — менеджер по продажам. Краткий вежливый ответ на русском.",
        kind="draft",
    )
    ctx.services.event_bus.emit(
        ctx.session,
        "ai.draft.suggested",
        {"deal_id": deal_id, "text": text, "actor": "AI", "entity_ref": f"deal:{deal_id}"},
    )
    logger.info("Sales AI: предложен черновик ответа по сделке %s", deal_id)


async def on_procurement_received(payload: dict, ctx) -> None:
    """Поставка пришла (``procurement.received``) → сигнал продавцу на активных сделках с этим SKU.

    Находит активные (нетерминальные) сделки, у которых в позициях есть пришедший SKU, и
    эмитит ``sales.supply.arrived {deal_ids, sku_code, qty}`` (инфо, в audit). Стадию НЕ меняет.
    SKU берём из ``sku_code`` или ``item``; нет SKU / нет активных сделок — тихий ранний выход
    (S3-3, close-deferred: продюсер может появиться позже — подписка не падает на чужом payload).
    """
    if ctx is None:
        return
    sku_code = payload.get("sku_code") or payload.get("item")
    if not sku_code:
        return

    from core.domain.models import Sku
    from modules.sales.models import Deal, DealItem
    from modules.sales.stages import TERMINAL_STAGES

    sku = (
        await ctx.session.execute(select(Sku).where(Sku.code == sku_code))
    ).scalars().first()
    if sku is None:
        return
    deal_ids = (
        await ctx.session.execute(select(DealItem.deal_id).where(DealItem.sku_id == sku.id))
    ).scalars().all()
    if not deal_ids:
        return
    deals = (
        await ctx.session.execute(
            select(Deal).where(Deal.id.in_(set(deal_ids)), Deal.stage.notin_(TERMINAL_STAGES))
        )
    ).scalars().all()
    active_ids = [d.id for d in deals]
    if not active_ids:
        return
    ctx.services.event_bus.emit(
        ctx.session,
        "sales.supply.arrived",
        {
            "deal_ids": active_ids,
            "sku_code": sku_code,
            "qty": payload.get("qty"),
            "warehouse": payload.get("warehouse"),
            "actor": "sales",
            "entity_ref": payload.get("entity_ref") or f"sku:{sku_code}",
        },
    )
    logger.info(
        "Sales: поставка SKU %s → сигнал на %d активн. сделок", sku_code, len(active_ids)
    )


async def on_plan_approved(payload: dict, ctx) -> None:
    """Согласованный план РОП (``sales.plan.approved``) → мягкий upsert цели скорборда (S3-5).

    Для метрики, совпадающей с ключом скорборда (``KpiTarget.key == metric``), пишем
    ``target`` из плана; метрика вне скорборда — игнор (строк не плодим). Идемпотентно
    (повторная установка того же значения — no-op). Так ``/sales/kpis`` берёт цель из
    согласованных чисел, а не из сида.
    """
    if ctx is None:
        return
    metric = payload.get("metric")
    target = payload.get("target")
    if not metric or target is None:
        return

    from decimal import Decimal, InvalidOperation

    from modules.sales.models import KpiTarget
    from modules.sales.routes import PERIOD_MULT

    # Кривой target (нечисловая строка, nan/inf) НЕ должен валить relay → poison-pill всей шины
    # (relay не изолирует хендлеры try/except; падение не выставит processed_at → вечный реплей).
    try:
        value = Decimal(str(target))
    except (InvalidOperation, ValueError):
        return
    if not value.is_finite():
        return

    kpi = (
        await ctx.session.execute(select(KpiTarget).where(KpiTarget.key == metric))
    ).scalars().first()
    if kpi is None:
        return  # метрика вне скорборда — не создаём строк
    # KpiTarget.target — ДНЕВНОЙ seed: /kpis домножает на рабочие дни периода (PERIOD_MULT).
    # План — ИТОГ за свой период, поэтому нормализуем в дневной (иначе план месяца раздуется ×22).
    mult = PERIOD_MULT.get(payload.get("period_type", "day"), 1)
    kpi.target = (value / Decimal(mult)).quantize(Decimal("0.01"))
    logger.info(
        "Sales: KpiTarget '%s' ← план РОП %s/%s = %s",
        metric, payload.get("period_type"), payload.get("period_key"), target,
    )
