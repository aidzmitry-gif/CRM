"""Immutable originals and consistent source capture for sales documents.

Document transitions serialize on the deal row (SQLite takes its writer lock).
No service call is made while re-opening an issued original.
"""
from __future__ import annotations

import hashlib
import html
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from html.parser import HTMLParser
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from core.domain.models import Counterparty, CounterpartyBranch, Sku
from core.services import sku_master
from modules.sales import document_branding
from modules.sales.models import (
    CompanyBranding,
    ContractTemplate,
    CrmClient,
    Deal,
    DealDocument,
    DealItem,
)

_MAX_SAFE_JSON_INT = 9_007_199_254_740_991


def digest(value: object) -> str:
    raw = value if isinstance(value, str) else json.dumps(value, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()


def current_sku_master_fields(sku: Sku | None) -> dict:
    """Own current SKU facts only; no group, historical or packaging inference."""
    if sku is None:
        return {'weight_kg': None, 'tnved_code': None}
    raw_weight = sku.weight_kg
    if raw_weight is None:
        weight = None
    else:
        try:
            value = Decimal(str(raw_weight))
        except (InvalidOperation, ValueError, TypeError) as exc:
            raise HTTPException(422, 'Некорректная масса номенклатуры') from exc
        if not value.is_finite() or value < 0:
            raise HTTPException(422, 'Некорректная масса номенклатуры')
        weight = format(value, 'f') if value > 0 else None
    code = sku.tnved_code.strip() if isinstance(sku.tnved_code, str) else None
    return {'weight_kg': weight, 'tnved_code': code or None, 'master_source': 'sku_current'}


def current_sku_physical_fields(sku: Sku | None, quantity: Decimal) -> dict:
    if sku is None:
        return {}
    try:
        present, profile = sku_master.unit_physical_profile(sku.attributes, sku.unit)
    except ValueError as exc:
        raise HTTPException(422, f'Некорректный физический профиль SKU: {exc}') from exc
    if not present:
        return {}
    result = {'unit_physical': profile, 'net_mass_total_g': None,
              'packed_mass_total_g': None, 'estimated_packages': None}
    if profile is None:
        return result
    if not quantity.is_finite() or quantity <= 0 or quantity != quantity.to_integral_value():
        raise HTTPException(422, 'Дробное количество с физическим профилем SKU не поддерживается')
    units = int(quantity)
    if profile['net_mass_g'] is not None:
        result['net_mass_total_g'] = units * profile['net_mass_g']
    if profile['packed_mass_g'] is not None:
        result['packed_mass_total_g'] = units * profile['packed_mass_g']
    if profile['units_per_package'] is not None:
        result['estimated_packages'] = (units + profile['units_per_package'] - 1) // profile['units_per_package']
    if any(isinstance(value, int) and value > _MAX_SAFE_JSON_INT
           for value in (result['net_mass_total_g'], result['packed_mass_total_g'], result['estimated_packages'])):
        raise HTTPException(422, 'Физический итог превышает точный диапазон JSON-числа')
    return result


async def lock_deal(session, deal_id: int) -> None:
    # An actual UPDATE also serializes SQLite and refreshes read-committed PG callers.
    await session.execute(update(Deal).where(Deal.id == deal_id).values(id=Deal.id))


async def locked_document(session, doc_id: int, access):
    from modules.sales.access import visible_deal_or_404
    doc = await session.get(DealDocument, doc_id)
    if doc is None:
        raise HTTPException(404, 'Документ не найден')
    await visible_deal_or_404(session, doc.deal_id, access)
    await lock_deal(session, doc.deal_id)
    await session.refresh(doc)
    return doc


async def retry_document(session, key, request):
    if key is None:
        return None
    doc = (await session.execute(select(DealDocument).where(DealDocument.request_key == key))).scalar_one_or_none()
    if doc is not None and doc.request_hash != digest(request):
        raise HTTPException(409, 'Ключ запроса уже использован с другим содержимым')
    return doc


def validate_css(css):
    css = re.sub(r'/\*.*?\*/', '', css, flags=re.S)
    if "\\" in css or re.search(r'@import|url\s*\(|expression\s*\(', css, re.I):
        raise HTTPException(422, 'CSS оригинала не должен загружать внешние ресурсы')


class StaticOriginal(HTMLParser):
    in_style = False

    def handle_starttag(self, tag, attrs):
        if tag in {'script', 'iframe', 'object', 'embed', 'link', 'base', 'meta', 'svg', 'math',
                   'audio', 'video', 'source', 'form', 'input', 'button', 'textarea', 'select'}:
            if tag == 'meta' and all(k.lower() != 'http-equiv' for k, _ in attrs):
                return
            raise HTTPException(422, 'Оригинал должен быть автономным: уберите активные и внешние ресурсы шаблона')
        self.in_style = self.in_style or tag == 'style'
        for key, value in attrs:
            if key.lower().startswith('on') or key.lower() == 'srcdoc':
                raise HTTPException(422, 'Активное содержимое шаблона нельзя выпускать')
            if key.lower() == 'style':
                validate_css(value or '')
            if key.lower() in {'src', 'srcset', 'href', 'action', 'poster', 'background'}:
                if not value or value.startswith('#'):
                    continue
                if key.lower() == 'src' and re.fullmatch(r'data:image/(png|jpeg|webp);base64,[A-Za-z0-9+/=\s]+', value):
                    continue
                raise HTTPException(422, 'Внешние ресурсы шаблона нужно встроить в оригинал')

    def handle_data(self, data):
        if self.in_style:
            validate_css(data)

    def handle_endtag(self, tag):
        if tag == 'style':
            self.in_style = False


def validate_static(html):
    StaticOriginal().feed(html)


def invoice_valid_on(today):
    return or_(
        DealDocument.status == "paid",
        DealDocument.valid_until >= today,
        (DealDocument.status == "posted") & DealDocument.valid_until.is_(None),
    )


def _contract_invoice_query(deal_id):
    from modules.sales.invoice_issuance import MODE

    return select(DealDocument).where(
        DealDocument.deal_id == deal_id,
        DealDocument.kind == "invoice",
        DealDocument.cancelled_at.is_(None),
        DealDocument.superseded_by_id.is_(None),
        DealDocument.status.in_(("issued", "posted", "paid")),
        DealDocument.snapshot_json["issuance_mode"].as_string() == MODE,
    ).execution_options(populate_existing=True)


async def contract_erp_invoice_snapshot(session, deal, buyer, selection=None, *, reviewed_pair=None):
    from modules.sales.accounting_ownership import DealOwnership
    from modules.sales.invoice_issuance import InvoiceIssuanceReceipt

    query = _contract_invoice_query(deal.id)
    if selection is not None:
        reviewed_pair = (selection["document_id"], selection["version"])
        query = query.where(invoice_valid_on(datetime.now(ZoneInfo("Europe/Minsk")).date()))
    if reviewed_pair is not None:
        document_id, version = reviewed_pair
        query = query.where(DealDocument.id == document_id, DealDocument.version == version)
    invoices = (await session.scalars(query.limit(2))).all()
    if not invoices:
        if reviewed_pair is not None:
            raise HTTPException(409, "Выбранная версия счёта недоступна для этого договора")
        return None
    if len(invoices) != 1:
        raise HTTPException(409, "Выберите счёт и его версию перед подготовкой договора")
    owner = await session.get(DealOwnership, deal.id, populate_existing=True)
    if owner is None:
        raise HTTPException(409, "Проверьте юрлицо сделки и действующий счёт перед подготовкой договора")
    invoice, = invoices
    receipt = await session.get(InvoiceIssuanceReceipt, invoice.id)
    return _verified_contract_invoice(invoice, receipt, owner.organization_id, deal, buyer,
                                      explicit_selection=selection is not None)


def _verified_contract_invoice(invoice, receipt, organization_id, deal, buyer, *, explicit_selection):
    from modules.sales.invoice_issuance import verified_receipt_values

    try:
        receipt = verified_receipt_values(invoice, organization_id, receipt)
        snapshot = invoice.snapshot_json
        party = snapshot["party"]
        seller = snapshot["seller"]
        if (receipt is None or party["legal_entity_id"] != buyer.id
                or party.get("branch_id") != deal.branch_id
                or not seller.get("name") or not seller.get("unp")):
            raise ValueError("Contract parties differ from the issued invoice")
    except (ValueError, KeyError, TypeError, AttributeError, ArithmeticError) as exc:
        raise HTTPException(409, "Реквизиты договора не совпадают с проверенным оригиналом счёта") from exc
    if (party.get("legal_entity_unp") or None) != (buyer.unp or None):
        raise HTTPException(409, "УНП покупателя отличается от оригинала счёта. Проверьте реквизиты и выберите действующий счёт")
    if foreign_service_invoice(snapshot):
        today = datetime.now(ZoneInfo("Europe/Minsk")).date()
        if invoice.status != "paid" and (invoice.valid_until is None or invoice.valid_until < today):
            raise HTTPException(409, "Для валютного договора нужен действующий счёт")
    elif (explicit_selection or snapshot.get("additional") is True) and snapshot.get("currency") != "BYN":
        raise HTTPException(409, "Для договора в BYN выберите счёт в BYN")
    return snapshot


def foreign_service_invoice(snapshot):
    return (isinstance(snapshot, dict) and snapshot.get("currency") in {"USD", "EUR"} and any(
        isinstance(line, dict) and line.get("line_kind") == "service" for line in (snapshot.get("lines") or ())
    ))


def _contract_uses_invoice_lines(invoice, deal_quantities, *, explicit_selection):
    lines = invoice["lines"]
    return invoice.get("additional") is True or any(
        isinstance(line, dict) and line.get("line_kind") == "service" for line in lines
    ) or (
        explicit_selection
        and deal_quantities != {line["item_id"]: Decimal(line["qty"]) for line in lines}
    )


def _deal_line_description(item, sku):
    return {
        "name": sku.title if sku else f"позиция #{item.sku_id}",
        "unit": sku.unit if sku else "шт",
        "qty": str(item.qty),
    }


def _contract_invoice_review(deal_id, invoice, *, invoice_scope=False, amount=None, from_invoice=False, lines=()):
    if invoice is None:
        return digest({"deal_id": deal_id, "invoice": None})
    return digest({
        "deal_id": deal_id,
        "invoice": digest(invoice),
        "invoice_scope": invoice_scope,
        "amount": str(Decimal(amount).normalize()),
        "from_invoice": from_invoice,
        "lines": [[line["name"], line["unit"], str(Decimal(line["qty"]).normalize())] for line in lines],
    })


async def contract_invoice_options(session, deal):
    from modules.sales.accounting_ownership import DealOwnership
    from modules.sales.invoice_issuance import InvoiceIssuanceReceipt
    from modules.sales.party_identity import party_for_contract

    today = datetime.now(ZoneInfo("Europe/Minsk")).date()
    rows = (await session.execute(_contract_invoice_query(deal.id)
        .outerjoin(InvoiceIssuanceReceipt, InvoiceIssuanceReceipt.document_id == DealDocument.id)
        .add_columns(InvoiceIssuanceReceipt, invoice_valid_on(today))
        .order_by(DealDocument.id))).all()
    if not rows:
        return {"requires_selection": False, "options": [],
                "empty_review_token": _contract_invoice_review(deal.id, None)}
    owner = await session.get(DealOwnership, deal.id)
    if owner is None:
        raise HTTPException(409, "Проверьте юрлицо сделки и действующий счёт перед подготовкой договора")
    buyer = await party_for_contract(session, deal, read_only=True)
    if deal.counterparty_id is not None and deal.crm_client_id is not None:
        client = await session.get(CrmClient, deal.crm_client_id)
        if client is None or client.counterparty_id != buyer.id:
            raise HTTPException(409, "CRM-клиент не связан с выбранным контрагентом документа")
    if deal.branch_id is not None:
        branch = await session.get(CounterpartyBranch, deal.branch_id)
        if branch is None or not branch.is_active or branch.legal_entity_id != buyer.id:
            raise HTTPException(409, "Филиал недоступен или не принадлежит стороне сделки")
    deal_rows = (await session.execute(select(DealItem, Sku)
        .outerjoin(Sku, Sku.id == DealItem.sku_id)
        .where(DealItem.deal_id == deal.id).order_by(DealItem.id))).all()
    quantities = {item.id: item.qty for item, _ in deal_rows}
    deal_lines = [_deal_line_description(item, sku) for item, sku in deal_rows]
    options = []
    for invoice, receipt, valid in rows:
        if not valid:
            continue
        try:
            snapshot = _verified_contract_invoice(invoice, receipt, owner.organization_id, deal, buyer,
                                                  explicit_selection=True)
        except HTTPException as exc:
            if exc.status_code != 409:
                raise
            continue
        uses_invoice_lines = _contract_uses_invoice_lines(snapshot, quantities, explicit_selection=True)
        from_invoice = uses_invoice_lines or deal.amount == 0
        amount = invoice.amount if from_invoice else deal.amount
        lines = snapshot["lines"] if uses_invoice_lines else deal_lines
        options.append({
            "document_id": invoice.id, "version": invoice.version, "number": invoice.number,
            "currency": snapshot["currency"], "invoice_amount": invoice.amount,
            "contract_amount": amount,
            "scope": "invoice" if uses_invoice_lines else "deal",
            "amount_basis": "issued_invoice_total" if from_invoice else "agreed_unpriced_specification",
            "review_token": _contract_invoice_review(
                deal.id, snapshot, invoice_scope=uses_invoice_lines, amount=amount, from_invoice=from_invoice,
                lines=lines,
            ),
            "lines": [{"name": line["name"], "unit": line["unit"], "quantity": line["qty"]}
                      for line in lines],
        })
    return {"requires_selection": True, "options": options}


async def capture(session, core, doc, *, apply_branding=True, expected_invoice_review=None):
    """Save the agreed candidate; called only on issue or submission, never GET."""
    from modules.sales import routes as r

    rows = (await session.execute(
        select(Deal, DealItem, Sku, Counterparty, CompanyBranding, ContractTemplate, CounterpartyBranch, CrmClient)
        .select_from(Deal)
        .outerjoin(CrmClient, CrmClient.id == Deal.crm_client_id)
        .outerjoin(DealItem, DealItem.deal_id == Deal.id)
        .outerjoin(Sku, Sku.id == DealItem.sku_id)
        .outerjoin(Counterparty, Counterparty.id == Deal.counterparty_id)
        .outerjoin(CounterpartyBranch, CounterpartyBranch.id == Deal.branch_id)
        .outerjoin(CompanyBranding, CompanyBranding.id == 1)
        .outerjoin(ContractTemplate, ContractTemplate.id == doc.template_id)
        .where(Deal.id == doc.deal_id).order_by(DealItem.id)
        .execution_options(populate_existing=True)
    )).all()
    if not rows:
        raise HTTPException(404, 'Сделка не найдена')
    deal, _, _, cp, branding, template, branch, client = rows[0]
    bound_crm_buyer = cp is None and doc.kind == 'contract' and deal.crm_client_id is not None
    if bound_crm_buyer:
        from modules.sales.party_identity import party_for_contract

        cp = await party_for_contract(session, deal)
    if cp is None:
        raise HTTPException(409, 'Выберите контрагента по ID перед выпуском нового документа')
    if not cp.is_active or cp.merged_into_id is not None:
        raise HTTPException(409, 'Сторона сделки недоступна; выберите актуального контрагента')
    if deal.branch_id is not None and (branch is None or branch.legal_entity_id != cp.id or not branch.is_active):
        raise HTTPException(409, 'Филиал недоступен или не принадлежит стороне сделки')
    if (deal.crm_client_id is not None and not bound_crm_buyer
            and (client is None or client.counterparty_id != cp.id)):
        raise HTTPException(409, 'CRM-клиент не связан с выбранным контрагентом документа')
    seller = r._seller_with_facsimile(core, branding)
    invoice = None
    attached_branding = None
    if doc.kind == 'contract':
        invoice = await contract_erp_invoice_snapshot(session, deal, cp, doc.contract_invoice)
        if invoice is not None:
            invoice_seller = invoice['seller']
            if all(seller[key] == invoice_seller[key] for key in ('name', 'unp')):
                invoice_seller = {**invoice_seller, 'logo_data_url': seller['logo_data_url']}
            seller = {key: value for key, value in invoice_seller.items()
                      if key not in {'signature_data_url', 'stamp_data_url'}}
            if apply_branding:
                attached_branding = await document_branding.attachment(
                    session, invoice['organization_id'], seller['unp'], "contract",
                    datetime.now(ZoneInfo("Europe/Minsk")).date(),
                )
    buyer = dict(cp.requisites or {})
    buyer.update((doc.terms_json or {}).get('buyer') or {})
    buyer.update(name=cp.legal_name or cp.name, unp=cp.unp or '')
    party = {
        'legal_entity_id': cp.id,
        'legal_entity_revision': cp.revision,
        'display_name': cp.display_name or cp.name,
        'legal_name': cp.legal_name,
        'legal_entity_unp': cp.unp,
        'branch_id': branch.id if branch else None,
        'branch_revision': branch.revision if branch else None,
        'branch_legal_entity_id': branch.legal_entity_id if branch else None,
        'branch_name': branch.name if branch else None,
        'branch_address': branch.address if branch else None,
        'branch_tax_mode': branch.tax_mode if branch else None,
        'portal_branch_code': branch.portal_branch_code if branch else None,
        'identity_status': 'selected',
    }
    invoice_lines = invoice['lines'] if invoice is not None else []
    invoice_scope = invoice is not None and _contract_uses_invoice_lines(
        invoice, {item.id: item.qty for _, item, *_ in rows if item is not None},
        explicit_selection=doc.contract_invoice is not None,
    )
    lines = []
    if invoice_scope:
        # The selected original defines the specification for a partial invoice.
        # Do not include other deal quantities or their private reserve facts.
        contract_fields = (
            'item_id', 'sku_id', 'sku_code', 'name', 'unit', 'qty', 'currency',
            'weight_kg', 'tnved_code', 'master_source', 'unit_physical',
            'net_mass_total_g', 'packed_mass_total_g', 'estimated_packages',
            'line_kind', 'service_id', 'service_code', 'service',
        )
        lines = [{key: line[key] for key in contract_fields if key in line} for line in invoice_lines]
        for line in lines:
            line.update(discount=None, quote_id=None, price=None, net=None, tax=None, total=None, vat_rate=None)
    for _, item, sku, *_ in (() if invoice_scope else rows):
        if item is None:
            continue
        if item.qty <= 0:
            raise HTTPException(422, 'Количество в выпущенном документе должно быть положительным')
        line = {'item_id': item.id, 'sku_id': item.sku_id, 'sku_code': sku.code if sku else None,
                **_deal_line_description(item, sku), 'currency': 'BYN',
                'discount': None, 'quote_id': None}
        line.update(current_sku_master_fields(sku))
        line.update(current_sku_physical_fields(sku, item.qty))
        if doc.kind == 'invoice':
            if sku is None:
                raise HTTPException(422, 'Номенклатура позиции счёта не найдена')
            if item.unit_price is None or not item.unit_price.is_finite() or item.unit_price < 0:
                raise HTTPException(422, 'Для выпуска счёта подтвердите неотрицательную цену каждой позиции')
            net, tax, gross = r._invoice_line(item.qty, item.unit_price)
            line.update(price=str(item.unit_price), net=str(net), tax=str(tax), total=str(gross),
                        vat_rate=str(r._INVOICE_VAT_RATE), basis='confirmed_deal_item_price')
        else:
            # Existing contract model is an unpriced specification with one agreed total.
            line.update(price=None, net=None, tax=None, total=None, vat_rate=None)
        lines.append(line)
    linked_foreign_service = invoice is not None and foreign_service_invoice(invoice)
    invoice_total_basis = (invoice is not None and (invoice['currency'] == 'BYN' or linked_foreign_service)
                           and (invoice_scope or deal.amount == 0))
    currency = invoice['currency'] if linked_foreign_service else 'BYN'
    if doc.kind == 'invoice':
        if not lines:
            # Historical no-item workflow has an explicitly agreed GROSS deal amount.
            total = Decimal(deal.amount).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)
            net = (total / (1 + r._INVOICE_VAT_RATE / 100)).quantize(Decimal('.01'), rounding=ROUND_HALF_UP)
            lines = [dict(item_id=None, sku_id=None, sku_code=None, name=deal.title,
                          unit='усл.', qty='1', currency='BYN', discount=None, quote_id=None,
                          price=str(net), net=str(net), tax=str(total-net), total=str(total),
                          vat_rate=str(r._INVOICE_VAT_RATE), basis='agreed_gross_amount')]
        doc.amount = sum((Decimal(line['total']) for line in lines), Decimal('0'))
    elif invoice_total_basis:
        if not invoice_scope and [(line['item_id'], Decimal(line['qty'])) for line in lines] != [
                (line['item_id'], Decimal(line['qty'])) for line in invoice_lines]:
            raise HTTPException(409, 'Позиции изменились после выпуска счёта. Согласуйте сумму договора')
        doc.amount = Decimal(invoice['amount'])
    else:
        doc.amount = deal.amount
    if not doc.amount.is_finite() or doc.amount < 0:
        raise HTTPException(422, 'Некорректная сумма документа')
    if expected_invoice_review is not None:
        actual_review = _contract_invoice_review(
            deal.id, invoice, invoice_scope=invoice_scope, amount=doc.amount, from_invoice=invoice_total_basis,
            lines=lines,
        )
        if (expected_invoice_review != actual_review
                or (invoice is not None and doc.contract_invoice is None)):
            await session.rollback()
            raise HTTPException(409, 'Основание договора изменилось. Обновите список счетов и подтвердите выбор.')
    source = {
        'schema_version': 1, 'document_id': doc.id, 'version': doc.version,
        'number': doc.number, 'kind': doc.kind, 'deal_id': deal.id,
        'reserve_mode': doc.reserve_mode,
        'deal': {'number': deal.number, 'title': deal.title, 'counterparty': deal.counterparty},
        'seller': seller, 'buyer': buyer, 'party': party, 'items': lines,
        'currency': currency, 'amount': str(doc.amount),
        'amount_basis': 'line_gross_total' if doc.kind == 'invoice' else (
            'issued_invoice_total' if invoice_total_basis else 'agreed_unpriced_specification'),
        'template': {'id': template.id, 'code': template.code, 'body': template.body} if template else None,
        'payment_terms': doc.payment_terms, 'delivery_terms': doc.delivery_terms,
        'terms': doc.terms_json, 'valid_until': doc.valid_until.isoformat() if doc.valid_until else None,
        'valid_days': int(r.os.getenv('AIOS_INVOICE_VALID_DAYS', '5')),
        'created_at': doc.created_at.isoformat(),
    }
    if invoice is not None:
        reference = {'document_id': invoice['document_id'], 'version': invoice['version']}
        source['invoice_reference'] = reference
        if invoice_total_basis:
            source['invoice_basis'] = reference
    items = '; '.join(f"{line['name']} — {line['qty']} {line['unit']}" for line in lines)
    printed_seller = seller
    if attached_branding:
        metadata, assets = attached_branding
        source['document_branding'] = metadata
        printed_seller = {**seller, **assets, 'director': metadata['signer'],
                          'signature_position': metadata['position']}
    if doc.kind == 'invoice':
        original = r._render_invoice(doc, deal, seller, buyer, lines)
    elif template:
        context = {'number': doc.number, 'items': items, 'total': f'{doc.amount:.2f} {currency}',
                   'payment_terms': doc.payment_terms or '', 'delivery_terms': doc.delivery_terms or '',
                   'valid_until': source['valid_until'] or '', 'deal': deal.number}
        context.update({f'seller.{k}': v for k, v in seller.items()})
        context.update({f'buyer.{k}': str(v) for k, v in buyer.items()})
        original = r._render_contract(template.body, context, r._contract_facsimile_block(printed_seller))
    else:
        original = r._contract_cover_html(doc, printed_seller, buyer, items, currency=currency)
    if contract_date := doc.contract_date:
        date_text = ".".join(reversed(contract_date.split("-")))
        date_line = f'<p style="text-align:center">Дата договора: {date_text}</p>'
        body = re.search(r"<body(?:\s[^>]*|)>", original, flags=re.IGNORECASE)
        original = original[:body.end()] + date_line + original[body.end():] if body else date_line + original
    validate_static(original)
    doc.snapshot_json, doc.original_html = source, original
    doc.content_sha256 = digest(original)


def original(doc, *, issued_only=False):
    if not doc.original_html or not doc.snapshot_json:
        raise HTTPException(409, 'Первоначальный оригинал не сохранён. Историческую версию восстановить нельзя; подготовьте новую явно.')
    if issued_only and not doc.issued_at:
        raise HTTPException(409, 'Документ ещё не выпущен')
    if digest(doc.original_html) != doc.content_sha256 or Decimal(doc.snapshot_json['amount']) != doc.amount:
        raise HTTPException(409, 'Контроль целостности оригинала не пройден')
    return doc.original_html


def contract_invoice_reference(contract: DealDocument) -> tuple[int, int] | None:
    """Read the immutable invoice pair, including the older invoice_basis key."""
    snapshot = contract.snapshot_json
    if not isinstance(snapshot, dict):
        raise ValueError("Invalid contract snapshot")
    pair = None
    for key in ("invoice_reference", "invoice_basis"):
        if key not in snapshot:
            continue
        value = snapshot[key]
        if not isinstance(value, dict):
            raise ValueError("Invalid contract invoice reference")
        document_id, version = value.get("document_id"), value.get("version")
        if type(document_id) is not int or type(version) is not int or min(document_id, version) < 1:
            raise ValueError("Invalid contract invoice reference")
        if pair is not None and pair != (document_id, version):
            raise ValueError("Conflicting contract invoice references")
        pair = (document_id, version)
    return pair


def require_same_package_parties(invoice, contract):
    """A document package for an ERP invoice must bind the same legal parties."""
    invoice_seller, contract_seller = invoice.snapshot_json["seller"], contract.snapshot_json["seller"]
    invoice_party, contract_party = invoice.snapshot_json["party"], contract.snapshot_json["party"]
    if (any(not invoice_seller.get(key) or invoice_seller[key] != contract_seller.get(key)
            for key in ("name", "unp"))
            or not invoice_party.get("legal_entity_id")
            or any(invoice_party.get(key) != contract_party.get(key) for key in ("legal_entity_id", "branch_id"))
            or (invoice_party.get("legal_entity_unp") or None) != (contract_party.get("legal_entity_unp") or None)):
        raise ValueError("Invoice and contract parties differ")


def require_exact_service_package(invoice, contract):
    pair = contract_invoice_reference(contract)
    if (pair != (invoice.id, invoice.version) or invoice.amount != contract.amount
            or contract.snapshot_json.get("currency") != invoice.snapshot_json["currency"]):
        raise ValueError("Foreign service package does not bind the issued invoice amount and currency")


def package_html(invoice, contract):
    return (original(invoice, issued_only=True)
            + '<div style="page-break-before:always"></div>'
            + original(contract, issued_only=True))


async def mark_issued(session, core, doc, actor):
    if doc.kind == 'invoice':
        from modules.sales.invoice_issuance import is_erp_invoice
        if await is_erp_invoice(session, doc) or doc.supersedes_id:
            raise HTTPException(409, 'ERP invoice/replacement cannot use the legacy issue/release path')
    original(doc)
    if doc.supersedes_id:
        old = await session.get(DealDocument, doc.supersedes_id)
        if old.superseded_by_id:
            raise HTTPException(409, 'У документа уже есть выпущенная замена')
        from modules.sales.invoice_settlements import receipt_query

        if old.kind == 'invoice' and (old.status == 'paid' or await session.scalar(receipt_query(old.id))):
            raise HTTPException(409, 'Оплаченный счёт нельзя заменить со снятием резерва без подтверждённого возврата или отдельного исправительного документа')
        # Preserve old paid/status and original; a new row has its own payment identity.
        old.superseded_by_id = doc.id
        if old.reserve_status == 'reserved':
            if core.services.stock is None:
                raise HTTPException(503, 'Для замены нужен складской шлюз: старый резерв не снят')
            items = (old.snapshot_json or {}).get('items')
            if items is None:
                raise HTTPException(409, 'Состав старого резерва неизвестен; требуется сверка старого документа')
            await core.services.stock.release(session, [
                {'sku_code': i['sku_code'], 'qty': Decimal(i['qty'])} for i in items if i.get('sku_code')
            ])
            old.reserve_status = 'released'
        core.event_bus.emit(session, 'sales.document.superseded', {
            'document_id': old.id, 'replacement_document_id': doc.id,
            'kind': old.kind, 'number': old.number, 'deal_id': old.deal_id,
            'amount': str(old.amount), 'replacement_amount': str(doc.amount),
            'content_sha256': old.content_sha256,
            'payment_transfer': False, 'entity_ref': f'deal:{doc.deal_id}',
        })
    doc.issued_at = datetime.now(timezone.utc).replace(tzinfo=None)
    doc.issued_by = actor


async def flush_document(session):
    try:
        await session.flush()
    except IntegrityError:
        await session.rollback()
        raise HTTPException(409, "Ключ или версия документа уже используются; повторите исходный запрос") from None


def render_erp_invoice(number, prepared, *, logo_data_url=None, facsimile=""):
    """Static local original from confirmed exact facts, with no runtime defaults."""
    def esc(value):
        return html.escape(str(value if value is not None else ''), quote=True)
    seller, buyer = prepared['seller'], prepared['buyer']
    seller_contacts = ', '.join(
        seller[key].strip() for key in ('phone', 'email', 'director')
        if seller.get(key) and seller[key].strip()
    )
    buyer_requisites = buyer['requisites']
    buyer_address = buyer_requisites.get('address')
    address_suffix = ', ' + esc(buyer_address.strip()) if isinstance(buyer_address, str) and buyer_address.strip() else ''
    buyer_details = ', '.join(
        f'{label}{value.strip()}'
        for key, label in (('phone', 'тел.: '), ('email', 'email: '), ('account', 'р/с '),
                           ('bank', 'банк: '), ('bik', 'БИК '))
        if isinstance(value := buyer_requisites.get(key), str) and value.strip()
    )
    party_details = (
        f'<dt>Контакты / руководитель</dt><dd>{esc(seller_contacts)}</dd>' if seller_contacts else ''
    ) + f'<dt>Покупатель</dt><dd>{esc(buyer["name"])}, УНП {esc(buyer["unp"])}{address_suffix}</dd>'
    if buyer_details:
        party_details += f'<dt>Реквизиты покупателя</dt><dd>{esc(buyer_details)}</dd>'
    terms = ' · '.join(
        f'{label}: {value.strip()}'
        for key, label in (('payment_terms', 'Условия оплаты'), ('delivery_terms', 'Условия поставки'))
        if (value := prepared.get(key)) and value.strip()
    )
    catalog_gross = prepared.get('price_mode') == 'catalog_gross_v1'
    price_key = 'gross_unit' if catalog_gross else 'price'
    mixed = prepared.get('price_mode') == 'mixed_v1'
    price_heading = 'Цена' if mixed else ('Цена с НДС' if catalog_gross else 'Цена нетто')
    valid_until = datetime.fromisoformat(prepared['valid_until']).strftime('%d.%m.%Y')
    logo = (f'<div class="logo"><img src="{esc(logo_data_url)}" alt="Логотип продавца" '
            'style="max-height:70px"></div>') if logo_data_url else ''
    rendered = []
    has_services = False
    for line in prepared['lines']:
        is_service = line.get('line_kind') == 'service'
        has_services |= is_service
        code = line['service_code'] if is_service else line['sku_code']
        if mixed:
            display_price = (f"{line['gross_unit']} с НДС" if 'gross_unit' in line
                             else f"{line['price']} без НДС")
        else:
            display_price = line[price_key]
        values = (line['line_no'], code, line['name'], line['qty'], line['unit'], display_price,
                  line['vat_rate'], line['net'], line['tax'], line['total'])
        rendered.append('<tr>' + ''.join(f'<td>{esc(value)}</td>' for value in values) + '</tr>')
    rows = ''.join(rendered)
    reserve_mode = prepared.get('reserve_mode', 'stock')
    line_heading = 'Услуга' if reserve_mode == 'service' else ('Товар или услуга' if has_services else 'Товар')
    supply_description = {
        'stock': 'Поставка со склада.',
        'on_order': 'Под заказ — товар не зарезервирован.',
        'service': 'Счёт на услуги.',
    }[reserve_mode]
    return f'''<!DOCTYPE html><html lang="ru"><head><meta charset="UTF-8">
<title>Счёт {esc(number)}</title><style>
body{{font-family:Arial,sans-serif;color:#172033;margin:32px}}table{{width:100%;border-collapse:collapse}}
th,td{{border:1px solid #9ca3af;padding:6px;text-align:left}}dl{{line-height:1.6}}
</style></head><body>{logo}<h1>Счёт-протокол на оплату № {esc(number)} от {esc(prepared['document_date'])}</h1>
<dl><dt>Продавец</dt><dd>{esc(seller['name'])}, УНП {esc(seller['unp'])}, {esc(seller['address'])}</dd>
<dt>Банк / счёт</dt><dd>{esc(seller['bank'])}, {esc(seller['bik'])}, {esc(seller['account'])}</dd>
{party_details}</dl>
<table><thead><tr><th>№</th><th>Код</th><th>{line_heading}</th><th>Количество</th><th>Ед.</th><th>{esc(price_heading)}</th>
<th>НДС %</th><th>Нетто</th><th>НДС</th><th>Всего</th></tr></thead><tbody>{rows}</tbody></table>
<p>Всего: {esc(prepared['amount'])} {esc(prepared['currency'])}</p>
<p>{supply_description}</p>
<p>Счёт действителен до {esc(valid_until)} включительно.</p>
{f'<p>{esc(terms)}</p>' if terms else ''}
<p>Основание цен и ставок: {esc(prepared['pricing_evidence'])}.</p>{facsimile}</body></html>'''


def capture_erp_invoice(doc, prepared, actor, *, logo_data_url=None, attached_branding=None):
    if doc.original_html or doc.snapshot_json or doc.issued_at:
        raise HTTPException(409, 'An existing original cannot be captured again')
    facsimile = ""
    metadata = None
    if attached_branding:
        from modules.sales.routes import _contract_facsimile_block

        metadata, assets = attached_branding
        facsimile = _contract_facsimile_block({
            **assets, 'director': metadata['signer'], 'signature_position': metadata['position'],
        })
    original_html = render_erp_invoice(doc.number, prepared, logo_data_url=logo_data_url, facsimile=facsimile)
    validate_static(original_html)
    doc.amount = Decimal(prepared['amount'])
    if 'fixed_payment_term' in prepared:
        doc.payment_terms = prepared['payment_terms']
    doc.valid_until = datetime.fromisoformat(prepared['valid_until']).date()
    doc.snapshot_json = {**prepared, 'schema_version': 1, 'issuance_mode': 'erp_issuance_v1',
                         'document_id': doc.id, 'version': doc.version, 'number': doc.number,
                         'kind': 'invoice', 'items': prepared['lines'],
                         'created_at': doc.created_at.isoformat()}
    if metadata is not None:
        doc.snapshot_json['document_branding'] = metadata
    doc.original_html = original_html
    doc.content_sha256 = digest(original_html)
    doc.issued_at = datetime.now(timezone.utc).replace(tzinfo=None)
    doc.issued_by = actor
