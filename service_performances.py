"""Post a confirmed service act against exact immutable invoice quantities."""
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Annotated
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlalchemy import JSON, ForeignKey, Integer, String, UniqueConstraint, event, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.runtime.deps import get_core, get_session
from core.services.auth import get_current_user
from modules.accounting import automatic_shipments, fx_service_valuation, service
from modules.accounting.models import Line, Policy
from modules.accounting.schemas import LineInput, PostingInput
from modules.accounting.shipment_source_valuation import _cumulative, _money, _units
from modules.sales import documents
from modules.sales.access import get_deal_access_for_user
from modules.sales.accounting_ownership import DealOwnership, immutable
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.invoice_issuance import lock_context, verified_receipt
from modules.sales.models import DealDocument

router = APIRouter(route_class=PrivateNoStoreRoute, tags=["Оказанные услуги"])


class ServicePerformance(Base):
    __tablename__ = "service_performance"
    __table_args__ = (
        UniqueConstraint("organization_id", "document_id", "act_number", name="uq_service_performance_act"),
        UniqueConstraint("organization_id", "request_key", name="uq_service_performance_request"),
        {"schema": "sales"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    document_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"), index=True)
    document_version: Mapped[int] = mapped_column(Integer)
    content_sha256: Mapped[str] = mapped_column(String(64))
    act_number: Mapped[str] = mapped_column(String(80))
    request_key: Mapped[str] = mapped_column(String(36))
    request_digest: Mapped[str] = mapped_column(String(64))
    entry_id: Mapped[int] = mapped_column(ForeignKey("accounting.entry.id"), unique=True)
    snapshot: Mapped[dict] = mapped_column(JSON)


event.listen(ServicePerformance, "before_update", immutable)
event.listen(ServicePerformance, "before_delete", immutable)


class ServicePerformanceReversal(Base):
    __tablename__ = "service_performance_reversal"
    __table_args__ = (
        UniqueConstraint("organization_id", "request_key", name="uq_service_reversal_request"),
        {"schema": "sales"},
    )

    performance_id: Mapped[str] = mapped_column(ForeignKey("sales.service_performance.id"), primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    entry_id: Mapped[int] = mapped_column(ForeignKey("accounting.entry.id"), unique=True)
    request_key: Mapped[str] = mapped_column(String(36))
    request_digest: Mapped[str] = mapped_column(String(64))
    reversed_on: Mapped[date]
    command: Mapped[dict] = mapped_column(JSON)


event.listen(ServicePerformanceReversal, "before_update", immutable)
event.listen(ServicePerformanceReversal, "before_delete", immutable)


class ServicePerformanceLine(BaseModel):
    model_config = ConfigDict(extra="forbid")
    line_no: int = Field(strict=True, gt=0, le=1000)
    quantity: Annotated[str, Field(pattern=r"^(?:0|[1-9][0-9]{0,11})\.[0-9]{2}$")]


class ServicePerformanceInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    expected_version: int = Field(strict=True, gt=0)
    expected_content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    request_key: UUID
    act_number: str = Field(min_length=1, max_length=80)
    performed_on: date
    evidence: str = Field(min_length=3, max_length=500)
    lines: list[ServicePerformanceLine] = Field(min_length=1, max_length=250)

    @model_validator(mode="after")
    def unique_lines(self):
        if len({row.line_no for row in self.lines}) != len(self.lines):
            raise ValueError("Каждую строку счёта можно выбрать один раз")
        if any(row.quantity == "0.00" for row in self.lines):
            raise ValueError("Количество оказанной услуги должно быть больше нуля")
        return self


class ServicePerformanceReversalInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    expected_version: int = Field(strict=True, gt=0)
    expected_content_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    request_key: UUID
    reversed_on: date
    reason: str = Field(min_length=3, max_length=500)


async def completion_exists(session, organization_id, document_id):
    return (await session.scalar(select(ServicePerformance.id).where(
        ServicePerformance.organization_id == organization_id, ServicePerformance.document_id == document_id,
        ~select(ServicePerformanceReversal.performance_id)
        .where(ServicePerformanceReversal.performance_id == ServicePerformance.id).exists(),
    ).limit(1))) is not None


def performed_amounts(invoice_lines, requests, prior, reopened):
    frozen = {row["line_no"]: row for row in invoice_lines if row.get("line_kind") == "service"}
    result = []
    for request in requests:
        line = frozen.get(request["line_no"])
        if line is None:
            raise HTTPException(422, "Для акта выберите строки услуг из выпущенного счёта")
        qty = _units(request["quantity"])
        before = prior[request["line_no"]]
        ordered, net, gross = (_units(line[key]) for key in ("qty", "net", "total"))
        if before + qty > ordered:
            raise HTTPException(409, f"В строке {request['line_no']} превышено количество из счёта")
        if request["line_no"] in reopened:
            recognized_net, recognized_gross = reopened[request["line_no"]]
            ordered, net, gross, before = ordered - before, net - recognized_net, gross - recognized_gross, 0
        initial = _cumulative(before, ordered, net, gross)
        final = _cumulative(before + qty, ordered, net, gross)
        amounts = _money([end - start for start, end in zip(initial, final, strict=True)])
        result.append({**request, "service_id": line["service_id"], "service_code": line["service_code"],
                       "vat_rate": line["vat_rate"], "vat_basis": line["vat_basis"], **amounts})
    if not any(_units(row["gross"]) for row in result):
        raise HTTPException(422, "Сумма акта равна нулю. Объедините оказанные количества")
    return result


def commercial_amounts(lines):
    return {"lines": lines, "totals": _money([
        sum(_units(row[key]) for row in lines) for key in ("net", "tax", "gross")
    ])}


async def service_invoice_snapshot(session, invoice, organization_id, performed_on):
    if invoice.status not in {"issued", "paid", "posted"} or invoice.superseded_by_id is not None:
        raise HTTPException(409, "Акт можно оформить только по действующему счёту")
    try:
        if await verified_receipt(session, invoice, organization_id) is None:
            raise ValueError("Missing issuance receipt")
        snapshot = invoice.snapshot_json
        issued_on = date.fromisoformat(snapshot["document_date"])
    except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
        raise HTTPException(409, "Проверьте оригинал счёта") from exc
    if not issued_on <= performed_on <= datetime.now(ZoneInfo("Europe/Minsk")).date():
        raise HTTPException(422, "Дата оказания должна быть между датой счёта и сегодняшним днём")
    return snapshot


async def invoice_contract(session, invoice):
    candidates = (await session.scalars(select(DealDocument).where(
        DealDocument.deal_id == invoice.deal_id, DealDocument.kind == "contract",
        DealDocument.status.in_(("issued", "posted", "paid")), DealDocument.superseded_by_id.is_(None),
    ).order_by(DealDocument.id))).all()
    linked = []
    for contract in candidates:
        try:
            if documents.contract_invoice_reference(contract) == (invoice.id, invoice.version):
                documents.original(contract, issued_only=True)
                documents.require_same_package_parties(invoice, contract)
                linked.append(contract)
        except (KeyError, TypeError, ValueError, HTTPException):
            raise HTTPException(409, "Проверьте действующий договор по счёту") from None
    if len(linked) > 1:
        raise HTTPException(409, "К счёту привязано несколько действующих договоров")
    return linked[0] if linked else None


def journal_lines(document_id, buyer, settings, rows):
    output = []
    buyer_dimensions = {**buyer, "settlement_document": f"sales:document:{document_id}"}
    for row in rows:
        gross, tax = Decimal(row["gross"]), Decimal(row["tax"])
        if not gross:
            continue
        detail = {key: str(row[key]) for key in ("service_id", "service_code", "line_no", "vat_rate", "vat_basis")}
        output.extend((
            LineInput(account=settings.buyer_account, side="debit", amount=gross, dimensions=buyer_dimensions),
            LineInput(account=settings.revenue_account, side="credit", amount=gross, dimensions=detail),
        ))
        if tax:
            output.extend((
                LineInput(account=settings.vat_revenue_account, side="debit", amount=tax, dimensions=detail),
                LineInput(account=settings.vat_payable_account, side="credit", amount=tax, dimensions=detail),
            ))
    return output


async def lock_service_invoice(session, core, user, org_id, document_id, data):
    deal_id = await session.scalar(select(DealDocument.deal_id).join(
        DealOwnership, DealOwnership.deal_id == DealDocument.deal_id,
    ).where(DealDocument.id == document_id, DealDocument.kind == "invoice", DealOwnership.organization_id == org_id))
    if deal_id is None:
        raise HTTPException(404, "Счёт не найден")
    access = await get_deal_access_for_user(session, user)
    _, actor = await lock_context(session, core, user, access, deal_id, org_id)
    invoice = await session.scalar(select(DealDocument).where(DealDocument.id == document_id)
                                   .with_for_update().execution_options(populate_existing=True))
    if (invoice is None or invoice.version != data.expected_version
            or invoice.content_sha256 != data.expected_content_sha256):
        raise HTTPException(409, "Откройте действующую версию счёта")
    return invoice, actor


async def performance_history(session, org_id, document_id, request_key=None):
    scope = ServicePerformance.document_id == document_id
    if request_key is not None:
        scope = or_(scope, ServicePerformance.request_key == str(request_key))
    return (await session.execute(select(ServicePerformance, ServicePerformanceReversal.reversed_on)
        .outerjoin(ServicePerformanceReversal, ServicePerformanceReversal.performance_id == ServicePerformance.id)
        .where(ServicePerformance.organization_id == org_id, scope))).all()


def available_lines(invoice_lines, requested, previous, on, *, foreign=False):
    prior = defaultdict(int)
    recognized = defaultdict(lambda: [0, 0])
    reversed_lines = set()
    requested_numbers = {row["line_no"] for row in requested}
    for saved, reversed_on in previous:
        result = saved.snapshot["result"]
        performed_on = date.fromisoformat(result["performed_on"])
        for row in result["lines"]:
            number = row["line_no"]
            if number in requested_numbers and (reversed_on or performed_on) > on:
                raise HTTPException(409, f"По строке {number} уже проведена операция более поздней датой")
            if reversed_on and not foreign:
                reversed_lines.add(number)
            if not reversed_on:
                prior[number] += _units(row["quantity"])
                recognized[number][0] += _units(row["net"])
                recognized[number][1] += _units(row["gross"])
    return performed_amounts(invoice_lines, requested, prior,
                             {number: recognized[number] for number in reversed_lines})


@router.post("/organizations/{org_id}/invoices/{document_id}/service-performances/foreign-preview")
async def foreign_service_preview(org_id: int, document_id: int, data: ServicePerformanceInput,
                                  session=Depends(get_session), core=Depends(get_core), user=Depends(get_current_user)):
    invoice, _ = await lock_service_invoice(session, core, user, org_id, document_id, data)
    snapshot = await service_invoice_snapshot(session, invoice, org_id, data.performed_on)
    if snapshot["currency"] not in {"USD", "EUR"}:
        raise HTTPException(409, "Для этого расчёта выберите счёт в USD или EUR")
    previous = await performance_history(session, org_id, document_id)
    requested = sorted((line.model_dump(mode="json") for line in data.lines), key=lambda line: line["line_no"])
    lines = available_lines(snapshot["lines"], requested, previous, data.performed_on, foreign=True)
    try:
        calculated = await fx_service_valuation.prepare_act(
            session, org_id, invoice, data.performed_on, commercial_amounts(lines),
        )
    except service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc
    return {**calculated, "posted": False}


@router.post("/organizations/{org_id}/invoices/{document_id}/service-performances", status_code=201)
async def complete_service(org_id: int, document_id: int, data: ServicePerformanceInput,
                           session=Depends(get_session), core=Depends(get_core), user=Depends(get_current_user)):
    invoice, actor = await lock_service_invoice(session, core, user, org_id, document_id, data)
    command = data.model_dump(mode="json")
    command["lines"].sort(key=lambda row: row["line_no"])
    checksum = documents.digest(command)
    previous = await performance_history(session, org_id, document_id, data.request_key)
    for saved, _ in previous:
        if saved.request_key == str(data.request_key):
            if saved.document_id != document_id or saved.request_digest != checksum:
                raise HTTPException(409, "Ключ акта уже использован")
            return {**saved.snapshot["result"], "replayed": True}
        if saved.act_number == data.act_number:
            raise HTTPException(409, "Этот акт уже зарегистрирован по счёту")
    snapshot = await service_invoice_snapshot(session, invoice, org_id, data.performed_on)
    foreign = snapshot["currency"] != "BYN"
    if foreign and (session.get_bind().dialect.name != "postgresql" or snapshot["currency"] not in {"USD", "EUR"}):
        raise HTTPException(409, "Валютный акт требует подтверждённого учёта в USD или EUR")
    lines = available_lines(snapshot["lines"], command["lines"], previous, data.performed_on, foreign=foreign)
    identity = str(uuid4())
    amounts = commercial_amounts(lines)
    proof = {}
    try:
        if foreign:
            from modules.accounting.fx_shipment_posting import buyer_dimensions

            plan = await fx_service_valuation.prepare_act(session, org_id, invoice, data.performed_on, amounts)
            value = plan["valuation"]
            proof = {"foreign_valuation": value}
            buyer = buyer_dimensions(value["transaction_basis"])
            policy_id = value["policy_id"]
            posting_lines = [LineInput.model_validate(row["line"]) for row in plan["journal"]]
            if len(posting_lines) > 1000:
                raise service.AccountingError("Слишком много строк валютного журнала для одного акта")
        else:
            buyer = {"counterparty": snapshot["buyer"]["name"], "counterparty_id": str(snapshot["buyer"]["counterparty_id"])}
            if snapshot["buyer"].get("unp"):
                buyer["counterparty_unp"] = snapshot["buyer"]["unp"]
            contract = await invoice_contract(session, invoice)
            if contract:
                buyer.update(contract=contract.number, contract_id=str(contract.id), contract_version=str(contract.version),
                             contract_source="sales", contract_title="Договор продажи")
            policy, settings = await automatic_shipments.effective_settings(session, org_id, data.performed_on, inventory=False)
            policy_id = policy.id
            posting_lines = journal_lines(document_id, buyer, settings, lines)
        posting = PostingInput(source=f"sales:service-performance:{identity}", source_version=1,
            operation="customer_service_sale",
            rule_version=service.FOREIGN_SERVICE_SALE_RULE if foreign else "customer-service-sale-v1",
            document_date=data.performed_on, operation_date=data.performed_on, posting_date=data.performed_on,
            policy_id=policy_id, explanation=f"Акт {data.act_number}. {data.evidence}", lines=posting_lines)
        if foreign:
            proof["posting_document"] = posting.model_dump(mode="json")
        entry = await service.post(session, org_id, posting, actor, core.event_bus,
                                   customer_service_sale=True, foreign_service_sale=foreign)
    except service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc
    result = {"id": identity, "document_id": document_id, "entry_id": entry.id,
              "act_number": data.act_number, "performed_on": data.performed_on.isoformat(), "currency": snapshot["currency"],
              **amounts}
    if foreign:
        result["valuation_totals"] = proof["foreign_valuation"]["totals"]
    session.add(ServicePerformance(id=identity, organization_id=org_id, document_id=document_id,
        document_version=invoice.version, content_sha256=invoice.content_sha256, act_number=data.act_number,
        request_key=str(data.request_key), request_digest=checksum, entry_id=entry.id,
        snapshot={"command": command, "result": result, "buyer_dimensions": buyer, **proof}))
    try:
        await session.commit()
    except IntegrityError as exc:
        if not foreign or getattr(exc.orig, "sqlstate", None) not in {"23514", "23505"}:
            raise
        await session.rollback()
        raise HTTPException(409, "Валютный акт и проводка расходятся с подтверждёнными основаниями") from exc
    return {**result, "replayed": False}


@router.post("/organizations/{org_id}/invoices/{document_id}/service-performances/{performance_id}/reverse",
             status_code=201)
async def reverse_service(org_id: int, document_id: int, performance_id: UUID, data: ServicePerformanceReversalInput,
                          session=Depends(get_session), core=Depends(get_core), user=Depends(get_current_user)):
    invoice, actor = await lock_service_invoice(session, core, user, org_id, document_id, data)
    performance = await session.scalar(select(ServicePerformance).where(
        ServicePerformance.id == str(performance_id), ServicePerformance.organization_id == org_id,
        ServicePerformance.document_id == document_id,
    ))
    if performance is None:
        raise HTTPException(404, "Акт по этому счёту не найден")
    foreign = performance.snapshot["result"]["currency"] != "BYN"
    if foreign and session.get_bind().dialect.name != "postgresql":
        raise HTTPException(409, "Валютное сторно требует подтверждённого учёта")
    command = data.model_dump(mode="json")
    checksum = documents.digest(command)
    saved = await session.scalar(select(ServicePerformanceReversal).where(
        ServicePerformanceReversal.organization_id == org_id,
        ServicePerformanceReversal.request_key == str(data.request_key),
    ))
    if saved:
        if saved.performance_id != performance.id or saved.request_digest != checksum:
            raise HTTPException(409, "Ключ сторно уже использован")
        return reversal_result(performance, saved, replayed=True)
    if (invoice.status not in {"issued", "paid", "posted"} or invoice.superseded_by_id is not None
            or invoice.version != performance.document_version or invoice.content_sha256 != performance.content_sha256):
        raise HTTPException(409, "Сторно требует действующего оригинала счёта")
    try:
        if await verified_receipt(session, invoice, org_id) is None:
            raise ValueError("Missing issuance receipt")
    except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
        raise HTTPException(409, "Проверьте оригинал счёта") from exc
    if await session.get(ServicePerformanceReversal, performance.id):
        raise HTTPException(409, "Акт уже сторнирован")
    performed_on = date.fromisoformat(performance.snapshot["result"]["performed_on"])
    if not performed_on <= data.reversed_on <= datetime.now(ZoneInfo("Europe/Minsk")).date():
        raise HTTPException(422, "Дата сторно должна быть между датой акта и сегодняшним днём")
    numbers = {row["line_no"] for row in performance.snapshot["result"]["lines"]}
    history = (await session.execute(select(ServicePerformance.snapshot, ServicePerformanceReversal.reversed_on)
        .outerjoin(ServicePerformanceReversal, ServicePerformanceReversal.performance_id == ServicePerformance.id)
        .where(ServicePerformance.document_id == document_id))).all()
    for snapshot, reversed_on in history:
        result = snapshot["result"]
        last_date = reversed_on or date.fromisoformat(result["performed_on"])
        if last_date > data.reversed_on and any(row["line_no"] in numbers for row in result["lines"]):
            raise HTTPException(409, "Дата сторно предшествует более поздней операции по строке счёта")
    policy_id = await session.scalar(select(Policy.id).where(
        Policy.organization_id == org_id, Policy.effective_from <= data.reversed_on,
    ).order_by(Policy.effective_from.desc()).limit(1))
    if policy_id is None:
        raise HTTPException(409, "Для даты сторно требуется действующая учётная политика")
    try:
        if foreign:
            await fx_service_valuation.verify_reversal_history(session, org_id, performance, data.reversed_on)
            original_lines = [LineInput.model_validate(row) for row in performance.snapshot["posting_document"]["lines"]]
        else:
            journal = (await session.scalars(select(Line).where(Line.entry_id == performance.entry_id)
                                             .order_by(Line.id))).all()
            original_lines = [LineInput(account=row.account_code, side=row.side, amount=row.amount,
                                        dimensions=row.dimensions) for row in journal]
        posting = PostingInput(source=f"sales:service-performance-reversal:{performance.id}", source_version=1,
            operation="customer_service_reversal",
            rule_version=service.FOREIGN_SERVICE_REVERSAL_RULE if foreign else "customer-service-reversal-v1",
            document_date=data.reversed_on, operation_date=data.reversed_on, posting_date=data.reversed_on,
            correction_of=performance.entry_id, policy_id=policy_id, explanation=data.reason,
            lines=[line.model_copy(update={"side": "credit" if line.side == "debit" else "debit"})
                   for line in original_lines])
        entry = await service.post(session, org_id, posting, actor, core.event_bus, customer_service_reversal=True)
    except service.AccountingError as exc:
        raise HTTPException(409, str(exc)) from exc
    saved = ServicePerformanceReversal(performance_id=performance.id, organization_id=org_id,
        entry_id=entry.id, request_key=str(data.request_key), request_digest=checksum,
        reversed_on=data.reversed_on, command=command)
    session.add(saved)
    await session.commit()
    return reversal_result(performance, saved, replayed=False)


def reversal_result(performance, saved, *, replayed):
    return {"performance_id": performance.id, "document_id": performance.document_id,
            "original_entry_id": performance.entry_id, "entry_id": saved.entry_id,
            "reversed_on": saved.reversed_on.isoformat(), "reason": saved.command["reason"],
            "lines": performance.snapshot["result"]["lines"], "totals": performance.snapshot["result"]["totals"],
            "currency": performance.snapshot["result"]["currency"], "replayed": replayed}
