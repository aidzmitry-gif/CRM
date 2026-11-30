"""Company service nomenclature and dated gross prices, independent of stock."""
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)
from sqlalchemy import (
    CheckConstraint,
    Date,
    ForeignKey,
    Numeric,
    String,
    UniqueConstraint,
    event,
    or_,
    select,
    text,
)
from sqlalchemy.orm import Mapped, aliased, mapped_column

from config.settings import get_settings
from core.db.base import Base
from core.domain.installation import PlatformInstallation
from core.domain.reference import Currency, Unit
from core.runtime.deps import get_session
from core.services.auth import get_current_user
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    authorize_catalog_price_reader,
    authorize_catalog_price_writer,
)
from modules.sales.catalog_price_routes import PrivateNoStoreRoute
from modules.sales.catalog_price_store import PricePublicationConflict
from modules.sales.catalog_pricing import (
    PriceContractError,
    _digest,
    _exact_decimal,
    _text,
    calculate_gross_line,
)

router = APIRouter(route_class=PrivateNoStoreRoute, tags=["Услуги компании"])
LocalId = Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)]
PathId = Annotated[int, Path(gt=0, le=2_147_483_647)]
CurrencyCode = Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")]
DECIMAL_LIMIT = Decimal("1000000000000")


def exact_day(value):
    if not isinstance(value, str):
        raise ValueError("Укажите дату в формате ГГГГ-ММ-ДД.")
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError("Укажите дату в формате ГГГГ-ММ-ДД.")
    return result


PriceDay = Annotated[date, BeforeValidator(exact_day)]


class CustomerService(Base):
    __tablename__ = "customer_service"
    __table_args__ = (
        UniqueConstraint("organization_id", "code", name="uq_customer_service_code"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    code: Mapped[str] = mapped_column(String(64))
    title: Mapped[str] = mapped_column(String(255))
    unit_id: Mapped[int] = mapped_column(ForeignKey("ref_unit.id"))
    actor: Mapped[str] = mapped_column(String(200))


PRICE_TERMS = (
    "(state = 'active' AND gross_unit IS NOT NULL AND gross_unit > 0 AND gross_unit < 1000000000000 "
    "AND vat_rate IS NOT NULL AND vat_rate >= 0 AND vat_rate <= 100 AND vat_basis IS NOT NULL) "
    "OR (state = 'withdrawn' AND gross_unit IS NULL AND vat_rate IS NULL AND vat_basis IS NULL)"
)


class CustomerServicePrice(Base):
    __tablename__ = "customer_service_price"
    __table_args__ = (
        UniqueConstraint("service_id", "currency", "revision", name="uq_customer_service_price_revision"),
        UniqueConstraint("service_id", "request_key", name="uq_customer_service_price_request"),
        CheckConstraint(PRICE_TERMS, name="customer_service_price_terms"),
        CheckConstraint("revision > 0", name="customer_service_price_revision_positive"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    service_id: Mapped[int] = mapped_column(ForeignKey("sales.customer_service.id"))
    currency: Mapped[str] = mapped_column(String(3), ForeignKey("ref_currency.code"))
    revision: Mapped[int] = mapped_column()
    effective_from: Mapped[date] = mapped_column(Date)
    state: Mapped[str] = mapped_column(String(9))
    gross_unit: Mapped[Decimal | None] = mapped_column(Numeric(14, 2))
    vat_rate: Mapped[Decimal | None] = mapped_column(Numeric(5, 2))
    vat_basis: Mapped[str | None] = mapped_column(String(200))
    source_evidence: Mapped[str] = mapped_column(String(1000))
    actor: Mapped[str] = mapped_column(String(200))
    request_key: Mapped[str] = mapped_column(String(160))
    request_digest: Mapped[str] = mapped_column(String(64))


def _immutable(*_):
    raise ValueError("Customer service identities and price versions are immutable")


for model in (CustomerService, CustomerServicePrice):
    event.listen(model, "before_update", _immutable)
    event.listen(model, "before_delete", _immutable)


class ScopedCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_installation_revision: LocalId


class CreateService(ScopedCommand):
    code: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]
    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]
    unit_id: LocalId


class PublishServicePrice(ScopedCommand):
    currency: CurrencyCode
    expected_revision: Annotated[int, Field(strict=True, ge=0, lt=2_147_483_647)]
    effective_from: PriceDay
    state: Literal["active", "withdrawn"]
    gross_unit: str | None
    vat_rate: str | None
    vat_basis: str | None
    source_evidence: str
    request_key: str

    @model_validator(mode="after")
    def terms(self):
        _text("source_evidence", self.source_evidence, 1000)
        _text("request_key", self.request_key, 160)
        if self.state == "withdrawn":
            if any(value is not None for value in (self.gross_unit, self.vat_rate, self.vat_basis)):
                raise ValueError("У снятой цены не может быть денежных реквизитов.")
        else:
            _exact_decimal("gross_unit", self.gross_unit, positive=True, maximum=DECIMAL_LIMIT)
            _exact_decimal("vat_rate", self.vat_rate, positive=False, maximum=Decimal("100.00"))
            _text("vat_basis", self.vat_basis, 200)
        return self


class ServiceQuote(ScopedCommand):
    currency: CurrencyCode
    as_of: PriceDay
    quantity: str = Field(min_length=4, max_length=15)
    price_id: LocalId
    price_digest: str = Field(pattern=r"^[0-9a-f]{64}$")


def card_facts(card, unit):
    return {"id": card.id, "code": card.code, "title": card.title, "organization_id": card.organization_id,
            "unit_id": unit.id, "unit_code": unit.code, "unit_title": unit.title}


def price_facts(card, row):
    facts = {"id": row.id, "service_id": card.id, "organization_id": card.organization_id, "revision": row.revision,
             "currency": row.currency, "effective_from": row.effective_from.isoformat(), "state": row.state,
             "gross_unit": format(row.gross_unit, ".2f") if row.gross_unit is not None else None,
             "vat_rate": format(row.vat_rate, ".2f") if row.vat_rate is not None else None,
             "vat_basis": row.vat_basis, "source_evidence": row.source_evidence, "actor": row.actor}
    return {**facts, "content_digest": _digest(facts)}


def dated_price(service_id, currency, as_of):
    return (select(CustomerServicePrice)
            .where(CustomerServicePrice.service_id == service_id, CustomerServicePrice.currency == currency,
                   CustomerServicePrice.effective_from <= as_of)
            .order_by(CustomerServicePrice.effective_from.desc(), CustomerServicePrice.revision.desc()).limit(1))


async def writer(session, user, org_id):
    dialect = session.get_bind().dialect.name
    if (dialect == "postgresql" and await session.scalar(text("SHOW transaction_isolation")) != "read committed"
            or dialect not in ("postgresql", "sqlite")):
        raise PricePublicationConflict("Customer service catalog requires READ COMMITTED")
    actor = await authorize_catalog_price_writer(session, org_id, user, auth_mode=get_settings().auth_mode)
    installation = await session.scalar(select(PlatformInstallation).where(PlatformInstallation.id == 1)
                                        .with_for_update(read=True).execution_options(populate_existing=True))
    if installation is None or installation.organization_id != org_id:
        raise CatalogPriceAuthorizationError("Catalog price access denied")
    return f"app_user:{actor.id}", installation.revision


async def read_card(session, org_id, service_id):
    found = (await session.execute(select(CustomerService, Unit).join(Unit, Unit.id == CustomerService.unit_id)
        .where(CustomerService.organization_id == org_id, CustomerService.id == service_id)
        .with_for_update(read=True))).one_or_none()
    if found is None:
        raise HTTPException(404, "Услуга компании не найдена.")
    return found


async def ensure_currency(session, currency):
    active = await session.scalar(select(Currency.code).where(
        Currency.code == currency, Currency.is_active.is_(True)).with_for_update(read=True))
    if active is None:
        raise HTTPException(422, "Выберите действующую валюту.")


@router.post("/organizations/{org_id}/customer-services", status_code=201)
async def create_service(org_id: PathId, data: CreateService, session=Depends(get_session), user=Depends(get_current_user)):
    actor, revision = await writer(session, user, org_id)
    if revision != data.expected_installation_revision:
        raise PricePublicationConflict("Installation revision changed")
    row = await session.scalar(select(CustomerService).where(
        CustomerService.organization_id == org_id, CustomerService.code == data.code))
    if row is not None and (row.title, row.unit_id) != (data.title, data.unit_id):
        raise HTTPException(409, "Код уже принадлежит другой карточке услуги.")
    unit = await session.scalar(select(Unit).where(Unit.id == data.unit_id, Unit.is_active.is_(True))
                                .with_for_update(read=True))
    if unit is None:
        raise HTTPException(422, "Выберите действующую единицу измерения.")
    if row is None:
        row = CustomerService(organization_id=org_id, code=data.code, title=data.title, unit_id=unit.id, actor=actor)
        session.add(row)
        await session.flush()
    result = card_facts(row, unit)
    await session.commit()
    return result


@router.post("/organizations/{org_id}/customer-services/{service_id}/prices", status_code=201)
async def publish_service_price(org_id: PathId, service_id: PathId, data: PublishServicePrice,
                                session=Depends(get_session), user=Depends(get_current_user)):
    actor, revision = await writer(session, user, org_id)
    card, unit = await read_card(session, org_id, service_id)
    request_digest = _digest(data.model_dump(mode="json"))
    row = await session.scalar(select(CustomerServicePrice).where(
        CustomerServicePrice.service_id == card.id, CustomerServicePrice.request_key == data.request_key))
    if row is not None and row.request_digest != request_digest:
        raise HTTPException(409, "Этот ключ уже использован для другого изменения цены.")
    if row is None:
        if revision != data.expected_installation_revision:
            raise PricePublicationConflict("Installation revision changed")
        if not unit.is_active:
            raise HTTPException(409, "Единица измерения услуги снята с использования.")
        await ensure_currency(session, data.currency)
        latest = await session.scalar(select(CustomerServicePrice.revision).where(
            CustomerServicePrice.service_id == card.id, CustomerServicePrice.currency == data.currency)
            .order_by(CustomerServicePrice.revision.desc()).limit(1)) or 0
        if latest != data.expected_revision:
            raise HTTPException(409, "Цена услуги изменилась. Откройте её заново.")
        fields = data.model_dump(exclude={"expected_revision", "expected_installation_revision"})
        if data.state == "active":
            fields.update(gross_unit=Decimal(data.gross_unit), vat_rate=Decimal(data.vat_rate))
        row = CustomerServicePrice(service_id=card.id, revision=latest + 1, actor=actor, request_digest=request_digest,
                                   **fields)
        session.add(row)
        await session.flush()
        await session.refresh(row)
    result = price_facts(card, row)
    await session.commit()
    return result


@router.get("/organizations/{org_id}/customer-services")
async def list_services(org_id: PathId, currency: CurrencyCode, as_of: PriceDay,
                        expected_installation_revision: int = Query(gt=0, le=2_147_483_647),
                        after_id: int = Query(default=0, ge=0, le=2_147_483_647),
                        q: str = Query(default="", max_length=100),
                        session=Depends(get_session), user=Depends(get_current_user)):
    await authorize_catalog_price_reader(session, org_id, expected_installation_revision, user,
                                        auth_mode=get_settings().auth_mode)
    await ensure_currency(session, currency)
    price = aliased(CustomerServicePrice)
    current = (dated_price(CustomerService.id, currency, as_of)
               .with_only_columns(CustomerServicePrice.id).correlate(CustomerService).scalar_subquery())
    query = (select(CustomerService, Unit, price).join(Unit, Unit.id == CustomerService.unit_id)
             .outerjoin(price, price.id == current).where(CustomerService.organization_id == org_id,
                 CustomerService.id > after_id, Unit.is_active.is_(True)))
    if term := q.strip():
        query = query.where(or_(CustomerService.code.icontains(term, autoescape=True),
                                CustomerService.title.icontains(term, autoescape=True)))
    rows = (await session.execute(query.order_by(CustomerService.id).limit(101))).all()
    return {"items": [{**card_facts(card, unit), "price": price_facts(card, terms) if terms else None}
                      for card, unit, terms in rows[:100]],
            "next_after_id": rows[99][0].id if len(rows) > 100 else None}


@router.post("/organizations/{org_id}/customer-services/{service_id}/quote")
async def quote_service(org_id: PathId, service_id: PathId, data: ServiceQuote,
                        session=Depends(get_session), user=Depends(get_current_user)):
    await authorize_catalog_price_reader(session, org_id, data.expected_installation_revision, user,
                                        auth_mode=get_settings().auth_mode)
    await ensure_currency(session, data.currency)
    return await prepare_service_quote(
        session, org_id, service_id, currency=data.currency, as_of=data.as_of, quantity=data.quantity,
        price_id=data.price_id, price_digest=data.price_digest,
    )


async def prepare_service_quote(session, org_id, service_id, *, currency, as_of, quantity, price_id, price_digest):
    card, unit = await read_card(session, org_id, service_id)
    terms = await session.scalar(dated_price(card.id, currency, as_of))
    if not unit.is_active or terms is None or terms.state != "active":
        raise HTTPException(409, "Для услуги нет действующей цены на эту дату в выбранной валюте.")
    price = price_facts(card, terms)
    if (price_id, price_digest) != (terms.id, price["content_digest"]):
        raise HTTPException(409, "Цена услуги изменилась. Обновите подбор.")
    try:
        amounts = calculate_gross_line(quantity=quantity, gross_unit=price["gross_unit"], vat_rate=price["vat_rate"])
    except PriceContractError as exc:
        raise HTTPException(422, "Проверьте количество услуги и итоговую сумму.") from exc
    return {"service": card_facts(card, unit), "price": price, "quantity": quantity,
            "as_of": as_of, "amounts": asdict(amounts), "requires_stock": False}
