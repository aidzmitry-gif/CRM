"""Pydantic-схемы API модуля Sales (вход/выход), отдельно от ORM-моделей."""
from __future__ import annotations

import datetime
import hashlib
import json
import re
from decimal import Decimal, InvalidOperation
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    UUID4,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    computed_field,
    field_validator,
    model_serializer,
    model_validator,
)

from core.services.wms import OriginSliceIn
from modules.sales.catalog_pricing import calculate_gross_line
from modules.sales.custom_card_fields import CustomCardField, CustomCardUpdate


class DealCreate(BaseModel):
    """Данные для создания сделки."""

    number: str
    title: str
    counterparty: str
    counterparty_id: int | None = Field(default=None, ge=1)
    branch_id: int | None = Field(default=None, ge=1)
    crm_client_id: int | None = Field(default=None, gt=0)
    amount: float = 0.0
    priority: str = "Средний"
    stage: str = "new"
    owner: str = ""
    owner_id: int | None = None
    next_step: str | None = None
    next_step_at: datetime.datetime | None = None
    deal_date: str | None = None
    closed_date: str | None = None
    focus: bool = False
    starred: bool = False
    probability: int | None = None
    expected_close_date: str | None = None
    funnel: str = "new_clients"
    # Крайняя дата отгрузки + штрафные санкции за опоздание (дата уходит в закупки).
    # Границы режут переполнение колонок БД (Numeric(6,2)/String) в 422 на валидации, а не в 500.
    ship_deadline: str | None = Field(default=None, max_length=32)
    penalty_rate_pct: float | None = Field(default=None, ge=0, le=9999.99)
    penalty_cap_pct: float | None = Field(default=None, ge=0, le=9999.99)
    penalty_terms: str | None = Field(default=None, max_length=512)


class DealBoardCreationScope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    request_key: UUID4


class BoardDealCreate(DealCreate):
    board_scope: DealBoardCreationScope | None = None


def _transition_naive_utc(value: datetime.datetime | None) -> datetime.datetime | None:
    if value is not None and value.tzinfo is not None:
        return value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return value


class DealExpectedTransition(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    funnel: StrictStr = Field(min_length=1, max_length=32)
    stage: StrictStr = Field(min_length=1, max_length=32)
    next_step: StrictStr | None = Field(max_length=128)
    next_step_at: datetime.datetime | None

    @field_validator("next_step_at")
    @classmethod
    def normalize_at(cls, value: datetime.datetime | None) -> datetime.datetime | None:
        return _transition_naive_utc(value)


class DealNextStepIfEmpty(BaseModel):
    model_config = ConfigDict(extra="forbid")

    text: StrictStr = Field(min_length=1, max_length=128)
    at: AwareDatetime

    @field_validator("text")
    @classmethod
    def require_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("next_step_if_empty text must not be blank")
        return value


class DealUpdate(BaseModel):
    """Частичное обновление сделки (все поля опциональны)."""

    expected_edit_token: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    expected_card_rule_version: StrictInt | None = Field(default=None, ge=0)
    target_card_rule_version: StrictInt | None = Field(default=None, ge=0)
    target_stage_id: StrictInt | None = Field(default=None, gt=0, le=2147483647)
    custom_update: CustomCardUpdate | None = None
    expected_transition: DealExpectedTransition | None = None
    expected_deferral_event_id: StrictInt | None = Field(default=None, gt=0, le=2_147_483_647)
    next_step_if_empty: DealNextStepIfEmpty | None = None
    use_meeting_for_next_step: Literal[True] | None = None
    title: str | None = None
    counterparty: str | None = None
    counterparty_id: int | None = Field(default=None, ge=1)
    branch_id: int | None = Field(default=None, ge=1)
    amount: float | None = None
    catalog_price_currency: StrictStr | None = None
    priority: str | None = None
    stage: str | None = None
    owner: str | None = None
    owner_id: int | None = None
    next_step: str | None = None
    next_step_at: datetime.datetime | None = None
    deal_date: str | None = None
    closed_date: str | None = None
    focus: bool | None = None
    starred: bool | None = None
    probability: int | None = None
    expected_close_date: str | None = None
    # Смена воронки (мульти-воронки): фиксируется в истории как смена стадии.
    funnel: str | None = None
    # Крайняя дата отгрузки + штраф за опоздание; смена даты → сигнал в закупки.
    # Границы (см. DealCreate) режут переполнение колонок БД в 422, а не в 500.
    ship_deadline: str | None = Field(default=None, max_length=32)
    penalty_rate_pct: float | None = Field(default=None, ge=0, le=9999.99)
    penalty_cap_pct: float | None = Field(default=None, ge=0, le=9999.99)
    penalty_terms: str | None = Field(default=None, max_length=512)

    @model_validator(mode="before")
    @classmethod
    def strict_card_identity(cls, data):
        if isinstance(data, dict) and any(
            data.get(name) is not None for name in ("expected_card_rule_version", "target_card_rule_version")
        ):
            for field in ("counterparty_id", "owner_id"):
                if field in data and (type(data[field]) is not int or not 0 < data[field] <= 2_147_483_647):
                    raise ValueError("Выберите корректный ID из справочника")
        return data

    @field_validator("catalog_price_currency")
    @classmethod
    def strict_catalog_price_currency(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[A-Z]{3}", value, flags=re.ASCII) is None:
            raise ValueError("catalog_price_currency must be null or three uppercase ASCII letters")
        return value

    @model_validator(mode="after")
    def auto_step_excludes_explicit_fields(self):
        if {"target_card_rule_version", "target_stage_id"} & self.model_fields_set:
            allowed = {
                "funnel", "stage", "expected_transition", "expected_edit_token", "target_card_rule_version", "target_stage_id",
                "custom_update", "title", "amount", "priority", "probability", "expected_close_date",
                "ship_deadline", "next_step", "next_step_at", "owner_id", "counterparty_id",
            }
            if (self.target_card_rule_version is None or self.target_stage_id is None or self.expected_card_rule_version is not None
                    or self.expected_transition is None or self.expected_edit_token is None
                    or not self.funnel or len(self.funnel) > 32 or not self.stage or len(self.stage) > 32
                    or self.funnel == self.expected_transition.funnel
                    or self.model_fields_set - allowed):
                raise ValueError("Для перехода укажите исходную карточку, целевой этап и версию его шаблона")
            if self.custom_update is not None and not self.target_card_rule_version:
                raise ValueError("Пользовательские поля требуют опубликованного целевого шаблона")
        elif self.custom_update is not None and (
            not self.expected_card_rule_version or self.expected_transition is not None
        ):
            raise ValueError("Пользовательские поля сохраняются из актуальной карточки")
        if self.expected_card_rule_version is not None and self.expected_edit_token is None:
            raise ValueError("expected_card_rule_version requires an edit token")
        if self.expected_card_rule_version is not None and {
            "funnel", "stage", "catalog_price_currency", "counterparty", "branch_id", "owner",
        } & self.model_fields_set:
            raise ValueError("expected_card_rule_version belongs to a field edit")
        if "expected_transition" in self.model_fields_set and self.expected_transition is None:
            raise ValueError("expected_transition must be an object when supplied")
        if "expected_deferral_event_id" in self.model_fields_set and (
            self.expected_deferral_event_id is None or self.expected_transition is None or not self.stage
            or self.stage == self.expected_transition.stage
            or self.model_fields_set - {"stage", "expected_transition", "expected_deferral_event_id"}
        ):
            raise ValueError("Возобновление сделки требует исходного события отложения и прежнего этапа")
        if "next_step_if_empty" in self.model_fields_set and self.next_step_if_empty is None:
            raise ValueError("next_step_if_empty must be an object when supplied")
        if "next_step_if_empty" in self.model_fields_set and self.expected_transition is None:
            raise ValueError("next_step_if_empty requires expected_transition")
        if "next_step_if_empty" in self.model_fields_set and {"next_step", "next_step_at"} & self.model_fields_set:
            raise ValueError("next_step_if_empty conflicts with explicit next_step fields")
        if "use_meeting_for_next_step" in self.model_fields_set and (
            self.use_meeting_for_next_step is not True or self.expected_transition is None
            or self.model_fields_set - {"use_meeting_for_next_step", "expected_transition"}
        ):
            raise ValueError("use_meeting_for_next_step requires only a current transition snapshot")
        if self.next_step_at is not None and (self.expected_transition is not None or self.expected_edit_token is not None):
            if self.expected_transition is not None and (
                self.next_step_at.tzinfo is None or self.next_step_at.utcoffset() is None
            ):
                raise ValueError("strict next_step_at must include a timezone")
            self.next_step_at = _transition_naive_utc(self.next_step_at)
        return self


class DealRead(BaseModel):
    """Представление сделки в ответах API."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    number: str
    title: str
    counterparty: str
    counterparty_id: int | None = None
    branch_id: int | None = None
    crm_client_id: int | None = None
    crm_contact_id: int | None = None
    amount: float
    catalog_price_currency: str | None = None
    priority: str
    stage: str
    owner: str
    owner_id: int | None = None
    next_step: str | None = None
    next_step_at: datetime.datetime | None = None
    deal_date: str | None = None
    closed_date: str | None = None
    focus: bool
    starred: bool
    probability: int | None = None
    expected_close_date: str | None = None
    created_at: datetime.datetime | None = None
    stage_changed_at: datetime.datetime | None = None
    lost_reason_code: str | None = None
    lost_comment: str | None = None
    funnel: str = "new_clients"
    # Крайняя дата отгрузки + штрафные санкции за опоздание.
    ship_deadline: str | None = None
    penalty_rate_pct: float | None = None
    penalty_cap_pct: float | None = None
    penalty_terms: str | None = None
    # Живой бейдж «под приход» (П6 UI ТЗ) — читается из OutboxEvent, не из колонки.
    supply_arrived_at: datetime.datetime | None = None
    supply_arrived_sku: str | None = None


class DealEditResult(DealRead):
    """Saved deal fields plus the exact next editor token."""

    edit_token: str
    custom_update: CustomCardUpdate | None = None
    stage_event_id: int | None = None
    meeting_step_task_id: int | None = None


class DealCatalogPriceCurrencyOption(BaseModel):
    """Selectable price currency; title follows ref_currency.String(64) literally."""

    model_config = ConfigDict(extra="forbid")

    code: StrictStr = Field(pattern=r"^[A-Z]{3}$", min_length=3, max_length=3)
    title: StrictStr = Field(max_length=64)


class DealCatalogPriceContextOut(BaseModel):
    """Current selection preference; no invoice currency or money conversion."""

    deal_id: int
    organization_id: int
    installation_revision: int
    catalog_price_currency: str | None
    organization_default_currency: str | None
    organization_default_revision: int
    currency: str | None
    currency_source: Literal["deal", "organization", "none"]
    currency_active: bool | None
    # Reference codes outside the existing price setter's [A-Z]{3} domain are excluded.
    available_currencies: list[DealCatalogPriceCurrencyOption]
    as_of: datetime.date
    edit_token: str


class DealCatalogPriceIdentityV2(BaseModel):
    """Known bindings from the same locked deal as the catalog context."""

    model_config = ConfigDict(extra="forbid")

    id: StrictInt = Field(gt=0, le=2147483647)
    crm_client_id: StrictInt | None = Field(gt=0, le=2147483647)
    crm_contact_id: StrictInt | None = Field(gt=0, le=2147483647)
    counterparty_id: StrictInt | None = Field(gt=0, le=2147483647)
    branch_id: StrictInt | None = Field(gt=0, le=2147483647)
    owner_id: StrictInt | None = Field(gt=0, le=2147483647)


class DealCatalogPriceContextV2Out(DealCatalogPriceContextOut):
    """Opt-in current persisted identity; v1 remains an unchanged wire format."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[2] = 2
    current_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$")
    deal_identity: DealCatalogPriceIdentityV2


class DealCatalogPriceCurrencyPatchV2(BaseModel):
    """A single CAS command; absent currency is never an implicit clear."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=2, le=2)
    expected_principal: StrictStr
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    expected_organization_default_revision: StrictInt = Field(ge=0, le=2147483647)
    expected_deal_identity: DealCatalogPriceIdentityV2
    expected_edit_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$", min_length=64, max_length=64)
    catalog_price_currency: StrictStr | None

    @field_validator("expected_principal")
    @classmethod
    def exact_principal(cls, value: str) -> str:
        if (re.fullmatch(r"app_user:[1-9][0-9]{0,9}", value, flags=re.ASCII) is None
                or int(value.removeprefix("app_user:")) > 2147483647):
            raise ValueError("expected_principal must be an exact persisted app_user identity")
        return value

    @field_validator("catalog_price_currency")
    @classmethod
    def exact_currency(cls, value: str | None) -> str | None:
        if value is not None and re.fullmatch(r"[A-Z]{3}", value, flags=re.ASCII) is None:
            raise ValueError("catalog_price_currency must be null or three uppercase ASCII letters")
        return value


class DealCatalogPriceCurrencyPatchV2Out(BaseModel):
    """Response to this PATCH, not a durable operation receipt or an ABA revision."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[2] = 2
    deal_id: StrictInt = Field(gt=0, le=2147483647)
    current_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$")
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    organization_default_revision: StrictInt = Field(ge=0, le=2147483647)
    deal_identity: DealCatalogPriceIdentityV2
    expected_edit_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$", min_length=64, max_length=64)
    catalog_price_currency: StrictStr | None
    edit_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$", min_length=64, max_length=64)


StageKind = Literal["normal", "won", "cond_lost", "lost"]


class StagePresentation(BaseModel):
    id: str
    title: str
    color: str
    kind: StageKind
    probability: int | None = None


class BoardInvoiceAmount(BaseModel):
    id: int
    number: str
    currency: Literal["BYN", "USD", "EUR"]
    amount: str


class BoardDeferredContact(BaseModel):
    recorded: bool
    due_at: datetime.datetime | None


class BoardDealRead(DealRead):
    stage_entered_at: datetime.datetime | None = None
    invoice_amounts: list[BoardInvoiceAmount] = Field(default_factory=list)
    deferred_contact: BoardDeferredContact | None = Field(default=None, exclude_if=lambda value: value is None)


class StageBoard(StagePresentation):
    """Колонка канбана: стадия + её сделки и агрегаты."""

    description: str = ""
    display_order: int | None = None
    count: int
    sum: float
    weighted: float = 0.0  # SALES-44: Σ(amount × вероятность) по колонке
    deals: list[BoardDealRead]


class BoardOrganizationScope(BaseModel):
    organization_id: int
    installation_revision: int


class BoardOut(BaseModel):
    """Вся доска сделок."""

    stages: list[StageBoard]
    invoice_amounts_available: bool | None = None
    organization_columns_version: int | None = None
    organization_scope: BoardOrganizationScope | None = None
    direct_creation_available: bool | None = None


class KpiOut(BaseModel):
    """Показатель «План на сегодня»: факт vs план."""

    key: str
    title: str
    target: float
    actual: float
    percent: int
    unit: str
    icon: str
    tone: str


class DealItemCatalogPriceOut(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    version_id: int = Field(gt=0, le=2147483647, strict=True)
    content_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    revision: int = Field(gt=0, le=2147483647, strict=True)
    organization_id: int = Field(gt=0, le=2147483647, strict=True)
    sku_id: int = Field(gt=0, le=2147483647, strict=True)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    effective_from: datetime.date
    selected_on: datetime.date
    state: Literal["active"]
    gross_unit: str
    vat_rate: str
    vat_basis: str = Field(min_length=1, max_length=200)
    source_evidence: str = Field(min_length=1, max_length=1000)
    algorithm: Literal["gross_net_first_half_up_v1"]
    net: str
    tax: str
    total: str

    @field_validator("gross_unit", "vat_rate", "net", "tax", "total", mode="before")
    @classmethod
    def exact_money(cls, value):
        if (not isinstance(value, str) or re.fullmatch(r"(?:0|[1-9][0-9]*)\.[0-9]{2}", value, re.ASCII) is None
                or len(value) > 15 or Decimal(value) >= Decimal("1000000000000")):
            raise ValueError("Catalog money must be a finite canonical two-place string")
        return value

    @field_validator("vat_basis", "source_evidence")
    @classmethod
    def canonical_basis(cls, value):
        if not value or value != value.strip():
            raise ValueError("Catalog basis must be a nonempty canonical string")
        return value

    @field_validator("effective_from", "selected_on", mode="before")
    @classmethod
    def exact_date(cls, value):
        if type(value) is datetime.date:
            return value
        if not isinstance(value, str) or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
            raise ValueError("Catalog dates must be exact ISO dates")
        return datetime.date.fromisoformat(value)

    @model_validator(mode="after")
    def coherent_catalog_facts(self):
        if self.effective_from > self.selected_on:
            raise ValueError("Catalog selection predates its effective price")
        calculate_gross_line(quantity="1.00", gross_unit=self.gross_unit, vat_rate=self.vat_rate)
        return self


def _validate_catalog_item_facts(item):
    price = item.catalog_price
    if price is not None:
        quantity = Decimal(str(item.qty))
        if (price.sku_id != item.sku_id or item.unit_price is not None or not quantity.is_finite()
                or quantity <= 0 or quantity >= Decimal("1000000000000")
                or quantity != quantity.quantize(Decimal("0.01"))):
            raise ValueError("Saved catalog projection does not match its item")
        gross = calculate_gross_line(quantity=format(quantity, ".2f"), gross_unit=price.gross_unit, vat_rate=price.vat_rate)
        if (price.algorithm, price.net, price.tax, price.total) != (gross.algorithm, gross.net_line, gross.tax_line, gross.gross_line):
            raise ValueError("Saved catalog projection arithmetic differs from its item quantity")
    origin = item.origin_selection
    if origin is not None:
        try:
            quantity = Decimal(str(item.qty))
            exact_quantity = (
                quantity.is_finite() and Decimal("0") < quantity < Decimal("1000000000000")
                and quantity == quantity.quantize(Decimal(".01"))
            )
        except (InvalidOperation, TypeError, ValueError):
            exact_quantity = False
            quantity = Decimal("0")
        snapshot = origin.snapshot
        if (not exact_quantity or snapshot.sku_id != item.sku_id or snapshot.sku_code != item.code
                or (origin.state == "selected" and snapshot.qty != format(quantity, ".2f"))):
            raise ValueError("Saved origin selection does not match its historical item facts")
    return item


class DealItemOut(BaseModel):
    """Позиция номенклатуры сделки (с данными связанного SKU и ценами клиенту)."""

    id: int = 0
    sku_id: int
    code: str
    title: str
    unit: str
    qty: float
    unit_price: float | None = None  # подтверждённая цена этой строки, без НДС
    last_price: float | None = None  # последняя цена клиенту (Price Engine)
    min_price: float | None = None  # минимальная цена клиенту
    catalog_price: DealItemCatalogPriceOut | None = None
    origin_selection: DealItemOriginSelectionOut | None = None

    @model_validator(mode="after")
    def coherent_catalog_item(self):
        return _validate_catalog_item_facts(self)

    @model_serializer(mode="wrap")
    def omit_unselected_catalog_price(self, handler):
        value = handler(self)
        if self.catalog_price is None:
            value.pop("catalog_price", None)
        if self.origin_selection is None:
            value.pop("origin_selection", None)
        return value

    @computed_field
    @property
    def edit_token(self) -> str:
        return deal_item_edit_token(
            self.id, self.sku_id, self.qty, self.unit_price,
            catalog_price_version_id=self.catalog_price.version_id if self.catalog_price else None,
            catalog_price_selected_on=self.catalog_price.selected_on if self.catalog_price else None,
            origin_selection_digest=(self.origin_selection.selection_digest
                                     if self.origin_selection else None),
            origin_selection_state=self.origin_selection.state if self.origin_selection else None,
        )


class DealItemHistoricalOriginal(BaseModel):
    """Stored public item fields; deliberately no current-edit token."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    id: int
    sku_id: int
    code: str
    title: str
    unit: str
    qty: float
    unit_price: float | None = None
    last_price: float | None = None
    min_price: float | None = None
    catalog_price: DealItemCatalogPriceOut | None = None
    origin_selection: DealItemOriginSelectionOut | None = None

    @model_validator(mode="before")
    @classmethod
    def present_catalog_price_is_object(cls, value):
        if isinstance(value, dict) and "catalog_price" in value and not isinstance(value["catalog_price"], dict):
            raise ValueError("Saved catalog price must be an object when present")
        if isinstance(value, dict) and "origin_selection" in value and not isinstance(value["origin_selection"], dict):
            raise ValueError("Saved origin selection must be an object when present")
        return value

    @model_validator(mode="after")
    def coherent_catalog_item(self):
        return _validate_catalog_item_facts(self)

    @model_serializer(mode="wrap")
    def omit_unselected_catalog_price(self, handler):
        value = handler(self)
        if self.catalog_price is None:
            value.pop("catalog_price", None)
        if self.origin_selection is None:
            value.pop("origin_selection", None)
        return value


class DealItemRequestReceiptOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    deal_id: int
    request_key: UUID
    status: Literal["recorded"]
    result_kind: Literal["historical_original"]
    original_result: DealItemHistoricalOriginal


def deal_item_edit_token(item_id: int, sku_id: int, qty: Decimal | float,
                         unit_price: Decimal | float | None, *,
                         catalog_price_version_id: int | None = None,
                         catalog_price_selected_on: datetime.date | None = None,
                         origin_selection_digest: str | None = None,
                         origin_selection_state: Literal["selected", "stale_quantity"] | None = None) -> str:
    if (catalog_price_version_id is None) != (catalog_price_selected_on is None):
        raise ValueError("Catalog edit token requires both version ID and selected date")
    if (origin_selection_digest is None) != (origin_selection_state is None):
        raise ValueError("Origin edit token requires digest and state together")
    payload = {"version": 1, "item_id": item_id, "sku_id": sku_id,
               "qty": format(Decimal(str(qty)), ".2f"),
               "unit_price": (format(Decimal(str(unit_price)), ".2f")
                              if unit_price is not None else None)}
    if catalog_price_version_id is not None and catalog_price_selected_on is not None:
        payload.update({"version": 2, "catalog_price_version_id": catalog_price_version_id,
                        "catalog_price_selected_on": catalog_price_selected_on.isoformat()})
    if origin_selection_digest is not None and origin_selection_state is not None:
        payload.update({"version": 3, "origin_selection_digest": origin_selection_digest,
                        "origin_selection_state": origin_selection_state})
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


class DealItemCatalogContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)


class DealItemCatalogSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version_id: StrictInt = Field(gt=0, le=2147483647)
    content_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    selected_on: datetime.date
    currency: str = Field(pattern=r"^[A-Z]{3}$")

    @field_validator("selected_on", mode="before")
    @classmethod
    def exact_selected_date(cls, value):
        if not isinstance(value, str) or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
            raise ValueError("selected_on must be an exact ISO YYYY-MM-DD string")
        return datetime.date.fromisoformat(value)


class DealItemCatalogReselect(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    catalog_context: DealItemCatalogContext
    catalog_price_selection: DealItemCatalogSelection
    request_key: UUID
    expected_edit_token: str = Field(pattern=r"^[0-9a-f]{64}$")


class DealItemOriginMetadataRow(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_movement_id: StrictInt = Field(gt=0, le=2147483647)
    receipt_line_id: StrictInt = Field(gt=0, le=2147483647)
    receipt_id: StrictInt = Field(gt=0, le=2147483647)
    receipt_number: StrictStr = Field(min_length=1, max_length=128)
    batch_ref: StrictStr | None = Field(default=None, max_length=64)
    qc_decided_at: StrictStr | None = Field(default=None, max_length=64)


def deal_item_origin_selection_digest(snapshot: dict) -> str:
    raw = json.dumps(snapshot, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class DealItemOriginWarehouseIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    warehouse_id: StrictInt = Field(gt=0, le=2147483647)
    warehouse: StrictStr = Field(min_length=1, max_length=128)
    warehouse_title: StrictStr = Field(min_length=1, max_length=255)
    qty: StrictStr
    origin_choices_digest: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    origin_slices: list[OriginSliceIn] = Field(min_length=1, max_length=100)

    @field_validator("warehouse", "warehouse_title")
    @classmethod
    def exact_nonempty_text(cls, value):
        if not value or value != value.strip():
            raise ValueError("Warehouse identity must be canonical text")
        return value

    @field_validator("qty")
    @classmethod
    def exact_quantity(cls, value):
        if re.fullmatch(r"(?:0|[1-9][0-9]*)\.[0-9]{2}", value, flags=re.ASCII) is None:
            raise ValueError("Origin selection quantity must be canonical two-place text")
        quantity = Decimal(value)
        if not quantity.is_finite() or quantity <= 0 or quantity >= Decimal("1000000000000"):
            raise ValueError("Origin selection quantity is outside its supported range")
        return value

    @model_validator(mode="after")
    def unique_pairs_and_exact_total(self):
        movement_ids = [row.source_movement_id for row in self.origin_slices]
        receipt_line_ids = [row.receipt_line_id for row in self.origin_slices]
        if len(set(movement_ids)) != len(movement_ids) or len(set(receipt_line_ids)) != len(receipt_line_ids):
            raise ValueError("Origin source pairs must be unique")
        total = sum((Decimal(row.qty) for row in self.origin_slices), Decimal("0.00"))
        if total != Decimal(self.qty):
            raise ValueError("Origin source quantities must equal the warehouse allocation quantity")
        self.origin_slices.sort(key=lambda row: row.source_movement_id)
        return self


class DealItemOriginSelectionIn(BaseModel):
    """Client-supplied explicit warehouse groups; no receipt metadata is accepted."""

    model_config = ConfigDict(extra="forbid")

    warehouses: list[DealItemOriginWarehouseIn] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def unique_warehouses_and_sources(self):
        ids = [row.warehouse_id for row in self.warehouses]
        names = [row.warehouse for row in self.warehouses]
        movement_ids = [part.source_movement_id for row in self.warehouses for part in row.origin_slices]
        line_ids = [part.receipt_line_id for row in self.warehouses for part in row.origin_slices]
        if (len(set(ids)) != len(ids) or len(set(names)) != len(names)
                or len(movement_ids) > 100
                or len(set(movement_ids)) != len(movement_ids) or len(set(line_ids)) != len(line_ids)):
            raise ValueError("Warehouse allocations and source pairs must be unique")
        self.warehouses.sort(key=lambda row: (row.warehouse, row.warehouse_id))
        return self


class DealItemOriginWarehouseSnapshot(DealItemOriginWarehouseIn):
    metadata_rows: list[DealItemOriginMetadataRow] = Field(min_length=1, max_length=100)

    @model_validator(mode="after")
    def matching_metadata(self):
        pairs = [(row.source_movement_id, row.receipt_line_id) for row in self.origin_slices]
        metadata_pairs = [(row.source_movement_id, row.receipt_line_id) for row in self.metadata_rows]
        if len(set(metadata_pairs)) != len(metadata_pairs) or set(pairs) != set(metadata_pairs):
            raise ValueError("Saved source pairs and receipt metadata do not match")
        self.metadata_rows.sort(key=lambda row: row.source_movement_id)
        return self


class DealItemOriginSelectionSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    sku_id: StrictInt = Field(gt=0, le=2147483647)
    sku_code: StrictStr = Field(min_length=1, max_length=64)
    qty: StrictStr
    warehouses: list[DealItemOriginWarehouseSnapshot] = Field(min_length=1, max_length=100)

    @field_validator("qty")
    @classmethod
    def exact_quantity(cls, value):
        if re.fullmatch(r"(?:0|[1-9][0-9]*)\.[0-9]{2}", value, flags=re.ASCII) is None:
            raise ValueError("Saved origin quantity must be canonical two-place text")
        quantity = Decimal(value)
        if not quantity.is_finite() or quantity <= 0 or quantity >= Decimal("1000000000000"):
            raise ValueError("Saved origin quantity is outside its supported range")
        return value

    @model_validator(mode="after")
    def matching_metadata_and_exact_total(self):
        warehouse_ids = [row.warehouse_id for row in self.warehouses]
        warehouse_names = [row.warehouse for row in self.warehouses]
        movement_ids = [part.source_movement_id for row in self.warehouses for part in row.origin_slices]
        receipt_line_ids = [part.receipt_line_id for row in self.warehouses for part in row.origin_slices]
        if (len(set(warehouse_ids)) != len(warehouse_ids)
                or len(set(warehouse_names)) != len(warehouse_names)
                or len(movement_ids) > 100
                or len(set(movement_ids)) != len(movement_ids)
                or len(set(receipt_line_ids)) != len(receipt_line_ids)):
            raise ValueError("Saved warehouse allocations and source pairs must be unique")
        total = sum((Decimal(row.qty) for row in self.warehouses), Decimal("0.00"))
        if total != Decimal(self.qty):
            raise ValueError("Saved warehouse quantities must equal the line quantity")
        self.warehouses.sort(key=lambda row: (row.warehouse, row.warehouse_id))
        return self


class DealItemOriginSelectionOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    snapshot: DealItemOriginSelectionSnapshot
    selection_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    state: Literal["selected", "stale_quantity"]

    @model_validator(mode="after")
    def snapshot_digest_is_exact(self):
        if deal_item_origin_selection_digest(self.snapshot.model_dump(mode="json")) != self.selection_digest:
            raise ValueError("Saved origin selection digest requires reconciliation")
        return self


class DealItemOriginReselect(BaseModel):
    model_config = ConfigDict(extra="forbid")

    catalog_context: DealItemCatalogContext
    origin_selection: DealItemOriginSelectionIn | None
    request_key: UUID
    expected_edit_token: str = Field(pattern=r"^[0-9a-f]{64}$")


class RepeatDealIdentity(BaseModel):
    """Explicit bindings: missing differs from a known unbound (null) value."""

    model_config = ConfigDict(extra="forbid")

    id: StrictInt = Field(gt=0, le=2147483647)
    crm_client_id: StrictInt | None = Field(gt=0, le=2147483647)
    crm_contact_id: StrictInt | None = Field(gt=0, le=2147483647)
    counterparty_id: StrictInt | None = Field(gt=0, le=2147483647)
    branch_id: StrictInt | None = Field(gt=0, le=2147483647)
    owner_id: StrictInt | None = Field(gt=0, le=2147483647)


class RepeatSourceItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictInt = Field(gt=0, le=2147483647)
    deal_id: StrictInt = Field(gt=0, le=2147483647)
    sku_id: StrictInt = Field(gt=0, le=2147483647)
    code: StrictStr = Field(min_length=1)
    unit: StrictStr = Field(min_length=1)
    qty: StrictStr

    @field_validator("qty")
    @classmethod
    def exact_historical_quantity(cls, value: str) -> str:
        if (re.fullmatch(r"(?:0|[1-9][0-9]{0,11})\.[0-9]{2}", value, flags=re.ASCII) is None
                or Decimal(value) <= 0):
            raise ValueError("Historical repeat quantity must be positive canonical two-place text")
        return value


class DealItemRepeatContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=1, le=1)
    target: RepeatDealIdentity
    source: RepeatDealIdentity
    source_item: RepeatSourceItem


class RepeatCatalogContextOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(default=1, ge=1, le=1)
    catalog_context: DealItemCatalogContext
    target: RepeatDealIdentity
    source: RepeatDealIdentity | None
    items: list[RepeatSourceItem]
    empty: StrictBool


class DealItemRepeatRequestReceiptOut(DealItemRequestReceiptOut):
    version: StrictInt = Field(default=1, ge=1, le=1)
    request_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


class DealItemCreate(BaseModel):
    """Добавить позицию номенклатуры в сделку."""

    sku_id: int = Field(gt=0, strict=True)
    qty: Decimal = Field(default=Decimal("1.00"), gt=0, max_digits=14, decimal_places=2, allow_inf_nan=False)
    request_key: UUID | None = None
    unit_price: Decimal | None = Field(default=None, ge=0, max_digits=14, decimal_places=2)
    catalog_context: DealItemCatalogContext | None = None
    catalog_price_selection: DealItemCatalogSelection | None = None
    origin_selection: DealItemOriginSelectionIn | None = None
    repeat_context: DealItemRepeatContext | None = None

    @model_validator(mode="after")
    def catalog_context_requires_key(self) -> DealItemCreate:
        if "repeat_context" in self.model_fields_set:
            if self.repeat_context is None:
                raise ValueError("repeat_context must be a complete object when supplied")
            if self.request_key is None or self.catalog_context is None:
                raise ValueError("repeat_context requires catalog_context and UUID request_key")
            if self.catalog_price_selection is None:
                raise ValueError("repeat_context requires an explicit catalog_price_selection")
        if "catalog_context" in self.model_fields_set:
            if self.catalog_context is None:
                raise ValueError("catalog_context must be a complete object when supplied")
            if self.request_key is None:
                raise ValueError("catalog_context requires a UUID request_key")
        if "catalog_price_selection" in self.model_fields_set:
            if self.catalog_price_selection is None:
                raise ValueError("catalog_price_selection cannot be null when supplied")
            if self.catalog_context is None or self.request_key is None:
                raise ValueError("catalog_price_selection requires catalog_context and UUID request_key")
            if self.unit_price is not None:
                raise ValueError("Catalog gross selection cannot include a NET unit_price")
        if "origin_selection" in self.model_fields_set and self.origin_selection is None:
            raise ValueError("origin_selection cannot be null when supplied")
        if self.origin_selection is not None:
            if self.catalog_context is None or self.request_key is None:
                raise ValueError("origin_selection requires catalog_context and UUID request_key")
            selected_qty = sum(
                (Decimal(row.qty) for row in self.origin_selection.warehouses), Decimal("0.00")
            )
            if selected_qty != self.qty:
                raise ValueError("origin_selection warehouse quantities must equal item qty")
        return self


class SavedCallItemContext(BaseModel):
    """A new item intent; historical creation is proof, not current CRM bindings."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=1, le=1)
    call_id: StrictInt = Field(gt=0, le=2147483647)
    call_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    creation_request_key: StrictStr
    creation_request_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    expected_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$")
    target: RepeatDealIdentity

    @field_validator("creation_request_key")
    @classmethod
    def exact_creation_uuid(cls, value):
        if str(UUID(value)) != value:
            raise ValueError("creation_request_key must be a canonical UUID")
        return value


class SavedCallDealItemCreate(BaseModel):
    """Only the dedicated route accepts this protocol; never a legacy ADD fallback."""

    model_config = ConfigDict(extra="forbid")

    sku_id: StrictInt = Field(gt=0, le=2147483647)
    qty: Decimal = Field(gt=0, max_digits=14, decimal_places=2, allow_inf_nan=False)
    request_key: UUID
    catalog_context: DealItemCatalogContext
    catalog_price_selection: DealItemCatalogSelection
    origin_selection: DealItemOriginSelectionIn
    saved_call_context: SavedCallItemContext

    @field_validator("request_key", mode="before")
    @classmethod
    def exact_item_uuid(cls, value):
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID string")
        return value

    @model_validator(mode="after")
    def selected_quantity(self):
        if sum((Decimal(row.qty) for row in self.origin_selection.warehouses), Decimal("0.00")) != self.qty:
            raise ValueError("origin_selection warehouse quantities must equal item qty")
        return self

    @property
    def unit_price(self):
        return None

    @property
    def repeat_context(self):
        return None


class SavedCallItemRequestReceiptOut(DealItemRequestReceiptOut):
    version: StrictInt = Field(default=1, ge=1, le=1)
    request_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


class DealItemCatalogContextV2(DealItemCatalogContext):
    """Only the separate v2 ADD route accepts this persisted-principal contract."""

    version: StrictInt = Field(ge=2, le=2)
    expected_principal: StrictStr

    @field_validator("expected_principal")
    @classmethod
    def exact_principal(cls, value: str) -> str:
        if (re.fullmatch(r"app_user:[1-9][0-9]{0,9}", value, flags=re.ASCII) is None
                or int(value.removeprefix("app_user:")) > 2147483647):
            raise ValueError("expected_principal must be an exact persisted app_user identity")
        return value


class CatalogDealItemCreateV2(BaseModel):
    """Catalog price is mandatory; this protocol has no manual NET fallback."""

    model_config = ConfigDict(extra="forbid")

    sku_id: StrictInt = Field(gt=0, le=2147483647)
    qty: Decimal = Field(gt=0, max_digits=14, decimal_places=2, allow_inf_nan=False)
    request_key: UUID
    catalog_context: DealItemCatalogContextV2
    catalog_price_selection: DealItemCatalogSelection
    origin_selection: DealItemOriginSelectionIn | None = None
    repeat_context: DealItemRepeatContext | None = None

    @field_validator("request_key", mode="before")
    @classmethod
    def canonical_request_key(cls, value):
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID string")
        return value

    @model_validator(mode="after")
    def complete_optional_contexts(self):
        for name in ("origin_selection", "repeat_context"):
            if name in self.model_fields_set and getattr(self, name) is None:
                raise ValueError(f"{name} cannot be null when supplied")
        if (self.origin_selection is not None
                and sum((Decimal(row.qty) for row in self.origin_selection.warehouses),
                        Decimal("0.00")) != self.qty):
            raise ValueError("origin_selection quantities must equal item qty")
        return self


class DealItemUpdate(BaseModel):
    """Изменить количество или явно подтвердить/снять цену строки."""

    qty: Decimal | None = Field(default=None, gt=0, max_digits=14, decimal_places=2, allow_inf_nan=False)
    unit_price: Decimal | None = Field(default=None, ge=0, max_digits=14, decimal_places=2)
    expected_edit_token: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def quantity_if_supplied(self) -> DealItemUpdate:
        if "qty" in self.model_fields_set and self.qty is None:
            raise ValueError("qty must be a positive number")
        return self


class SkuCategoryPathNode(BaseModel):
    id: int
    name: str


class SkuOut(BaseModel):
    """Позиция справочника номенклатуры (для подбора в сделку)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    code: str
    title: str
    unit: str
    category_id: int | None = None
    category_name: str | None = None
    category_path: list[SkuCategoryPathNode] = Field(default_factory=list)
    voltage_v: float | None = None
    capacity_ah: float | None = None


class ContactOut(BaseModel):
    """Контактное лицо контрагента (sales-13)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    full_name: str
    phone: str | None = None
    email: str | None = None
    is_primary: bool


class CrmContactOut(ContactOut):
    crm_client_id: int


class DealCrmContactOut(CrmContactOut):
    deal_position: int
    deal_is_primary: bool


class ContactCreate(BaseModel):
    """Добавить контакт контрагенту сделки."""

    full_name: str
    phone: str | None = None
    email: str | None = None
    is_primary: bool = False
    request_key: str | None = Field(default=None, min_length=8, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


class ChatOut(BaseModel):
    """Диалог по сделке для панели «Чаты и дела» (последнее сообщение)."""

    deal_id: int
    number: str
    company: str
    last_text: str
    message_id: int
    channel: str
    direction: str
    unread: int = 0  # SALES-49: непрочитанных входящих по диалогу
    # Цикл 17: с какого момента клиент ждёт ответа (created_at самого старого
    # непрочитанного входящего); None — непрочитанных нет.
    waiting_since: datetime.datetime | None = None
    created_at: datetime.datetime | None = None


class PriceQuoteCreate(BaseModel):
    """Зафиксировать котировку цены SKU клиенту (Price Engine)."""

    sku_code: str = Field(min_length=1, max_length=64)
    counterparty: str = Field(default="", max_length=255)
    price: Decimal = Field(gt=0, max_digits=14, decimal_places=2, allow_inf_nan=False)
    request_key: UUID | None = None


class MessageHistoryOut(BaseModel):
    messages: list[MessageOut]
    book: str


class PriceInfo(BaseModel):
    """Сводка цен по SKU (история → последняя/минимальная цена клиенту)."""

    sku_code: str
    last_price: float | None = None
    min_price: float | None = None
    count: int = 0


class ContractInvoiceSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")

    document_id: int = Field(strict=True, gt=0, le=2147483647)
    version: int = Field(strict=True, gt=0, le=2147483647)


class ContractInvoiceLine(BaseModel):
    name: str
    unit: str
    quantity: Decimal


class ContractInvoiceOption(ContractInvoiceSelection):
    number: str
    currency: Literal["BYN", "USD", "EUR"]
    invoice_amount: Decimal
    contract_amount: Decimal
    scope: Literal["invoice", "deal"]
    amount_basis: Literal["issued_invoice_total", "agreed_unpriced_specification"]
    review_token: str
    lines: list[ContractInvoiceLine]


class ContractInvoiceOptions(BaseModel):
    requires_selection: bool
    options: list[ContractInvoiceOption]
    empty_review_token: str | None = None


def _contract_calendar_date(value):
    if type(value) is datetime.date or isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return value
    raise ValueError("Укажите календарную дату договора в формате ГГГГ-ММ-ДД")


ContractDate = Annotated[datetime.date, BeforeValidator(_contract_calendar_date)]


class DocumentCreate(BaseModel):
    """Запрос на формирование документа сделки (счёт/договор/заказ)."""

    kind: Literal["contract", "order"]
    reserve_mode: Literal["stock", "on_order"] = "stock"
    request_key: str | None = Field(default=None, min_length=8, max_length=64)
    requested_by: str = ""  # инициатор (для согласования договора)
    contract_invoice: ContractInvoiceSelection | None = None
    expected_invoice_review: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    contract_date: ContractDate | None = None

    @model_validator(mode="after")
    def invoice_reserve_mode(self):
        if self.reserve_mode == "on_order" and self.kind != "invoice":
            raise ValueError("Режим «под заказ» доступен только для счёта")
        if self.contract_invoice is not None and self.kind != "contract":
            raise ValueError("Счёт как основание выбирается только для договора")
        if self.expected_invoice_review is not None and self.kind != "contract":
            raise ValueError("Подтверждение основания доступно только для договора")
        if self.contract_date is not None and self.kind != "contract":
            raise ValueError("Дата договора доступна только для договора")
        return self


class InvoicePrice(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    item_id: int = Field(gt=0, strict=True)
    unit_price_net: str
    vat_rate: str

    @field_validator("unit_price_net", "vat_rate")
    @classmethod
    def exact_money(cls, value, info):
        if not re.fullmatch(r"\d{1,12}(?:\.\d{1,2})?", value):
            raise ValueError("Use an exact nonnegative decimal string with at most two decimal places")
        number = Decimal(value)
        if info.field_name == "vat_rate" and number > 100:
            raise ValueError("VAT rate must be between 0 and 100; applicability requires explicit review")
        return format(number, ".2f")


class InvoiceCatalogPrice(BaseModel):
    """A client reference to one already-published catalog gross price snapshot."""
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    item_id: int = Field(gt=0, strict=True)
    catalog_price_version_id: int = Field(gt=0, strict=True)
    catalog_price_digest: str = Field(pattern=r"^[0-9a-f]{64}$")


class InvoiceServiceLine(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    service_id: int = Field(gt=0, le=2_147_483_647, strict=True)
    quantity: str = Field(pattern=r"^(?:0|[1-9][0-9]{0,11})\.[0-9]{2}$")
    price_id: int = Field(gt=0, le=2_147_483_647, strict=True)
    price_digest: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("quantity")
    @classmethod
    def positive_quantity(cls, value):
        if value == "0.00":
            raise ValueError("Количество услуги должно быть больше нуля")
        return value


class FixedInvoicePaymentTerm(BaseModel):
    """Single agreed calendar deadline for the entire invoice."""
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    due_on: datetime.date
    basis: StrictStr = Field(min_length=1, max_length=200)

    @field_validator("due_on", mode="before")
    @classmethod
    def calendar_date(cls, value):
        if type(value) is datetime.date or isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return value
        raise ValueError("Укажите календарную дату оплаты")

    def payment_text(self) -> str:
        return f"Полная оплата не позднее {self.due_on:%d.%m.%Y}. Основание — {self.basis}."


class InvoicePreviewInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    reserve_mode: Literal["stock", "on_order", "service"] = "stock"
    additional: StrictBool = Field(default=False, exclude_if=lambda value: not value)
    organization_id: int = Field(gt=0, strict=True)
    currency: str = Field(pattern=r"^[A-Z]{3}$")
    document_date: datetime.date
    valid_until: datetime.date
    fixed_payment_term: FixedInvoicePaymentTerm | None = Field(default=None, exclude_if=lambda value: value is None)
    document_id: int | None = Field(default=None, gt=0, strict=True)
    pricing: list[InvoicePrice | InvoiceCatalogPrice] = Field(max_length=1000)
    service_lines: list[InvoiceServiceLine] = Field(default_factory=list, max_length=1000, exclude_if=lambda value: not value)
    pricing_evidence: str = Field(min_length=1, max_length=1000)

    @model_validator(mode="after")
    def dated_unique_prices(self):
        if self.additional and self.document_id is not None:
            raise ValueError("An additional invoice cannot target an existing document")
        if self.valid_until < self.document_date:
            raise ValueError("valid_until must not precede document_date")
        if len({p.item_id for p in self.pricing}) != len(self.pricing):
            raise ValueError("Each item must have exactly one explicit price")
        if len(self.pricing) + len(self.service_lines) > 1000:
            raise ValueError("В счёте может быть не больше 1000 строк")
        if len({line.service_id for line in self.service_lines}) != len(self.service_lines):
            raise ValueError("Укажите каждую услугу один раз с общим количеством")
        if self.reserve_mode == "service":
            if self.pricing or not self.service_lines:
                raise ValueError("В счёте на услуги должны быть только услуги")
        elif not self.pricing:
            raise ValueError("Укажите цены товарных позиций")
        if self.service_lines and (self.reserve_mode == "on_order" or self.additional):
            raise ValueError("Подбор услуг доступен в основном счёте")
        return self


class InvoiceAllocation(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    line_no: int = Field(gt=0, strict=True)
    warehouse: str = Field(min_length=1, max_length=128)
    qty: str
    origin_slices: list[OriginSliceIn] | None = Field(default=None, exclude_if=lambda value: value is None)

    @field_validator("origin_slices", mode="before")
    @classmethod
    def explicit_origin_list(cls, value):
        if value is None:
            raise ValueError("Omit origin_slices for legacy allocations; strict allocations require a list")
        if not isinstance(value, list) or not value:
            raise ValueError("Origin slices must be a nonempty list")
        return value

    @field_validator("qty")
    @classmethod
    def exact_quantity(cls, value):
        if not re.fullmatch(r"\d{1,12}(?:\.\d{1,2})?", value) or Decimal(value) <= 0:
            raise ValueError("Allocation requires an exact positive decimal string")
        return format(Decimal(value), ".2f")


class InvoiceIssueInput(InvoicePreviewInput):
    # The target document is in the route, not a second client-selected identity.
    document_id: None = None
    request_key: str = Field(min_length=8, max_length=64)
    expected_document_version: int = Field(gt=0, strict=True)
    expected_basis_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    allocations: list[InvoiceAllocation] = Field(max_length=1000)
    evidence: str | None = Field(default=None, min_length=1, max_length=1000)
    journal_complete: bool | None = Field(default=None, strict=True)
    unreserved_confirmed: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def reservation_confirmation(self):
        if self.reserve_mode == "stock":
            if not self.allocations or not self.evidence or self.journal_complete is None or self.unreserved_confirmed:
                raise ValueError("Stock issue requires complete allocations and physical journal confirmation")
        elif self.allocations or self.evidence is not None or self.journal_complete is not None:
            raise ValueError("Для счёта без склада не передаются складские данные")
        elif self.reserve_mode == "on_order" and not self.unreserved_confirmed:
            raise ValueError("On-order issue requires explicit unreserved confirmation and no stock claims")
        elif self.reserve_mode == "service" and self.unreserved_confirmed:
            raise ValueError("Для счёта на услуги подтверждение склада не требуется")
        return self


class InvoiceCreate(InvoiceIssueInput):
    kind: Literal["invoice"]


class InvoiceIssuanceReconcileIn(BaseModel):
    """Exact source identity for a read-only lost-issuance-response lookup."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["create", "draft"]
    document_id: int | None = Field(default=None, gt=0, strict=True)
    command: InvoiceIssueInput

    @model_validator(mode="after")
    def source_document_identity(self):
        if (self.source == "create") != (self.document_id is None):
            raise ValueError("Create reconciliation has no document ID; draft reconciliation requires one")
        return self


class InvoiceOwnerContextV2(BaseModel):
    """Opt-in admission facts, never an implicit upgrade of a legacy command."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=2, le=2)
    expected_principal: StrictStr
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    expected_deal_identity: DealCatalogPriceIdentityV2

    @field_validator("expected_principal")
    @classmethod
    def exact_principal(cls, value: str) -> str:
        if (re.fullmatch(r"app_user:[1-9][0-9]{0,9}", value, flags=re.ASCII) is None
                or int(value.removeprefix("app_user:")) > 2147483647):
            raise ValueError("expected_principal must be an exact persisted app_user identity")
        return value


class InvoicePreviewV2In(BaseModel):
    model_config = ConfigDict(extra="forbid")

    context: InvoiceOwnerContextV2
    command: InvoicePreviewInput

    @model_validator(mode="after")
    def same_organization(self):
        if self.context.organization_id != self.command.organization_id:
            raise ValueError("Invoice command and owner context must use the same organization")
        return self


class InvoiceIssuanceV2In(BaseModel):
    """One frozen envelope is used for issuance and exact read-only reconciliation."""

    model_config = ConfigDict(extra="forbid")

    context: InvoiceOwnerContextV2
    source: Literal["create", "draft"]
    document_id: StrictInt | None = Field(gt=0, le=2147483647)
    command: InvoiceIssueInput

    @model_validator(mode="after")
    def same_source(self):
        if (self.source == "create") != (self.document_id is None):
            raise ValueError("Create requires null document_id; draft requires an exact document_id")
        if self.context.organization_id != self.command.organization_id:
            raise ValueError("Invoice command and owner context must use the same organization")
        return self


class InvoiceFollowUpV3In(BaseModel):
    """V3 freezes an exact offset-aware instant; legacy step DTOs stay unchanged."""

    model_config = ConfigDict(extra="forbid")

    text: StrictStr = Field(min_length=1, max_length=128)
    at: AwareDatetime

    @field_validator("text")
    @classmethod
    def require_nonblank_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Follow-up text must not be blank")
        return value

    @field_validator("at", mode="before")
    @classmethod
    def require_exact_aware_timestamp_string(cls, value):
        pattern = (
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})"
        )
        if not isinstance(value, str) or re.fullmatch(pattern, value, flags=re.ASCII) is None:
            raise ValueError("An offset-aware timestamp string with at most six fractional digits is required")
        return value

    @field_validator("at")
    @classmethod
    def normalize_new_due_to_utc(cls, value: datetime.datetime) -> datetime.datetime:
        try:
            return value.astimezone(datetime.timezone.utc)
        except (OverflowError, ValueError) as exc:
            raise ValueError("Follow-up due instant cannot be represented in UTC") from exc


class InvoiceIssuanceV3In(BaseModel):
    """One explicit invoice command with an optional atomic next-step follow-up."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=3, le=3)
    context: InvoiceOwnerContextV2
    source: Literal["create", "draft"]
    document_id: StrictInt | None = Field(gt=0, le=2147483647)
    command: InvoiceIssueInput
    follow_up: InvoiceFollowUpV3In | None = None

    @model_validator(mode="after")
    def exact_source_and_scope(self):
        if (self.source == "create") != (self.document_id is None):
            raise ValueError("Create requires null document_id; draft requires an exact document_id")
        if self.context.organization_id != self.command.organization_id:
            raise ValueError("Invoice command and owner context must use the same organization")
        return self


class OwnershipPreviewV2In(BaseModel):
    model_config = ConfigDict(extra="forbid")
    context: InvoiceOwnerContextV2


class OwnershipClaimV2In(BaseModel):
    """Fresh admission around the existing immutable ownership record; no new receipt."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    context: InvoiceOwnerContextV2
    expected_snapshot: dict
    evidence: StrictStr = Field(min_length=1, max_length=1000)


class ClientBindingPreviewV2In(BaseModel):
    model_config = ConfigDict(extra="forbid")

    context: InvoiceOwnerContextV2
    counterparty_id: StrictInt = Field(gt=0, le=2147483647)


class ClientBindingClaimV2In(OwnershipClaimV2In):
    counterparty_id: StrictInt = Field(gt=0, le=2147483647)


class DocumentRevision(BaseModel):
    reason: str = Field(min_length=3, max_length=500)
    request_key: str = Field(min_length=8, max_length=64)
    reserve_mode: Literal["stock", "on_order"] | None = None  # None inherits the original.
    contract_invoice: ContractInvoiceSelection | None = None
    contract_date: ContractDate | None = None

    @model_validator(mode="after")
    def substantive_reason(self):
        if len(self.reason.strip()) < 3:
            raise ValueError("Укажите причину новой версии")
        self.reason = self.reason.strip()
        return self


class DocumentDraftUpdate(BaseModel):
    expected_edit_token: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    payment_terms: str | None = Field(default=None, max_length=255)
    delivery_terms: str | None = Field(default=None, max_length=255)
    contract_invoice: ContractInvoiceSelection | None = None
    contract_date: ContractDate | None = None


class PackagePrepare(BaseModel):
    invoice_id: int | None = None
    contract_id: int | None = None


class DocumentDecision(BaseModel):
    """Решение по документу, требующему согласования (договор): провести/отклонить."""

    approved: bool
    by: str = ""


class DocumentOut(BaseModel):
    """Документ сделки: локальное состояние и внешняя ссылка 1С, если она подтверждённо получена."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    kind: str
    number: str
    status: str
    onec_ref: str | None = None
    amount: float
    currency: str | None = None
    payment_terms: str | None = None
    delivery_terms: str | None = None
    valid_until: datetime.date | None = None  # SALES-51: срок действия счёта (резерв)
    reserve_status: str = "none"  # none | unreserved | reserved | consumed | released
    reserve_mode: Literal["stock", "on_order", "service"] | None = None
    version: int = 1
    supersedes_id: int | None = None
    superseded_by_id: int | None = None
    replacement_reason: str | None = None
    original_state: str = "legacy_unavailable"
    content_sha256: str | None = None
    issued_at: datetime.datetime | None = None
    contract_invoice: ContractInvoiceSelection | None = None
    contract_date: ContractDate | None = None

    @computed_field
    @property
    def draft_edit_token(self) -> str:
        return document_draft_token(
            self.id, self.payment_terms, self.delivery_terms,
            self.contract_invoice.model_dump() if self.contract_invoice else None,
            self.contract_date.isoformat() if self.contract_date else None,
        )

    @model_serializer(mode="wrap")
    def serialize_optional_contract_selection(self, handler):
        data = handler(self)
        if self.currency is None:
            data.pop("currency", None)
        if self.contract_invoice is None:
            data.pop("contract_invoice", None)
        if self.contract_date is None:
            data.pop("contract_date", None)
        return data


class DealDocumentListOut(DocumentOut):
    can_decide: bool = False


class InvoiceIssuanceV3ContextOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    current_principal: StrictStr
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    installation_revision: StrictInt = Field(gt=0, le=2147483647)
    deal_identity: DealCatalogPriceIdentityV2


class InvoiceIssuanceV3FollowUpOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: Literal["not_requested", "applied", "preserved"]
    requested: InvoiceFollowUpV3In | None


class InvoiceIssuanceV3ResultOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    protocol_version: Literal[3]
    document: DocumentOut
    status: Literal["issued"]
    organization_id: StrictInt = Field(gt=0, le=2147483647)
    document_version: StrictInt = Field(gt=0, le=2147483647)
    content_sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    reservation_digest: StrictStr | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    replayed: StrictBool
    follow_up: InvoiceIssuanceV3FollowUpOut


class InvoiceIssuanceV3Out(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[3] = 3
    context: InvoiceIssuanceV3ContextOut
    request_key: StrictStr
    request_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    result: InvoiceIssuanceV3ResultOut


class InvoiceIssuanceV3ReconcileOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[3] = 3
    context: InvoiceIssuanceV3ContextOut
    request_key: StrictStr
    request_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    state: Literal["not_observed", "found"]
    receipt: InvoiceIssuanceV3ResultOut | None
    current_document: DocumentOut | None

    @model_validator(mode="after")
    def state_matches_evidence(self):
        if self.state == "not_observed":
            if self.receipt is not None or self.current_document is not None:
                raise ValueError("A not-observed command cannot include receipt evidence")
        elif self.receipt is None or self.current_document is None:
            raise ValueError("A found command requires its exact immutable receipt and document")
        return self


class InvoiceIssuanceReconcileOut(BaseModel):
    """Historical receipt and current document are separate; not_observed is not a rejection."""

    state: Literal["found", "not_observed"]
    receipt: dict | None = None
    current_document: DocumentOut | None = None


def document_draft_token(
    doc_id: int, payment_terms: str | None, delivery_terms: str | None,
    contract_invoice: dict[str, int] | None = None,
    contract_date: str | None = None,
) -> str:
    data = {"version": 1, "document_id": doc_id, "payment_terms": payment_terms,
            "delivery_terms": delivery_terms}
    if contract_invoice is not None:
        data["contract_invoice"] = contract_invoice
    if contract_date is not None:
        data["contract_date"] = contract_date
    raw = json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


class ContractTemplateOut(BaseModel):
    """Шаблон договора для выбора в окне «Подготовить договор» (SALES-53)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    code: str
    name: str


class ContractTemplateCreate(BaseModel):
    """Создание/сидирование шаблона договора (SALES-53)."""

    code: str
    name: str
    body: str  # текст с плейсхолдерами {{...}}


class ContractPrepareIn(BaseModel):
    """SALES-53: подготовить договор по шаблону + реквизиты покупателя по УНП."""

    template_code: str
    request_key: str | None = Field(default=None, min_length=8, max_length=64)
    unp: str = ""  # УНП покупателя → core.services.registry.lookup (graceful при выкл)
    payment_terms: str = ""
    delivery_terms: str = ""
    terms: dict | None = None  # прочие согласованные условия (структурно)
    requested_by: str = ""  # инициатор согласования
    contract_invoice: ContractInvoiceSelection | None = None
    expected_invoice_review: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    contract_date: ContractDate | None = None


class PackageSentOut(BaseModel):
    """SALES-53: результат отправки пакета «счёт + договор»."""

    deal_id: int
    invoice_number: str
    contract_number: str
    channel: str
    sent: bool = False
    status: str = "prepared"
    package_id: int
    invoice_id: int
    contract_id: int
    render_url: str
    content_sha256: str


class CounterpartyRef(BaseModel):
    """Резолв контрагента сделки в MDM-витрине (golden record) — провенанс для карточки.

    Связь сделки с контрагентом — мягкая, по имени; резолвится на чтении (без дубля MDM,
    [[spravochniki-mdm-decision]]). ``None`` на выходе, если имени нет в MDM → honest-empty
    на фронте. ``sources`` — внешние системы-источники из ``CounterpartyAlias`` (1c|bitrix|
    erp|merge); ``unp`` — natural key РБ для бейджа ``<SourceTag>``.
    """

    id: int
    name: str
    unp: str | None = None
    sources: list[str] = []
    is_active: bool = True
    merged_into_id: int | None = None


class CurrentStepTaskOut(BaseModel):
    fingerprint: str | None = None
    id: int
    assignee_id: int | None
    assignee_name: str | None
    due_at: datetime.datetime
    kind: str

    @field_validator("due_at")
    @classmethod
    def confirmed_utc(cls, value: datetime.datetime) -> datetime.datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=datetime.timezone.utc)
        return value.astimezone(datetime.timezone.utc)


class DealCardRuleProblem(BaseModel):
    field_id: str
    message: str
    task_required: bool = False


class DealCardStepScope(BaseModel):
    organization_id: int
    installation_revision: int


class DealCardRulesOut(BaseModel):
    version: int
    stage_available: bool
    can_edit: bool
    can_assign_owner: bool = False
    requires_task: bool = False
    owner_missing: bool = False
    custom_revision: int = 0
    custom_fields: list[CustomCardField] = Field(default_factory=list)
    step_scope: DealCardStepScope | None = None
    required: list[str]
    hidden: list[str]
    problems: list[DealCardRuleProblem]


class DealFunnelTransitionPreview(BaseModel):
    deal_id: int
    expected_transition: DealExpectedTransition
    expected_edit_token: str
    target_funnel: str
    target_stage: str
    target_stage_id: int
    target_stage_title: str
    target_card_rule_version: int
    target_card_rules: DealCardRulesOut | None = None
    renewable_task_id: int | None = None
    renewal_principal: str | None = None


class DealDetailOut(DealRead):
    """Сделка с позициями номенклатуры и документами (для экрана карточки)."""

    edit_token: str
    stage_entered_at: datetime.datetime | None = None
    card_edit_token: str
    owner_name: str | None = None
    next_step_task: CurrentStepTaskOut | None = None
    items: list[DealItemOut] = []
    documents: list[DocumentOut] = []
    # Контрагент из MDM (резолв по имени на чтении); None — нет в витрине (honest-empty).
    counterparty_ref: CounterpartyRef | None = None
    stage_info: StagePresentation | None = None
    active_stages: list[StagePresentation] = Field(default_factory=list)
    card_rules: DealCardRulesOut | None = None


class StageOut(BaseModel):
    """Стадия воронки для доски/редактора (Сделки 2.0)."""

    model_config = ConfigDict(from_attributes=True)

    code: str
    title: str
    description: str = ""
    sort_order: int
    probability: int
    kind: StageKind
    color: str
    is_active: bool
    funnel: str = "new_clients"


class StageCreate(BaseModel):
    """Создание стадии воронки (редактор стадий)."""

    code: str = Field(min_length=1, max_length=32)
    title: str = Field(min_length=1, max_length=128)
    description: str = Field(default="", max_length=2000)
    sort_order: int = 0
    probability: int = Field(default=0, ge=0, le=100)
    kind: StageKind = "normal"
    color: str = "#64748B"
    is_active: bool = True
    funnel: str = "new_clients"


class StageUpdate(BaseModel):
    """Частичное обновление стадии (порядок/вероятность/тип/имя/цвет/активность/воронки)."""

    title: str | None = Field(default=None, min_length=1, max_length=128)
    description: str = Field(default="", max_length=2000)
    sort_order: int | None = None
    probability: int | None = Field(default=None, ge=0, le=100)
    kind: StageKind | None = None
    color: str | None = None
    is_active: bool | None = None
    funnel: str | None = None


class FunnelOut(BaseModel):
    """Воронка sales (мульти-воронки): код + титул + счётчик активных сделок."""

    code: str
    title: str
    active_deals: int = 0


class HandoffItem(BaseModel):
    """Позиция в handoff-передаче в исполнение."""

    sku_code: str
    title: str
    qty: float


class DealHandoffOut(BaseModel):
    """Сводка «передано в исполнение» по выигранной сделке (П10 ТЗ): полезная нагрузка
    события ``sales.deal.handoff`` (контракт для downstream — логистика/финансы/офис).
    None — события ещё нет (сделка не won или handoff не эмитнут)."""

    deal_id: int
    number: str
    counterparty: str
    amount: float
    owner: str
    funnel: str
    items: list[HandoffItem] = []
    gross_profit: float | None = None
    handed_off_at: datetime.datetime | None = None


PlanStatus = Literal["draft", "pending_approval", "approved", "rejected"]


class PlanTargetOut(BaseModel):
    """План показателя продавца (PlanTarget) для UI: id/owner/метрика/период/цель/статус."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    owner_id: int
    metric: str
    period_type: str
    period_key: str
    target: float
    status: PlanStatus
    approved_by: str | None = None
    approved_at: datetime.datetime | None = None
    rop_comment: str | None = None


class PlanTargetIn(BaseModel):
    """Upsert плана продавца: продавец заявляет (или редактирует draft) свою цель."""

    owner_id: int
    metric: str = Field(min_length=1, max_length=32)
    period_type: Literal["day", "week", "month", "quarter", "year"]
    period_key: str = Field(min_length=1, max_length=10)
    target: float = Field(ge=0)


class PlanDecisionIn(BaseModel):
    """Решение РОП по плану: approve/reject + опц. комментарий (→ ``rop_comment``)."""

    approved: bool
    comment: str | None = None


class PlanReopenIn(BaseModel):
    """Возврат согласованного плана в работу (``approved`` → ``draft``): опц. причина.

    Один путь и для «↻ Пересмотр» (продавец переигрывает своё число), и для «Вернуть на
    доработку» (РОП). ``reason`` — если задан, пишется в ``rop_comment``.
    """

    reason: str | None = None


class StageAnalytics(BaseModel):
    """Аналитика стадии воронки (П6 ТЗ): количество, суммы, конверсия, средний возраст."""

    id: str
    title: str
    color: str
    count: int
    sum: float
    weighted: float
    avg_age_days: float | None = None  # средний возраст текущих сделок в стадии
    next_conv_pct: int | None = None    # доля сделок этой стадии, ушедших в следующую (по истории)


class PipelineAnalyticsOut(BaseModel):
    """Pipeline-аналитика воронки: стадии + сводные показатели по воронке (forecast/cycle)."""

    funnel: str
    stages: list[StageAnalytics]
    forecast_weighted: float
    avg_cycle_days: float | None = None  # средний цикл won-сделок (created_at→closed)
    cycle_sample_count: int = 0
    won_count: int = 0


class StageMetric(BaseModel):
    """Период-метрика стадии: сколько вошло/ушло в след. стадию и сколько там пробыли.

    В отличие от ``StageAnalytics`` (текущий снимок доски) — это ИСТОРИЯ за окно
    ``[date_from, date_to]`` по ``DealStageEvent``: honest-empty (``None``), если за
    период не было ни одного завершённого перехода/пребывания.
    """

    id: str
    title: str
    color: str
    entered_count: int  # сколько сделок вошло в стадию за период
    conv_next_pct: int | None = None  # доля вошедших, ушедших в след. стадию за период
    avg_time_days: float | None = None  # средняя длительность завершённых пребываний за период
    completed_count: int = 0  # сколько завершённых пребываний вошло в avg_time_days


class StageMetricsOut(BaseModel):
    """Ответ `/pipeline/stage-metrics`: период-срез конверсии и времени на стадии по воронке."""

    funnel: str
    date_from: datetime.date
    date_to: datetime.date
    stages: list[StageMetric]


MarginLineStatus = Literal["priced", "no_price", "no_cost"]


class MarginLine(BaseModel):
    """Маржа позиции сделки: цена клиенту × кол-во минус landed себестоимость × кол-во.

    ``status`` — honest-разбивка: ``priced`` (есть цена И landed → попадает в gross);
    ``no_price`` (нет подтверждённой цены строки сделки); ``no_cost`` (нет закрытого landed по SKU).
    Позиции без обоих в gross НЕ попадают (не маскируем дыру нулём — [[landed_cost]]).
    """

    sku_code: str
    title: str
    qty: float
    unit_price: float | None = None
    revenue: float | None = None
    unit_landed_cost: float | None = None
    cogs: float | None = None
    margin_pct: float | None = None
    status: MarginLineStatus
    # Провенанс себестоимости из landed: shipment_id/fixed_at/fx_rate (None если себес не из landed).
    cost_shipment_id: int | None = None
    cost_fixed_at: datetime.datetime | None = None
    cost_fx_rate: float | None = None
    # Провенанс источника (PC3) — для честной пометки в UI, «откуда цифра».
    # cost_source: "onec"|"demo"|"landed"|None; price_source: "quote" (подтверждённая цена строки)|None.
    cost_source: str | None = None
    price_source: str | None = None


class DealMarginOut(BaseModel):
    """Факт-маржа сделки через landed cost ([[pricing-calculation-todo]] — методику не изобретаем).

    ``revenue``/``cogs_landed``/``gross_profit`` — суммы по позициям со статусом ``priced``;
    ``margin_pct`` — round(gross/revenue×100) или ``None`` при revenue=0. ``priced_count``/
    ``total_count`` — частичная оценка для бейджа «N из M». ``reason`` — причина деградации
    (нет landed-фасада или ничего не оценено), None — есть хоть одна priced-позиция.
    """

    deal_id: int
    revenue: float
    cogs_landed: float | None
    gross_profit: float | None
    margin_pct: int | None
    priced_count: int
    total_count: int
    reason: str | None = None
    lines: list[MarginLine] = []


class MarginForecastOut(BaseModel):
    """Взвешенный прогноз валовой маржи воронки (S3-1) — маржа из карточки на уровень воронки.

    ``revenue_weighted`` — Σ(выручка по цене клиенту × вероятность стадии); НЕ зависит от
    landed, всегда число. ``gross_weighted`` — Σ(вал.прибыль ``priced``-позиций × вероятность);
    ``None`` при отсутствии фасада landed_cost (честная деградация, НЕ 0). ``margin_pct_blended``
    — round(gross/revenue×100) или None. ``deals_priced``/``deals_total`` — покрытие маржой
    (по скольким активным сделкам она вообще считается). ``reason`` — причина деградации.
    """

    funnel: str
    owner: str | None = None
    revenue_weighted: float
    gross_weighted: float | None
    margin_pct_blended: int | None
    deals_priced: int
    deals_total: int
    reason: str | None = None


class MarginReconcileOut(BaseModel):
    """Сверка прогнозной маржи sales с фактической себестоимостью из аудита (S3-4, ось A).

    Уровень — sku/агрегат сделки: событие ``procurement.landed_cost.calculated`` НЕ несёт
    deal_id (PO обслуживает много сделок), поэтому сверяем по ``sku_code`` позиций.
    ``sales_forecast_gross`` — наш расчёт (landed snapshot фасада); ``finance_actual_gross`` —
    та же выручка минус landed из аудита событий шины; ``None`` если фактов нет.
    ``delta`` = sales − finance. ``status``: ``converged`` (|delta|<0.01) / ``diverged`` /
    ``no_finance`` (нет landed-событий по позициям) — никогда не 500.
    """

    deal_id: int
    sales_forecast_gross: float | None
    finance_actual_gross: float | None
    delta: float | None
    level: Literal["sku_aggregate"] = "sku_aggregate"
    status: Literal["converged", "diverged", "no_finance"]


class JournalRowOut(BaseModel):
    """Строка «Журнала продаж» (``GET /sales/journal``) — реестр закрытых won-сделок
    (все воронки: new_clients/repeat_clients/tenders) с фактом закрытия, маржой,
    оплатой и отгрузкой. Контракт согласован с фронтом (``frontend/src/lib/sales-journal.ts``).

    ``revenue``/``gross_profit``/``margin_pct`` — как в ``DealMarginOut`` (по ``priced``-позициям,
    ``None`` = честная деградация, НЕ 0); ``margin_reason`` — те же формулировки, что там же.
    Текущие ERP-счета проверяются по подтверждённым данным бухгалтерии и правам
    организации. Исторический статус документа помечен ``payment_source=legacy``.
    Недоступная или непроверенная оплата — ``unknown``, не отсутствие счёта.
    """

    deal_id: int
    number: str
    title: str
    counterparty: str
    owner: str
    funnel: str
    amount: float
    closed_on: str | None = None  # ISO yyyy-mm-dd
    revenue: float | None = None
    gross_profit: float | None = None
    margin_pct: int | None = None
    margin_reason: str | None = None
    payment: Literal["paid", "invoiced", "partial", "refunded", "cancelled", "none", "unknown"] = "none"
    payment_source: Literal["ledger", "legacy", "none", "unknown"] = "none"
    payment_reason: str | None = None
    invoice_number: str | None = None
    shipment: Literal["delivered", "none"] = "none"


PlanItemSource = Literal["committed", "regular", "activity"]


class PlanItemIn(BaseModel):
    """Строка конструктора плана продавца — вход ``PUT /plan-items`` (снапшот, replace-all)."""

    source: PlanItemSource
    ref: str = Field(min_length=1, max_length=64)
    title: str = Field(min_length=1, max_length=255)
    when_label: str = ""
    revenue: float = 0.0
    gross: float = 0.0
    probability: int = Field(default=100, ge=0, le=100)
    enabled: bool = True


class PlanItemOut(PlanItemIn):
    """Сохранённая строка конструктора плана — ``PlanItemIn`` + идентификаторы снапшота."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    owner_id: int
    period_key: str


class CommittedRowOut(BaseModel):
    """Открытая сделка месяца — источник «сделки месяца» конструктора плана продавца."""

    ref: str
    title: str
    when_label: str
    revenue: float
    gross: float | None = None
    probability: int


class RegularRowOut(BaseModel):
    """Постоянный клиент по циклу перезаказа — источник «постоянные клиенты» конструктора."""

    counterparty: str
    orders_count: int
    cycle_days: int | None = None
    last_order: str  # ISO yyyy-mm-dd
    expected: str | None = None  # ISO yyyy-mm-dd
    in_month: bool
    avg_check: float
    probability: int
    gross: float | None = None


class CalcDefaultsOut(BaseModel):
    """Дефолты калькулятора активности по новым — источник «новые» конструктора плана.

    ``margin_pct_source`` — провенанс маржи-дефолта: ``history`` (по won-сделкам продавца),
    ``onec``/``demo`` (средняя маржа каталога из прайса 1С — фолбэк, когда истории ещё нет),
    ``None`` (нет дефолта). Продавец всегда может переопределить (PC5).
    """

    avg_check: float | None = None
    margin_pct: int | None = None
    margin_pct_source: str | None = None


class PlanSourcesOut(BaseModel):
    """Источники месячного плана продавца (``GET /plan-sources``) — конструктор плана:
    открытые сделки месяца (``committed``), постоянные клиенты по циклу перезаказа
    (``regulars``), дефолты калькулятора активности (``defaults``) и уже сохранённый
    снапшот строк (``saved_items``, ``PlanItem`` через ``PUT /plan-items``).
    """

    month: str
    owner: str | None = None
    base_gross: float | None = None
    committed: list[CommittedRowOut] = []
    regulars: list[RegularRowOut] = []
    defaults: CalcDefaultsOut
    saved_items: list[PlanItemOut] = []


class ActivityCreate(BaseModel):
    """Отметка факта активности (звонок, заявка, отгрузка)."""

    kpi_key: str
    value: float = 1.0
    owner: str = ""
    date: datetime.date | None = None


class MessageCreate(BaseModel):
    """Новое сообщение по сделке (омниканальная переписка)."""

    channel: str = "whatsapp"  # whatsapp|telegram|email|phone|viber
    text: str
    author: str = ""
    direction: str = "out"  # out — от менеджера, in — от клиента
    expected_book: str | None = Field(default=None, pattern=r"^(?:0:0|[1-9]\d*:[1-9]\d*)$", max_length=42)
    request_key: str | None = Field(default=None, min_length=8, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


class MessageOut(BaseModel):
    """Сообщение по сделке (история переписки по каналам)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    channel: str
    direction: str
    author: str
    text: str
    created_at: datetime.datetime


class AiDraftOut(BaseModel):
    """Черновик ответа, сгенерированный AI-подмодулем (Итерация 1)."""

    text: str
    model: str


class AiAssistRequest(BaseModel):
    """Запрос к AI-ассистенту сделки."""

    kind: str = "summary"  # summary | next_step


class AiTextOut(BaseModel):
    """Текст AI-ассистента (резюме сделки / следующий шаг)."""

    kind: str
    text: str
    model: str


class CallScriptOut(BaseModel):
    """SALES-54: скрипт результативного звонка по стадии (со-пилот продавца).

    Каркас (goal/target_action/talking_points/questions) детерминирован по стадии —
    работает и без AI. ``ai_hint`` — доп. подсказка AI (None при выключенном AI-слое).
    """

    stage: str
    goal: str
    target_action: str
    talking_points: list[str]
    questions: list[str]
    ai_hint: str | None = None
    model: str  # "static" | имя модели | "mock"


class ObjectionReplyIn(BaseModel):
    """SALES-54: реплика-возражение клиента для подсказки ответа."""

    objection: str


class ObjectionReplyOut(BaseModel):
    """SALES-54: категория возражения + ответ-подсказка (+ AI-подсказка при вкл. AI)."""

    category: str  # price | stock | think | competitor | other
    reply: str
    ai_hint: str | None = None
    model: str


class LossReasonOut(BaseModel):
    """Причина отказа из справочника (SALES-40)."""

    model_config = ConfigDict(from_attributes=True)

    code: str
    title: str


class SalesWorkLossContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    installation_revision: int = Field(gt=0, strict=True)
    principal: str = Field(pattern=r"^app_user:[1-9][0-9]*$", max_length=40)
    draft: "SalesWorkContactDraftBinding | None" = Field(default=None, exclude_if=lambda value: value is None)


class LoseRequest(BaseModel):
    """Durable request; old reason-only /lose clients must upgrade explicitly."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    organization_id: int = Field(gt=0, strict=True)
    request_key: UUID
    expected_composition_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    reason_code: str = Field(min_length=1, max_length=128)
    comment: str | None = Field(default=None, max_length=2000)
    finalize_if_empty: bool = Field(default=False, strict=True)
    work: SalesWorkLossContext | None = None


class StageEventOut(BaseModel):
    """Запись истории смены стадий сделки (SALES-43)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    from_stage: str | None = None
    to_stage: str
    changed_by: str
    changed_at: datetime.datetime
    reverts_stage_event_id: int | None = None
    undo_reason: str | None = None
    deferred_until: datetime.date | None = None
    deferred_reason: str | None = None


class DealStageUndoIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    reason: StrictStr = Field(min_length=1, max_length=1000)


class DealStageUndoCandidateOut(BaseModel):
    stage_event_id: int
    funnel: str
    current_stage: str
    current_stage_title: str
    previous_stage: str
    previous_stage_title: str
    expected_principal: str


class DealStageUndoContextOut(BaseModel):
    deal_id: int
    candidate: DealStageUndoCandidateOut | None


class DealStageUndoOut(BaseModel):
    deal_id: int
    current_funnel: str
    current_stage: str
    event: StageEventOut


class DealWinContextOut(BaseModel):
    """Current actor and visible raw stage for an opt-in win command."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    deal_id: StrictInt = Field(gt=0)
    current_principal: StrictStr = Field(min_length=1, max_length=64)
    funnel: StrictStr = Field(min_length=1, max_length=32)
    stage: StrictStr = Field(min_length=1, max_length=32)


class DealWinStageIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_funnel: StrictStr = Field(min_length=1, max_length=32)
    expected_stage: StrictStr = Field(min_length=1, max_length=32)
    target_stage: StrictStr = Field(min_length=1, max_length=32)


class DealWinCommandIn(BaseModel):
    """Opt-in win command; the actor comes only from the authenticated request."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    request_key: UUID
    expected_funnel: StrictStr = Field(min_length=1, max_length=32)
    expected_stage: StrictStr = Field(min_length=1, max_length=32)


class DealWinReceiptOut(BaseModel):
    """Historical outcome of this exact command, not the deal's current state."""

    state: Literal["committed"] = "committed"
    request_key: UUID
    deal_id: int
    command_hash: str
    from_funnel: str
    from_stage: str
    to_stage: str
    closed_date: str
    stage_event_id: int
    replayed: bool = False


class DealWinReconcileOut(BaseModel):
    state: Literal["committed", "not_observed"]
    request_key: UUID
    receipt: DealWinReceiptOut | None = None


class DealWinIntentReadContextOut(BaseModel):
    """Read-only 0220 projection; this does not assert producer readiness."""

    model_config = ConfigDict(extra="forbid")

    deal_id: StrictInt = Field(gt=0)
    current_principal: StrictStr = Field(min_length=1, max_length=64)
    funnel: StrictStr = Field(min_length=1, max_length=32)
    stage: StrictStr = Field(min_length=1, max_length=64)
    generation: StrictStr = Field(pattern=r"^(0|[1-9][0-9]*)$")
    generation_was_null: bool
    stage_source: Literal["canonical_fallback", "configured_partial", "real_active"]


class DealWinIntentOwnOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    request_key: UUID
    state: Literal["pending", "committed", "cancelled"]
    command_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    expected_funnel: StrictStr = Field(min_length=1, max_length=32)
    expected_stage: StrictStr = Field(min_length=1, max_length=32)
    expected_generation: StrictStr = Field(pattern=r"^(0|[1-9][0-9]*)$")
    reserved_generation: StrictStr = Field(pattern=r"^(0|[1-9][0-9]*)$")


class DealWinIntentDiscoverOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    deal_id: StrictInt = Field(gt=0)
    current_principal: StrictStr = Field(min_length=1, max_length=64)
    generation: StrictStr = Field(pattern=r"^(0|[1-9][0-9]*)$")
    other_pending: bool
    own_intent: DealWinIntentOwnOut | None = None


class TimelineCommentOut(BaseModel):
    """Plain-text CRM timeline comment visible to the deal reader."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    body: str
    author_display: str
    created_at: datetime.datetime


class TimelineAttachmentOut(BaseModel):
    """Public metadata for a private timeline attachment; storage paths stay internal."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    filename: str
    content_type: str
    size_bytes: int = Field(ge=0, le=2 * 1024 * 1024 * 1024)


TaskParticipantId = Annotated[StrictInt, Field(gt=0, le=2_147_483_647)]


class TaskPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_result: StrictStr = Field(min_length=1, max_length=1000)
    co_assignee_ids: list[TaskParticipantId] = Field(default_factory=list, max_length=50)
    observer_ids: list[TaskParticipantId] = Field(default_factory=list, max_length=50)

    @field_validator("expected_result")
    @classmethod
    def nonblank_expected_result(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Укажите ожидаемый результат задачи")
        return value

    @model_validator(mode="after")
    def unique_participants(self):
        ids = self.co_assignee_ids + self.observer_ids
        if len(ids) != len(set(ids)):
            raise ValueError("Участник может быть указан только один раз")
        return self


class TaskCreate(BaseModel):
    """Новая задача по сделке (SALES-41)."""

    title: str
    kind: str = "other"  # call|meeting|email|chat|doc|other
    assignee_id: int | None = None
    due_at: datetime.datetime | None = None
    plan: TaskPlan | None = None


class TaskPlanEditBasis(BaseModel):
    organization_id: int
    installation_revision: int
    expected_principal: str
    title: str
    due_at: datetime.datetime | None
    assignee_id: int | None
    plan: TaskPlan | None
    expected_status: Literal["open", "in_progress", "awaiting_control", "postponed"] | None = None

    @model_validator(mode="after")
    def require_original_plan_for_edit(self):
        if self.plan is None and self.expected_status is None:
            raise ValueError("Для редактирования укажите исходный план задачи")
        return self


class TaskUpdate(BaseModel):
    """Изменение задачи: перенос срока, исполнение, отмена."""

    title: str | None = None
    kind: str | None = None
    assignee_id: int | None = None
    due_at: datetime.datetime | None = None
    status: Literal["open", "done", "canceled"] | None = None
    result: str | None = None
    plan: TaskPlan | None = None
    plan_edit_basis: TaskPlanEditBasis | None = None

    @model_validator(mode="after")
    def nonnull_task_fields(self):
        for field in ("title", "kind", "status"):
            if field in self.model_fields_set and getattr(self, field) is None:
                raise ValueError(f"Поле {field} не может быть null")
        return self


class TaskCrmLinkOut(BaseModel):
    ordinal: int
    raw_binding: str | None = None
    entity_type: str | None = None
    source_id: str | None = None
    deal_id: int | None = None


class LeadTaskOut(BaseModel):
    id: int
    title: str
    kind: str
    due_at: datetime.datetime | None
    status: str
    overdue: bool


class TaskOut(BaseModel):
    """Задача по сделке (``overdue`` — вычисляемый флаг просрочки)."""

    id: int
    deal_id: int | None
    title: str
    kind: str
    description: str | None = None
    description_in_bbcode: bool | None = None
    source_responsible_id: str | None = None
    source_status_code: str | None = None
    assignee_id: int | None = None
    due_at: datetime.datetime | None = None
    status: str
    result: str | None = None
    plan: TaskPlan | None = Field(default=None, exclude_if=lambda value: value is None)
    overdue: bool = False
    imported: bool = False
    crm_links: list[TaskCrmLinkOut] = Field(default_factory=list)
    hidden_link_count: int = 0


class TaskListOut(TaskOut):
    assignee_name: str | None = None
    next_step_due_confirmed: bool = False
    is_current_next_step: bool = Field(default=False, exclude_if=lambda value: not value)
    standalone_task: bool = Field(default=False, exclude_if=lambda value: not value)
    participant_names: dict[int, str] = Field(default_factory=dict, exclude_if=lambda value: not value)
    canceled_by: str | None = Field(default=None, exclude_if=lambda value: value is None)
    canceled_at: datetime.datetime | None = Field(default=None, exclude_if=lambda value: value is None)


class TaskParticipantCandidate(BaseModel):
    employee_id: int
    name: str


class TaskParticipantPage(BaseModel):
    items: list[TaskParticipantCandidate]
    next_offset: int | None = None
    default_assignee: TaskParticipantCandidate | None = None
    can_reassign: bool = False


class DealNextStepTaskCommandIn(BaseModel):
    """Atomic, exact-CAS save of a deal's next step and its owner's task."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    request_key: UUID
    organization_id: StrictInt = Field(gt=0)
    installation_revision: StrictInt = Field(gt=0)
    expected_owner_id: StrictInt | None
    expected_funnel: StrictStr = Field(min_length=1, max_length=32)
    expected_stage: StrictStr = Field(min_length=1, max_length=32)
    expected_next_step: StrictStr | None = Field(max_length=128)
    expected_next_step_at: AwareDatetime | None
    next_step: StrictStr = Field(min_length=1, max_length=128)
    next_step_at: AwareDatetime
    kind: Literal["call", "meeting", "email", "chat", "doc", "other"] = "other"

    @field_validator("expected_next_step_at", "next_step_at")
    @classmethod
    def normalize_utc(cls, value):
        return value.astimezone(datetime.timezone.utc) if value is not None else None

    @field_validator("next_step")
    @classmethod
    def nonblank_step(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("next_step must not be blank")
        return value.strip()


def _exact_persisted_app_user_principal(value: str) -> str:
    if (re.fullmatch(r"app_user:[1-9][0-9]{0,9}", value, flags=re.ASCII) is None
            or int(value.removeprefix("app_user:")) > 2_147_483_647):
        raise ValueError("An exact persisted app_user principal is required")
    return value


class DealTaskCreateCommandV1(BaseModel):
    """Exact, actor-bound idempotent form of ordinary task creation."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=1, le=1)
    request_key: UUID
    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    expected_principal: StrictStr
    title: StrictStr = Field(min_length=1, max_length=255)
    kind: Literal["call", "meeting", "email", "chat", "doc", "other"] = "other"
    assignee_id: StrictInt | None = Field(default=None, gt=0, le=2_147_483_647)
    due_at: AwareDatetime | None = None
    plan: TaskPlan | None = Field(default=None, exclude_if=lambda value: value is None)

    @field_validator("request_key", mode="before")
    @classmethod
    def canonical_request_key(cls, value):
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID")
        return value

    @field_validator("version", mode="before")
    @classmethod
    def strict_command_version(cls, value):
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value

    @field_validator("expected_principal")
    @classmethod
    def exact_expected_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)

    @field_validator("title")
    @classmethod
    def nonblank_title(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("title must not be blank")
        return value

    @field_validator("due_at", mode="before")
    @classmethod
    def due_at_has_explicit_datetime_type(cls, value):
        if value is None:
            return None
        if isinstance(value, datetime.datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise ValueError("due_at must include an explicit UTC offset")
            return value
        if not isinstance(value, str):
            raise ValueError("due_at must be an ISO datetime string or null")
        try:
            parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("due_at must be an ISO datetime string with an offset") from exc
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("due_at must include an explicit UTC offset")
        return value


class DealTaskCreateContextV1Out(BaseModel):
    """Fresh persisted scope required before submitting an ordinary task command."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    deal_id: StrictInt = Field(gt=0, le=2_147_483_647)
    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    current_principal: StrictStr
    dataset_namespace: Literal[None]

    @field_validator("current_principal")
    @classmethod
    def exact_current_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealTaskCreateOriginalResultV1(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(ge=1, le=1)
    task: TaskOut
    assigned_assignee_id: StrictInt | None
    link_id: StrictInt = Field(gt=0, le=2_147_483_647)
    event_id: StrictInt = Field(gt=0, le=2_147_483_647)
    created_at: AwareDatetime


class DealTaskCreateResultV1(BaseModel):
    """Creation snapshot and separately observed current task state."""

    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(default=1, ge=1, le=1)
    state: Literal["committed"] = "committed"
    result_kind: Literal["created", "historical"]
    replayed: StrictBool
    request_key: UUID
    deal_id: StrictInt = Field(gt=0, le=2_147_483_647)
    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    actor_user_id: StrictInt = Field(gt=0, le=2_147_483_647)
    expected_principal: StrictStr
    command_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    created_task: TaskOut
    current_task: TaskOut
    link_id: StrictInt = Field(gt=0, le=2_147_483_647)
    event_id: StrictInt = Field(gt=0, le=2_147_483_647)
    created_at: AwareDatetime

    @field_validator("expected_principal")
    @classmethod
    def exact_expected_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealTaskCreateReconcileOutV1(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: StrictInt = Field(default=1, ge=1, le=1)
    state: Literal["committed", "not_observed"]
    request_key: UUID
    result: DealTaskCreateResultV1 | None = None


class DealNextStepTaskCommandV2(DealNextStepTaskCommandIn):
    """Principal-bound command; the v1 request and digest remain unchanged."""

    version: Literal[2]
    expected_principal: StrictStr

    @field_validator("expected_principal")
    @classmethod
    def exact_expected_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)

    @field_validator("request_key", mode="before")
    @classmethod
    def canonical_request_key(cls, value):
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID")
        return value

    @field_validator("version", mode="before")
    @classmethod
    def strict_version(cls, value):
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value


def _v3_opaque_naive_timestamp(value: object) -> str:
    if (not isinstance(value, str)
            or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}",
                            value, flags=re.ASCII) is None):
        raise ValueError("An exact naive database timestamp with six microsecond digits is required")
    try:
        parsed = datetime.datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError("A valid database timestamp is required") from exc
    if parsed.tzinfo is not None or parsed.isoformat(timespec="microseconds") != value:
        raise ValueError("A canonical naive database timestamp is required")
    return value


class _OpaqueNextStepCommand(BaseModel):
    """Preserve the exact prior DB timestamp and require an aware new deadline."""

    model_config = ConfigDict(extra="forbid")

    request_key: UUID
    organization_id: StrictInt = Field(gt=0)
    installation_revision: StrictInt = Field(gt=0)
    expected_owner_id: StrictInt | None
    expected_funnel: StrictStr = Field(min_length=1, max_length=32)
    expected_stage: StrictStr = Field(min_length=1, max_length=32)
    expected_next_step: StrictStr | None = Field(max_length=128)
    expected_next_step_at: StrictStr | None
    expected_next_step_at_provenance: Literal["unknown", "not_applicable"]
    next_step: StrictStr = Field(min_length=1, max_length=128)
    next_step_at: AwareDatetime
    expected_principal: StrictStr

    @field_validator("request_key", mode="before")
    @classmethod
    def canonical_request_key(cls, value):
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID")
        return value

    @field_validator("version", mode="before", check_fields=False)
    @classmethod
    def strict_version(cls, value):
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value

    @field_validator("expected_next_step_at", mode="before")
    @classmethod
    def exact_prior_database_timestamp(cls, value):
        return None if value is None else _v3_opaque_naive_timestamp(value)

    @model_validator(mode="after")
    def prior_timestamp_provenance_matches_value(self):
        expected = "not_applicable" if self.expected_next_step_at is None else "unknown"
        if self.expected_next_step_at_provenance != expected:
            raise ValueError("Prior database timestamp provenance does not match its value")
        return self

    @field_validator("next_step_at", mode="before")
    @classmethod
    def require_aware_string_with_at_most_six_fractional_digits(cls, value):
        pattern = (
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})"
        )
        if not isinstance(value, str) or re.fullmatch(pattern, value, flags=re.ASCII) is None:
            raise ValueError("An offset-aware timestamp with at most six fractional digits is required")
        return value

    @field_validator("next_step_at")
    @classmethod
    def normalize_new_deadline_to_utc(cls, value):
        try:
            return value.astimezone(datetime.timezone.utc)
        except (OverflowError, ValueError) as exc:
            raise ValueError("New deadline cannot be represented in UTC") from exc

    @field_validator("expected_principal")
    @classmethod
    def exact_expected_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)

    @field_validator("next_step")
    @classmethod
    def nonblank_step(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("next_step must not be blank")
        return value.strip()


class DealNextStepTaskCommandV3(_OpaqueNextStepCommand):
    version: Literal[3]
    kind: Literal["call"]


class DealCardStepFields(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    custom_update: CustomCardUpdate | None = None

    title: StrictStr = Field(default="", min_length=1, max_length=255)
    amount: Decimal = Field(default=Decimal("0"), max_digits=14, decimal_places=2)
    priority: StrictStr = Field(default="", max_length=32)
    probability: StrictInt | None = Field(default=None, ge=0, le=100)
    expected_close_date: StrictStr | None = Field(default=None, max_length=32)
    deal_date: StrictStr | None = Field(default=None, max_length=32)
    ship_deadline: StrictStr | None = Field(default=None, max_length=32)
    penalty_rate_pct: Decimal | None = Field(default=None, ge=0, max_digits=6, decimal_places=2)
    penalty_cap_pct: Decimal | None = Field(default=None, ge=0, max_digits=6, decimal_places=2)
    penalty_terms: StrictStr | None = Field(default=None, max_length=512)


class DealFunnelStepTarget(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_funnel: StrictStr = Field(min_length=1, max_length=32)
    target_stage: StrictStr = Field(min_length=1, max_length=32)
    target_stage_id: StrictInt = Field(gt=0, lt=2**31)
    target_card_rule_version: StrictInt = Field(gt=0)


class DealFunnelTaskDeadlineUpdate(DealFunnelStepTarget):
    expected_edit_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    expected_task_id: StrictInt = Field(gt=0, lt=2**31)
    expected_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$", max_length=40)
    organization_id: StrictInt = Field(gt=0, lt=2**31)
    installation_revision: StrictInt = Field(gt=0, lt=2**31)
    next_step_at: AwareDatetime


class DealCardStepCommand(_OpaqueNextStepCommand):
    version: Literal[5]
    kind: Literal["other"]
    expected_edit_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    expected_rule_version: StrictInt = Field(ge=0)
    expected_task_id: StrictInt | None = Field(gt=0, lt=2**31)
    expected_task_fingerprint: StrictStr | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    owner_id: StrictInt | None = Field(default=None, gt=0, lt=2**31)
    counterparty_id: StrictInt | None = Field(default=None, gt=0, lt=2**31)
    fields: DealCardStepFields | None = None
    reason: StrictStr | None = Field(default=None, max_length=1000)
    deferred_until: datetime.date | None = None
    prepare_tender_submission: Literal[True] | None = None
    prepare_funnel_transition: DealFunnelStepTarget | None = None

    @field_validator("deferred_until", mode="before")
    @classmethod
    def calendar_day_for_deferred_deal(cls, value):
        if value is not None and (
            not isinstance(value, str) or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None
        ):
            raise ValueError("Укажите календарную дату возврата")
        return value

    @model_validator(mode="after")
    def restrict_card_step_workflow(self):
        purposes = (self.prepare_tender_submission, self.prepare_funnel_transition, self.deferred_until)
        if sum(purpose is not None for purpose in purposes) > 1:
            raise ValueError("Подготовка к подаче, смена воронки и условный отказ выполняются отдельно")
        if self.deferred_until is None:
            if self.expected_rule_version == 0 and self.prepare_funnel_transition is None:
                raise ValueError("Для следующего шага укажите версию опубликованных правил")
            if self.reason and len(self.reason) > 500:
                raise ValueError("Причина изменения срока: до 500 символов")
        elif not self.reason or self.next_step != "Вернуться к клиенту":
            raise ValueError("Для условного отказа укажите причину и следующий шаг «Вернуться к клиенту»")
        elif self.fields is not None or self.owner_id is not None or self.counterparty_id is not None:
            raise ValueError("Условный отказ сохраняется отдельно от изменения реквизитов сделки")
        return self

    @field_validator("reason")
    @classmethod
    def normalize_reason(cls, value):
        return (value.strip() or None) if value is not None else None


class SalesWorkContact(BaseModel):
    """One result confirmed by the employee, independently of the next action."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    outcome: Literal["no_answer", "quote", "agreed"]
    note: StrictStr | None = Field(default=None, max_length=1000)

    @field_validator("note")
    @classmethod
    def normalize_note(cls, value: str | None) -> str | None:
        return value or None


class SalesWorkInvoiceReference(BaseModel):
    model_config = ConfigDict(extra="forbid")

    document_id: StrictInt = Field(gt=0, lt=2**31)
    document_version: StrictInt = Field(gt=0, lt=2**31)
    currency: StrictStr = Field(pattern=r"^[A-Z]{3}$")


class SalesWorkPaymentPromise(SalesWorkContact, SalesWorkInvoiceReference):
    outcome: Literal["promise"]
    amount: StrictStr = Field(pattern=r"^(0|[1-9][0-9]{0,17})(\.[0-9]{1,2})?$")
    promised_on: datetime.date

    @field_validator("amount")
    @classmethod
    def positive_amount(cls, value: str) -> str:
        amount = Decimal(value)
        if amount <= 0:
            raise ValueError("Сумма обещания должна быть больше нуля")
        return format(amount, ".2f")

    @field_validator("promised_on", mode="before")
    @classmethod
    def calendar_date(cls, value):
        if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return value
        if type(value) is datetime.date:
            return value
        raise ValueError("Укажите календарную дату обещания")


SalesWorkResult = Annotated[SalesWorkContact | SalesWorkPaymentPromise, Field(discriminator="outcome")]


class SalesWorkContactDraftBinding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    work_day: datetime.date
    revision: StrictInt = Field(gt=0, lt=2**63 - 1)


class SalesWorkDraftContent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    next_step: StrictStr = Field(default="", max_length=128)
    next_step_at: StrictStr = Field(default="", max_length=40)
    note: StrictStr = Field(default="", max_length=1000)
    promise_invoice: SalesWorkInvoiceReference | None = Field(default=None, exclude_if=lambda value: value is None)
    promise_date: StrictStr = Field(default="", max_length=40)
    promise_amount: StrictStr = Field(default="", max_length=48)
    refusal_reason: StrictStr = Field(default="", max_length=255)
    refusal_confirmed: StrictBool = False
    refusal_comment: StrictStr | None = Field(default=None, max_length=2000, exclude_if=lambda value: value is None)


class SalesWorkDraftRecovery(SalesWorkContactDraftBinding):
    """Private original form, bound to the exact consumed draft version."""

    content: SalesWorkDraftContent


class SalesWorkPriorTask(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: Literal["atomic", "meeting"]
    id: StrictInt = Field(gt=0)
    sha256: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")


class SalesWorkUndoBasis(BaseModel):
    model_config = ConfigDict(extra="forbid")

    prior_task: SalesWorkPriorTask | None
    receivable_sha256: StrictStr | None = Field(pattern=r"^[0-9a-f]{64}$")
    deal_revision: StrictInt | None = Field(default=None, ge=1, exclude_if=lambda value: value is None)
    deal_invoices_sha256: StrictStr | None = Field(
        default=None, pattern=r"^[0-9a-f]{64}$", exclude_if=lambda value: value is None,
    )
    undo_version: Literal[1] | None = Field(default=None, exclude_if=lambda value: value is None)


class SalesWorkContactCommand(_OpaqueNextStepCommand):
    version: Literal[4]
    contact: SalesWorkResult
    draft: SalesWorkContactDraftBinding | None = None

    @property
    def kind(self) -> Literal["call", "doc", "other"]:
        if self.contact.outcome == "no_answer":
            return "call"
        if self.contact.outcome == "quote":
            return "doc"
        return "other"


class DealNextStepSnapshotOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner_id: StrictInt | None
    funnel: StrictStr
    stage: StrictStr
    next_step: StrictStr | None
    next_step_at: AwareDatetime | None


class DealNextStepTaskOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictInt
    deal_id: StrictInt
    title: StrictStr
    kind: StrictStr
    assignee_id: StrictInt
    due_at: AwareDatetime
    status: Literal["open"]
    link_deal_id: StrictInt


class DealNextStepTaskReceiptOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: Literal["committed"] = "committed"
    request_key: UUID
    deal_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    actor_user_id: StrictInt
    command_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    before: DealNextStepSnapshotOut
    after: DealNextStepSnapshotOut
    task: DealNextStepTaskOut
    event_id: StrictInt
    created_at: AwareDatetime
    replayed: bool = False


class DealNextStepTaskReceiptV2Out(DealNextStepTaskReceiptOut):
    version: Literal[2] = 2
    actor: StrictStr

    @field_validator("actor")
    @classmethod
    def exact_actor(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealNextStepTaskReconcileOut(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: Literal["committed", "not_observed"]
    request_key: UUID
    receipt: DealNextStepTaskReceiptOut | None = None


class DealNextStepTaskContextV2Out(BaseModel):
    """Fresh command context and optional exact v2 receipt for one request key."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[2] = 2
    state: Literal["committed", "not_observed"]
    request_key: UUID
    deal_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    current_principal: StrictStr
    snapshot: DealNextStepSnapshotOut
    receipt: DealNextStepTaskReceiptV2Out | None = None

    @field_validator("current_principal")
    @classmethod
    def exact_current_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealNextStepSnapshotV3Out(BaseModel):
    model_config = ConfigDict(extra="forbid")

    owner_id: StrictInt | None
    funnel: StrictStr
    stage: StrictStr
    next_step: StrictStr | None
    next_step_at: StrictStr | None
    next_step_at_provenance: Literal["unknown", "not_applicable"]

    @field_validator("next_step_at", mode="before")
    @classmethod
    def exact_database_timestamp(cls, value):
        return None if value is None else _v3_opaque_naive_timestamp(value)

    @model_validator(mode="after")
    def timestamp_provenance_matches_value(self):
        expected = "not_applicable" if self.next_step_at is None else "unknown"
        if self.next_step_at_provenance != expected:
            raise ValueError("Database timestamp provenance does not match its value")
        return self


class _OpaqueNextStepReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: Literal["committed"] = "committed"
    request_key: UUID
    deal_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    actor_user_id: StrictInt
    command_hash: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")
    before: DealNextStepSnapshotV3Out
    after: DealNextStepSnapshotV3Out
    task: DealNextStepTaskOut
    event_id: StrictInt
    created_at: AwareDatetime
    replayed: bool = False
    actor: StrictStr

    @field_validator("actor")
    @classmethod
    def exact_actor(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealNextStepTaskReceiptV3Out(_OpaqueNextStepReceipt):
    version: Literal[3] = 3


class DealCardStepReceiptOut(_OpaqueNextStepReceipt):
    version: Literal[5] = 5


class _OpaqueNextStepContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: Literal["committed", "not_observed"]
    request_key: UUID
    deal_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    current_principal: StrictStr
    snapshot: DealNextStepSnapshotV3Out

    @field_validator("current_principal")
    @classmethod
    def exact_current_principal(cls, value: str) -> str:
        return _exact_persisted_app_user_principal(value)


class DealNextStepTaskContextV3Out(_OpaqueNextStepContext):
    version: Literal[3] = 3
    receipt: DealNextStepTaskReceiptV3Out | None = None


class DealCardStepContextOut(_OpaqueNextStepContext):
    version: Literal[5] = 5
    current_task_id: StrictInt | None
    current_task_fingerprint: StrictStr | None = None
    receipt: DealCardStepReceiptOut | None = None


class SalesWorkContactReceiptOut(_OpaqueNextStepReceipt):
    version: Literal[4] = 4
    contact: SalesWorkResult


class SalesWorkContactContextOut(_OpaqueNextStepContext):
    version: Literal[4] = 4
    receipt: SalesWorkContactReceiptOut | None = None


class CallOut(BaseModel):
    """Запись журнала звонков (SALES-50)."""

    model_config = ConfigDict(from_attributes=True)

    id: int
    call_id: str
    direction: str
    phone_e164: str | None = None
    did: str | None = None
    agent_ext: str | None = None
    owner: str
    owner_id: int | None = None
    counterparty_id: int | None = None
    contact_id: int | None = None
    crm_client_id: int | None = None
    deal_id: int | None = None
    status: str
    result: str | None = None
    comment: str | None = None
    recording_url: str | None = None
    started_at: datetime.datetime
    answered_at: datetime.datetime | None = None
    ended_at: datetime.datetime | None = None
    duration_sec: int | None = None
    hold_sec: int | None = None


class CallCommentCommand(BaseModel):
    """Exact opt-in note intent; an empty string clears the note without trimming."""

    model_config = ConfigDict(extra="forbid")
    version: Literal[1]
    request_key: StrictStr
    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    expected_principal: StrictStr
    expected_revision: StrictInt = Field(ge=0, le=2_147_483_647)
    comment: StrictStr = Field(max_length=1000)

    @field_validator("version", mode="before")
    @classmethod
    def strict_version(cls, value):
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value

    @field_validator("request_key")
    @classmethod
    def canonical_uuid(cls, value):
        if str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID")
        return value

    @field_validator("expected_principal")
    @classmethod
    def persisted_principal(cls, value):
        match = re.fullmatch(r"app_user:([1-9][0-9]*)", value)
        if match is None or int(match[1]) > 2_147_483_647:
            raise ValueError("A persisted application principal is required")
        return value

    @field_validator("comment")
    @classmethod
    def postgres_text(cls, value):
        if "\x00" in value:
            raise ValueError("A note cannot contain NUL")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError("A note must contain valid Unicode code points") from exc
        return value


class StrictCallCommentIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    comment_command: CallCommentCommand


class CallCommentSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    call_id: StrictInt = Field(gt=0)
    revision: StrictInt = Field(ge=0, le=2_147_483_647)
    comment: StrictStr | None


class CallCommentReceiptOut(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    status: Literal["recorded"] = "recorded"
    call_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    request_key: StrictStr
    request_hash: StrictStr
    actor: StrictStr
    created_at: AwareDatetime
    original_request: CallCommentCommand
    before: CallCommentSnapshot
    after: CallCommentSnapshot


class CallCommentContextOut(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    current_principal: StrictStr
    organization_id: StrictInt
    installation_revision: StrictInt
    current: CallCommentSnapshot
    receipt: CallCommentReceiptOut | None


class CallCommentIn(BaseModel):
    """Комментарий к звонку."""

    comment: str

    @model_validator(mode="before")
    @classmethod
    def no_strict_fallback(cls, value):
        if isinstance(value, dict) and "comment_command" in value:
            raise ValueError("A strict comment command cannot fall back to legacy")
        return value


class CallResultIn(BaseModel):
    """Итог/классификация звонка."""

    result: str


class CallDealCreationCommand(BaseModel):
    """Versioned creation intent, deliberately independent of the editable basket."""

    model_config = ConfigDict(extra="forbid")
    version: Literal[1]
    request_key: StrictStr
    organization_id: StrictInt = Field(gt=0, le=2_147_483_647)
    installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    call_token: StrictStr = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator("version", mode="before")
    @classmethod
    def strict_version(cls, value):
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value

    @field_validator("request_key")
    @classmethod
    def canonical_uuid(cls, value):
        if str(UUID(value)) != value:
            raise ValueError("request_key must be a canonical UUID")
        return value


class CallDealCreationCommandV2(CallDealCreationCommand):
    """Principal-bound intent; v1 serialization deliberately remains unchanged."""

    version: Literal[2]
    expected_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$")


class CallCreationSnapshot(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: StrictInt = Field(gt=0)
    call_id: StrictStr
    phone_e164: StrictStr | None
    owner_id: StrictInt | None
    counterparty_id: StrictInt | None
    contact_id: StrictInt | None
    deal_id: StrictInt | None


class CallCreatedDeal(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: StrictInt = Field(gt=0)
    number: StrictStr
    title: StrictStr
    counterparty: StrictStr
    counterparty_id: StrictInt | None
    branch_id: StrictInt | None
    crm_client_id: StrictInt | None
    crm_contact_id: StrictInt | None
    owner_id: StrictInt = Field(gt=0)
    owner: StrictStr
    amount: Literal["0.00"]
    stage: Literal["new"]
    funnel: Literal["new_clients"]


class CallDealCreationReceiptOut(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    call_id: StrictInt
    organization_id: StrictInt
    installation_revision: StrictInt
    request_key: StrictStr
    request_hash: StrictStr
    actor: StrictStr
    created_at: datetime.datetime
    original_call: CallCreationSnapshot
    original_result: CallCreatedDeal


class CallDealCreationReceiptV2Out(CallDealCreationReceiptOut):
    version: Literal[2] = 2


class CallDealCreationContextOut(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    organization_id: StrictInt
    installation_revision: StrictInt
    call: CallCreationSnapshot
    call_token: StrictStr
    state: Literal["not_created", "created", "link_changed"]
    receipt: CallDealCreationReceiptOut | None


class CallDealCreationContextV2Out(CallDealCreationContextOut):
    version: Literal[2] = 2
    current_principal: StrictStr = Field(pattern=r"^app_user:[1-9][0-9]*$")
    receipt: CallDealCreationReceiptOut | CallDealCreationReceiptV2Out | None


class CallLinkDealIn(BaseModel):
    """Legacy linking stays unchanged; strict creation is explicitly opted into."""

    deal_id: int | None = None
    create: bool = False
    creation_command: CallDealCreationCommand | CallDealCreationCommandV2 | None = None

    @model_validator(mode="before")
    @classmethod
    def strict_creation_presence(cls, value):
        if isinstance(value, dict) and "creation_command" in value:
            if value["creation_command"] is None or set(value) != {"create", "creation_command"} or value.get("create") is not True:
                raise ValueError("Strict creation requires only create=true and creation_command")
        return value


class TelephonyEventIn(BaseModel):
    """Валидированное событие телефонии для прямого приёма ``POST /telephony/incoming``.

    Прямой приём (fallback/тест) минует шину, поэтому валидируем строго: только известные
    поля (``extra='forbid'``) с проверенными типами — иначе недоверенное тело могло бы
    фабриковать ``CallLog`` с произвольными полями (security-review HIGH). Набор полей —
    ровно те, что читают обработчики ``calls.record_event``/``EVENT_HANDLERS``.
    """

    model_config = ConfigDict(extra="forbid")

    event_type: str = "telephony.call.incoming"
    call_id: str = Field(min_length=1)
    direction: str | None = None
    phone_e164: str | None = None
    did: str | None = None
    agent_ext: str | None = None
    status: str | None = None
    event: str | None = None
    to_ext: str | None = None
    duration_sec: int | None = None
    hold_sec: int | None = None
    recording_url: str | None = None


class BrandingOut(BaseModel):
    """Факсимиле продавца для печатных форм (счёт/договор). ``None`` — не загружено.

    ``stamp`` — печать (штамп), ``signature`` — подпись руководителя.
    """

    logo_data_url: str | None = None
    stamp_data_url: str | None = None
    signature_data_url: str | None = None


class BrandingIn(BaseModel):
    """Частичное обновление факсимиле. Каждое поле — data-URI (``data:image/...;base64,...``),
    формируется на клиенте через FileReader — сервер файлы не парсит (нет multipart).
    Обновляются ТОЛЬКО переданные (не ``None``) ключи; нужно хотя бы одно изображение."""

    logo_data_url: str | None = None
    stamp_data_url: str | None = None
    signature_data_url: str | None = None

    @model_validator(mode="after")
    def _at_least_one(self) -> "BrandingIn":
        if self.logo_data_url is None and self.stamp_data_url is None and self.signature_data_url is None:
            raise ValueError("Нужно хотя бы одно изображение")
        return self
