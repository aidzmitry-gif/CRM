"""ORM-модели модуля Sales (собственная схема ``sales.*``)."""
from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from decimal import Decimal

from sqlalchemy import (
    DDL,
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    event,
    func,
    inspect,
    select,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from modules.sales.catalog_price_models import CatalogPriceVersionRow  # noqa: F401
from modules.sales.crm_config_access import CRMConfigAccessGrantRevision  # noqa: F401
from modules.sales.crm_config_templates import CRMCardTemplateVersion  # noqa: F401
from modules.sales.invoice_notifications import InvoiceNotification  # noqa: F401
from modules.sales.mail_models import EmailAttempt, OutgoingEmail  # noqa: F401


def _naive_utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class CrmClient(Base):
    """Independent CRM relationship; never grants write access to shared MDM."""

    __tablename__ = "crm_client"
    __table_args__ = (
        UniqueConstraint("owner_id", "request_key", name="uq_crm_client_owner_request"),
        UniqueConstraint("owner_id", "name_key", name="uq_crm_client_owner_name"),
        UniqueConstraint("owner_id", "unp", name="uq_crm_client_owner_unp"),
        {"schema": "sales"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(255))
    name_key: Mapped[str] = mapped_column(String(1024))
    unp: Mapped[str | None] = mapped_column(String(9))
    owner_id: Mapped[int] = mapped_column(index=True)  # Same employee identity as Deal.owner_id.
    counterparty_id: Mapped[int | None] = mapped_column(ForeignKey("counterparty.id"))
    request_key: Mapped[str] = mapped_column(String(64))
    request_hash: Mapped[str] = mapped_column(String(64))
    created_by: Mapped[str] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class CrmClientContact(Base):
    __tablename__ = "crm_client_contact"
    __table_args__ = (
        UniqueConstraint("crm_client_id", "request_key", name="uq_crm_contact_request"),
        UniqueConstraint("crm_client_id", "contact_key", name="uq_crm_contact_exact"),
        Index("uq_crm_contact_primary", "crm_client_id", unique=True,
              postgresql_where=text("is_primary"), sqlite_where=text("is_primary")),
        {"schema": "sales"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    crm_client_id: Mapped[int] = mapped_column(ForeignKey("sales.crm_client.id"), index=True)
    full_name: Mapped[str] = mapped_column(String(255))
    phone: Mapped[str | None] = mapped_column(String(64))
    email: Mapped[str | None] = mapped_column(String(255))
    is_primary: Mapped[bool] = mapped_column(default=False, server_default="false")
    contact_key: Mapped[str] = mapped_column(String(64))
    request_key: Mapped[str] = mapped_column(String(64))
    request_hash: Mapped[str] = mapped_column(String(64))


class Deal(Base):
    """Сделка CRM."""

    __tablename__ = "deal"
    __table_args__ = (
        CheckConstraint(
            "catalog_price_currency IS NULL OR (length(catalog_price_currency) = 3 "
            "AND (catalog_price_currency COLLATE \"C\") ~ '^[A-Z]{3}$')",
            name="catalog_price_currency_ascii",
        ).ddl_if(dialect="postgresql"),
        CheckConstraint(
            "catalog_price_currency IS NULL OR catalog_price_currency GLOB '[A-Z][A-Z][A-Z]'",
            name="catalog_price_currency_ascii",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint("win_generation IS NULL OR win_generation >= 0",
                        name="deal_win_generation_nonnegative"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    number: Mapped[str] = mapped_column(String(64), unique=True)
    title: Mapped[str] = mapped_column(String(255))
    counterparty: Mapped[str] = mapped_column(String(255))
    # Shared-kernel soft references; legacy text remains the original display label.
    counterparty_id: Mapped[int | None] = mapped_column(index=True)
    branch_id: Mapped[int | None] = mapped_column(index=True)
    crm_client_id: Mapped[int | None] = mapped_column(ForeignKey("sales.crm_client.id"), index=True)
    crm_contact_id: Mapped[int | None] = mapped_column()
    amount: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("0"), server_default="0")
    # Catalog selection preference only; never changes the meaning of amount.
    catalog_price_currency: Mapped[str | None] = mapped_column(
        String(3), ForeignKey("ref_currency.code", name="fk_sales_deal_catalog_price_currency"),
        nullable=True,
    )
    priority: Mapped[str] = mapped_column(String(32), default="Средний", server_default="Средний")
    stage: Mapped[str] = mapped_column(String(32), default="new", server_default="new")
    # NULL means pre-0220 legacy; admission advances it atomically from logical zero.
    win_generation: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    owner: Mapped[str] = mapped_column(String(128), default="", server_default="")
    # Soft reference to hr.employee.  It is the only trustworthy key for a
    # per-employee visibility decision; ``owner`` remains legacy display text.
    owner_id: Mapped[int | None] = mapped_column(index=True)
    next_step: Mapped[str | None] = mapped_column(String(128))
    # Дата+время следующего шага (открытый хвост с круга 2) — next_step остаётся текстом-описанием.
    next_step_at: Mapped[datetime | None] = mapped_column(DateTime)
    deal_date: Mapped[str | None] = mapped_column(String(32))
    closed_date: Mapped[str | None] = mapped_column(String(32))
    focus: Mapped[bool] = mapped_column(default=False)
    starred: Mapped[bool] = mapped_column(default=False)
    # SALES-44: прогноз — вероятность (0..100) и ожидаемая дата закрытия
    probability: Mapped[int | None] = mapped_column()
    expected_close_date: Mapped[str | None] = mapped_column(String(32))
    # SALES-43: возраст в стадии и цикл сделки
    created_at: Mapped[datetime] = mapped_column(DateTime, default=_naive_utc_now, server_default=func.now())
    stage_changed_at: Mapped[datetime] = mapped_column(DateTime, default=_naive_utc_now, server_default=func.now())
    # SALES-40: причина отказа (код из справочника loss_reason) и комментарий
    lost_reason_code: Mapped[str | None] = mapped_column(String(128))
    lost_comment: Mapped[str | None] = mapped_column(String(2000))
    # Мульти-воронки: код воронки (sales.stage.funnel), дефолт — «новые клиенты».
    funnel: Mapped[str] = mapped_column(
        String(32), default="new_clients", server_default="new_clients"
    )
    # Крайняя дата отгрузки клиенту + штрафные санкции за опоздание (условие сделки). Дата уходит
    # сигналом в закупки (``sales.deal.ship_deadline.set``). Дата — строка (как остальные даты
    # сделки); штраф гибрид: ставка %/день просрочки + потолок % от суммы + свободное примечание.
    ship_deadline: Mapped[str | None] = mapped_column(String(32))
    penalty_rate_pct: Mapped[Decimal | None] = mapped_column(Numeric(6, 2))
    penalty_cap_pct: Mapped[Decimal | None] = mapped_column(Numeric(6, 2))
    penalty_terms: Mapped[str | None] = mapped_column(String(512))


class KpiTarget(Base):
    """Цель (план) показателя «План на сегодня». icon/tone — подсказки для UI."""

    __tablename__ = "kpi_target"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(String(32), unique=True)
    title: Mapped[str] = mapped_column(String(128))
    target: Mapped[Decimal] = mapped_column(Numeric(14, 2))
    unit: Mapped[str] = mapped_column(String(16), default="count", server_default="count")
    icon: Mapped[str] = mapped_column(String(16))
    tone: Mapped[str] = mapped_column(String(16))
    sort_order: Mapped[int] = mapped_column(default=0, server_default="0")


class Activity(Base):
    """Факт активности (звонок, обработка заявки, отгрузка) за дату.

    ``value`` — вклад в показатель: 1 для счётных метрик, сумма для денежных.
    """

    __tablename__ = "activity"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    kpi_key: Mapped[str] = mapped_column(String(32))
    owner: Mapped[str] = mapped_column(String(128), default="", server_default="")
    owner_id: Mapped[int | None] = mapped_column()  # SALES-47: мягкая ссылка на hr.employee
    value: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("1"), server_default="1")
    date: Mapped[date] = mapped_column(Date)


class DealItem(Base):
    """Позиция номенклатуры в сделке — ссылка на shared-kernel SKU (§2.4).

    Жёсткий cross-schema FK на ``sku`` не ставим (sku в общем ядре); связь
    разрешается на чтении join-ом в эндпоинте.
    """

    __tablename__ = "deal_item"
    __table_args__ = (
        CheckConstraint("unit_price >= 0", name="unit_price_nonnegative"),
        CheckConstraint(
            "(catalog_price_version_id IS NULL AND catalog_price_selected_on IS NULL) "
            "OR (catalog_price_version_id IS NOT NULL AND catalog_price_selected_on IS NOT NULL)",
            name="deal_item_catalog_selection_pair",
        ),
        CheckConstraint(
            "catalog_price_version_id IS NULL OR unit_price IS NULL",
            name="deal_item_catalog_selection_no_net_price",
        ),
        UniqueConstraint("source_ref", name="uq_deal_item_source_ref"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    # Nullable for locally created lines; imported Bitrix rows retain their stable source ID.
    source_ref: Mapped[str | None] = mapped_column(String(128))
    sku_id: Mapped[int] = mapped_column()
    qty: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("1"), server_default="1")
    # Confirmed net unit price for this line; NULL requires explicit pricing.
    unit_price: Mapped[Decimal | None] = mapped_column(Numeric(14, 2))
    catalog_price_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("sales.catalog_price_version.id"), nullable=True,
    )
    catalog_price_selected_on: Mapped[date | None] = mapped_column(Date, nullable=True)
    # Frozen receipt-bound source choice; selection is a draft and reserves no stock.
    origin_selection: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True)


class DealItemRequest(Base):
    """Durable append receipt; item deletion must not reopen the request key."""
    __tablename__ = "deal_item_request"
    __table_args__ = {"schema": "sales"}

    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), index=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    result: Mapped[dict] = mapped_column(JSON)
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def reject_item_request_change(*args):
    raise ValueError("Item append receipt is immutable")


event.listen(DealItemRequest, "before_update", reject_item_request_change)
event.listen(DealItemRequest, "before_delete", reject_item_request_change)


class DealDocument(Base):
    """Документ сделки — счёт / договор / заказ — с локальным lifecycle ERP.

    ``status`` отражает этап (sales-9..11): кнопки в карточке меняют состояние.
    ``posted`` означает выпуск в ERP; договор проходит ветку согласования.
    ``onec_ref`` заполняется только проверенным исходящим адаптером и сам по
    себе не является подтверждением внешнего сопоставления.
    """

    __tablename__ = "deal_document"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    kind: Mapped[str] = mapped_column(String(32))  # invoice | contract | order
    number: Mapped[str] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(32), default="draft", server_default="draft")
    onec_ref: Mapped[str | None] = mapped_column(String(64))
    amount: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("0"), server_default="0")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    posted_at: Mapped[datetime | None] = mapped_column(DateTime)
    # SALES-51: резерв под счёт/заказ + срок действия счёта (valid_until = +AIOS_INVOICE_VALID_DAYS дн.).
    # reserve_status: none → reserved → consumed (отгрузка) | released (истёк/снят).
    # Explicit on-order invoices issue as unreserved without changing stock.
    valid_until: Mapped[date | None] = mapped_column(Date)
    reserve_status: Mapped[str] = mapped_column(String(16), default="none", server_default="none")
    reserved_at: Mapped[datetime | None] = mapped_column(DateTime)
    reminded_at: Mapped[datetime | None] = mapped_column(DateTime)
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime)
    # SALES-53: договор по шаблону — ссылка на шаблон + согласованные условия. terms_json
    # хранит и реквизиты покупателя по УНП (registry.lookup), чтобы не править shared-схему
    # Counterparty (адрес/директор там не хранятся).
    template_id: Mapped[int | None] = mapped_column()
    payment_terms: Mapped[str | None] = mapped_column(String(255))
    delivery_terms: Mapped[str | None] = mapped_column(String(255))
    terms_json: Mapped[dict | None] = mapped_column(JSON)
    # One row is one document version. A replacement never inherits payment state.
    version: Mapped[int] = mapped_column(default=1, server_default="1")
    supersedes_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal_document.id"))
    superseded_by_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal_document.id"))
    replacement_reason: Mapped[str | None] = mapped_column(String(500))
    request_key: Mapped[str | None] = mapped_column(String(64), unique=True)
    request_hash: Mapped[str | None] = mapped_column(String(64))
    snapshot_json: Mapped[dict | None] = mapped_column(JSON)

    @property
    def currency(self) -> str | None:
        snapshot = self.snapshot_json
        value = snapshot.get("currency") if isinstance(snapshot, dict) else None
        return value if isinstance(value, str) and value else None
    original_html: Mapped[str | None] = mapped_column(Text)
    content_sha256: Mapped[str | None] = mapped_column(String(64))
    issued_at: Mapped[datetime | None] = mapped_column(DateTime)
    issued_by: Mapped[str | None] = mapped_column(String(200))

    @property
    def contract_invoice(self) -> dict[str, int] | None:
        if self.kind != "contract":
            return None
        terms = self.snapshot_json.get("terms") if self.snapshot_json is not None else self.terms_json
        return terms.get("contract_invoice") if isinstance(terms, dict) else None

    @property
    def contract_date(self) -> str | None:
        if self.kind != "contract":
            return None
        terms = self.snapshot_json.get("terms") if self.snapshot_json is not None else self.terms_json
        value = terms.get("contract_date") if isinstance(terms, dict) else None
        if not isinstance(value, str):
            return None
        try:
            return value if date.fromisoformat(value).isoformat() == value else None
        except ValueError:
            return None

    @property
    def reserve_mode(self) -> str:
        # A captured original owns its mode. Legacy originals without this field
        # are always stock, even if mutable draft terms are subsequently changed.
        if self.snapshot_json is not None:
            return self.snapshot_json.get("reserve_mode", "stock")
        if self.issued_at or self.original_html or self.status in {"posted", "paid", "cancelled"}:
            return "stock"
        return (self.terms_json or {}).get("reserve_mode", "stock")

    @property
    def original_state(self) -> str:
        if self.issued_at and self.original_html:
            return "issued"
        if self.original_html:
            return "approval_copy"
        if self.status in {"posted", "paid", "cancelled"}:
            return "legacy_unavailable"
        return "draft"



class DocumentPackage(Base):
    """Prepared outgoing package pinned to two immutable document IDs."""

    __tablename__ = "document_package"
    __table_args__ = (
        UniqueConstraint("invoice_id", "contract_id", name="uq_document_package_versions"),
        {"schema": "sales"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    invoice_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"))
    contract_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"))
    original_html: Mapped[str] = mapped_column(Text)
    content_sha256: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    created_by: Mapped[str] = mapped_column(String(128))



class ContractTemplate(Base):
    """Шаблон договора (SALES-53). ``body`` — текст с плейсхолдерами ``{{...}}``
    (``{{seller.name}}``, ``{{buyer.unp}}``, ``{{items}}``, ``{{payment_terms}}`` …)."""

    __tablename__ = "contract_template"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    code: Mapped[str] = mapped_column(String(64), unique=True)
    name: Mapped[str] = mapped_column(String(255))
    body: Mapped[str] = mapped_column(Text)
    is_active: Mapped[bool] = mapped_column(default=True, server_default="1")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class Message(Base):
    """Сообщение по сделке — омниканальная история переписки (часть 10, sales-16).

    ``channel`` — канал (whatsapp/telegram/email/phone/viber), ``direction`` —
    входящее от клиента (``in``) или исходящее от менеджера (``out``).
    """

    __tablename__ = "message"
    __table_args__ = (UniqueConstraint("deal_id", "request_key", name="uq_message_deal_request"), {"schema": "sales"})

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    channel: Mapped[str] = mapped_column(String(16))  # whatsapp|telegram|email|phone|viber
    direction: Mapped[str] = mapped_column(String(8), default="out", server_default="out")  # in|out
    author: Mapped[str] = mapped_column(String(128), default="", server_default="")
    text: Mapped[str] = mapped_column(Text)
    request_key: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    read_at: Mapped[datetime | None] = mapped_column(DateTime)  # SALES-49: когда прочитано (входящее)


class PriceQuote(Base):
    """Котировка цены SKU клиенту — история цен и минимальная цена (часть 10, sales-22).

    Накапливает предложенные цены по (``sku_code``, ``counterparty``); из истории
    считаются последняя и минимальная цена, отдаваемая клиенту.
    """

    __tablename__ = "price_quote"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    sku_code: Mapped[str] = mapped_column(String(64))
    counterparty: Mapped[str] = mapped_column(String(255), default="", server_default="")
    price: Mapped[Decimal] = mapped_column(Numeric(14, 2))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class PriceQuoteRequest(Base):
    """Immutable acknowledgement retained independently of the price history row."""

    __tablename__ = "price_quote_request"
    __table_args__ = {"schema": "sales"}
    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    result: Mapped[dict] = mapped_column(JSON)
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def reject_price_request_change(*args):
    raise ValueError("Price quote receipt is immutable")


event.listen(PriceQuoteRequest, "before_update", reject_price_request_change)
event.listen(PriceQuoteRequest, "before_delete", reject_price_request_change)


class LossReason(Base):
    """Справочник причин отказа по сделке (SALES-40)."""

    __tablename__ = "loss_reason"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    code: Mapped[str] = mapped_column(String(32), unique=True)
    title: Mapped[str] = mapped_column(String(128))
    sort_order: Mapped[int] = mapped_column(default=0, server_default="0")
    active: Mapped[bool] = mapped_column(default=True)


class Stage(Base):
    """Стадия воронки — редактируемый справочник (Сделки 2.0, редактор стадий).

    Источник истины доски/группировки, когда таблица заполнена; иначе код падает на канон
    ``stages.py`` (fallback). ``code`` = значение ``Deal.stage``. ``kind`` — тип стадии:
    ``normal`` | ``won`` (успех) | ``cond_lost`` (условный отказ, реанимируемый) | ``lost``
    (отказ, терминал). ``probability`` — дефолтная вероятность закрытия (0..100, SALES-44).
    """

    __tablename__ = "stage"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    code: Mapped[str] = mapped_column(String(32), unique=True)
    title: Mapped[str] = mapped_column(String(128))
    description: Mapped[str] = mapped_column(Text, default="", server_default="")
    sort_order: Mapped[int] = mapped_column(default=0, server_default="0")
    probability: Mapped[int] = mapped_column(default=0, server_default="0")
    kind: Mapped[str] = mapped_column(String(16), default="normal", server_default="normal")
    color: Mapped[str] = mapped_column(String(16), default="#64748B", server_default="#64748B")
    is_active: Mapped[bool] = mapped_column(default=True, server_default="true")
    # Воронка-владелец стадии (мульти-воронки: new_clients / repeat_clients и т.п.).
    funnel: Mapped[str] = mapped_column(
        String(32), default="new_clients", server_default="new_clients"
    )


class CrmOrganizationStage(Base):
    """Stable owner and retirement marker for an additional CRM stage."""

    __tablename__ = "crm_organization_stage"
    __table_args__ = (
        CheckConstraint("code LIKE 'crmorg-%'", name="organization_stage_namespace"),
        {"schema": "sales"},
    )

    code: Mapped[str] = mapped_column(ForeignKey("sales.stage.code"), primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"), index=True)
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DealStageEvent(Base):
    """История смены стадий сделки (SALES-43): из стадии → в стадию, кто и когда."""

    __tablename__ = "deal_stage_event"
    __table_args__ = (
        UniqueConstraint("source_ref", name="uq_deal_stage_event_source_ref"),
        Index("uq_deal_stage_event_win_intent_key", "win_intent_key", unique=True),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    # Nullable for local events; imported Bitrix history keeps its stable source ID.
    source_ref: Mapped[str | None] = mapped_column(String(128))
    # Optional lineage for a future opt-in win intent; unrelated to imported source_ref.
    win_intent_key: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("sales.deal_win_intent.request_key",
                               name="fk_deal_stage_event_win_intent")
    )
    # PostgreSQL assigns this only to tagged rows; SQLite keeps it NULL.
    born_root_xid: Mapped[int | None] = mapped_column(BigInteger)
    source_stage_id: Mapped[str | None] = mapped_column(String(128))
    source_category_id: Mapped[str | None] = mapped_column(String(32))
    source_type_id: Mapped[int | None] = mapped_column()
    source_semantic_id: Mapped[str | None] = mapped_column(String(8))
    from_stage: Mapped[str | None] = mapped_column(String(32))
    to_stage: Mapped[str] = mapped_column(String(32))
    changed_by: Mapped[str] = mapped_column(String(128), default="", server_default="")
    changed_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class DealWinReceipt(Base):
    """Durable exact-command acknowledgement committed with stage history and outbox."""

    __tablename__ = "deal_win_receipt"
    __table_args__ = {"schema": "sales"}

    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), nullable=False)
    actor_subject: Mapped[str] = mapped_column(String(64), nullable=False)
    command_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    command: Mapped[dict] = mapped_column(JSON, nullable=False)
    from_funnel: Mapped[str] = mapped_column(String(32), nullable=False)
    from_stage: Mapped[str] = mapped_column(String(32), nullable=False)
    to_stage: Mapped[str] = mapped_column(String(32), nullable=False)
    closed_date: Mapped[str] = mapped_column(String(10), nullable=False)
    stage_event_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal_stage_event.id"), unique=True, nullable=False,
    )
    born_root_xid: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def reject_win_receipt_change(*args):
    raise ValueError("Win receipt is immutable")


event.listen(DealWinReceipt, "before_update", reject_win_receipt_change)
event.listen(DealWinReceipt, "before_delete", reject_win_receipt_change)


class DealNextStepTaskReceipt(Base):
    """Immutable acknowledgement for the atomic next-step plus owner-task command."""

    __tablename__ = "deal_next_step_task_receipt"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_next_step_task_receipt_task"),
        UniqueConstraint("event_id", name="uq_next_step_task_receipt_event"),
        CheckConstraint("length(request_key) = 36", name="next_step_receipt_key_length"),
        CheckConstraint("deal_id > 0 AND organization_id > 0 AND actor_user_id > 0",
                        name="next_step_receipt_ids_positive"),
        CheckConstraint("installation_revision > 0", name="next_step_receipt_revision_positive"),
        CheckConstraint("length(command_hash) = 64", name="next_step_receipt_hash_length"),
        {"schema": "sales"},
    )

    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), nullable=False)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"), nullable=False)
    installation_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"), nullable=False)
    command_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    command: Mapped[dict] = mapped_column(JSON, nullable=False)
    original_result: Mapped[dict] = mapped_column(JSON, nullable=False)
    task_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_task.id"), nullable=False)
    event_id: Mapped[int] = mapped_column(ForeignKey("outbox_event.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def reject_next_step_task_receipt_change(*args):
    raise ValueError("Next-step task receipt is immutable")


event.listen(DealNextStepTaskReceipt, "before_update", reject_next_step_task_receipt_change)
event.listen(DealNextStepTaskReceipt, "before_delete", reject_next_step_task_receipt_change)


class SalesWorkContactReversal(Base):
    """An immutable undo marker tied to the original authenticated contact."""

    __tablename__ = "work_contact_reversal"
    __table_args__ = (
        CheckConstraint("restored_draft_revision >= 3", name="work_contact_reversal_revision"),
        {"schema": "sales"},
    )

    request_key: Mapped[str] = mapped_column(
        String(36), ForeignKey("sales.deal_next_step_task_receipt.request_key"), primary_key=True,
    )
    undone_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    restored_draft_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)


event.listen(SalesWorkContactReversal, "before_update", reject_next_step_task_receipt_change)
event.listen(SalesWorkContactReversal, "before_delete", reject_next_step_task_receipt_change)


class DealTaskCreateReceipt(Base):
    """Immutable idempotency receipt for an ordinary deal-task creation command."""

    __tablename__ = "deal_task_create_receipt"
    __table_args__ = (
        UniqueConstraint("task_id", name="uq_deal_task_create_receipt_task"),
        UniqueConstraint("link_id", name="uq_deal_task_create_receipt_link"),
        UniqueConstraint("event_id", name="uq_deal_task_create_receipt_event"),
        CheckConstraint("length(request_key) = 36", name="deal_task_create_key_length"),
        CheckConstraint(
            "deal_id > 0 AND organization_id > 0 AND actor_user_id > 0",
            name="deal_task_create_ids_positive",
        ),
        CheckConstraint("installation_revision > 0", name="deal_task_create_revision_positive"),
        CheckConstraint("length(command_hash) = 64", name="deal_task_create_hash_length"),
        CheckConstraint(
            "expected_principal = 'app_user:' || CAST(actor_user_id AS VARCHAR)",
            name="deal_task_create_principal_actor",
        ),
        {"schema": "sales"},
    )

    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    deal_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal.id", name="fk_deal_task_create_deal"), nullable=False,
    )
    organization_id: Mapped[int] = mapped_column(
        ForeignKey("accounting.organization.id", name="fk_deal_task_create_organization"), nullable=False,
    )
    installation_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    actor_user_id: Mapped[int] = mapped_column(
        ForeignKey("app_user.id", name="fk_deal_task_create_actor"), nullable=False,
    )
    expected_principal: Mapped[str] = mapped_column(String(64), nullable=False)
    command_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    command: Mapped[dict] = mapped_column(JSON, nullable=False)
    original_result: Mapped[dict] = mapped_column(JSON, nullable=False)
    task_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal_task.id", name="fk_deal_task_create_task"), nullable=False,
    )
    link_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal_task_crm_link.id", name="fk_deal_task_create_link"), nullable=False,
    )
    event_id: Mapped[int] = mapped_column(
        ForeignKey("outbox_event.id", name="fk_deal_task_create_event"), nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def reject_deal_task_create_receipt_change(*args):
    raise ValueError("Deal task create receipt is immutable")


event.listen(DealTaskCreateReceipt, "before_update", reject_deal_task_create_receipt_change)
event.listen(DealTaskCreateReceipt, "before_delete", reject_deal_task_create_receipt_change)


class DealWinIntent(Base):
    """Immutable command, with a guarded terminal/ack projection for discovery."""

    __tablename__ = "deal_win_intent"
    __table_args__ = (
        CheckConstraint("expected_generation BETWEEN 0 AND 9223372036854775805 "
                        "AND reserved_generation = expected_generation + 1",
                        name="deal_win_intent_epoch"),
        CheckConstraint("state IN ('pending', 'committed', 'cancelled')",
                        name="deal_win_intent_state"),
        CheckConstraint("NOT acknowledged OR state <> 'pending'", name="deal_win_intent_ack"),
        Index("uq_deal_win_intent_pending", "deal_id", unique=True,
              postgresql_where=text("state = 'pending'"), sqlite_where=text("state = 'pending'")),
        Index("uq_deal_win_intent_unacknowledged", "deal_id", "actor_subject", unique=True,
              postgresql_where=text("NOT acknowledged"), sqlite_where=text("NOT acknowledged")),
        {"schema": "sales"},
    )

    request_key: Mapped[str] = mapped_column(String(36), primary_key=True)
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), nullable=False)
    actor_subject: Mapped[str] = mapped_column(String(64), nullable=False)
    command: Mapped[dict] = mapped_column(JSON, nullable=False)
    command_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    expected_funnel: Mapped[str] = mapped_column(String(32), nullable=False)
    expected_stage: Mapped[str] = mapped_column(String(32), nullable=False)
    expected_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reserved_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False, default="pending", server_default="pending")
    acknowledged: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="false")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class DealWinIntentResolution(Base):
    """One immutable committed/cancelled result; commit binds an exact 0219 receipt."""

    __tablename__ = "deal_win_intent_resolution"
    __table_args__ = (
        CheckConstraint("action IN ('committed', 'cancelled')", name="deal_win_resolution_action"),
        CheckConstraint("(action = 'committed' AND win_receipt_key IS NOT NULL "
                        "AND win_receipt_key = intent_key) OR "
                        "(action = 'cancelled' AND win_receipt_key IS NULL)",
                        name="deal_win_resolution_receipt"),
        {"schema": "sales"},
    )

    intent_key: Mapped[str] = mapped_column(ForeignKey("sales.deal_win_intent.request_key"), primary_key=True)
    action: Mapped[str] = mapped_column(String(16), nullable=False)
    actor_subject: Mapped[str] = mapped_column(String(64), nullable=False)
    command_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    win_receipt_key: Mapped[str | None] = mapped_column(
        ForeignKey("sales.deal_win_receipt.request_key"), unique=True,
    )
    born_root_xid: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def _win_intent_hash(command: dict) -> str:
    raw = json.dumps(command, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


@event.listens_for(Deal, "before_insert")
def guard_deal_win_generation_insert(_mapper, _connection, row):
    if row.win_generation is not None:
        raise ValueError("Win generation must start NULL")


@event.listens_for(Deal, "before_update")
def guard_deal_win_generation_update(_mapper, _connection, row):
    if inspect(row).attrs.win_generation.history.has_changes():
        raise ValueError("Win generation is advanced only by a reserved intent")


@event.listens_for(Deal, "before_delete")
def guard_deal_win_generation_delete(_mapper, _connection, row):
    if row.win_generation is not None:
        raise ValueError("Used win generation cannot be deleted")


@event.listens_for(DealWinIntent, "before_insert")
def guard_win_intent_insert(_mapper, connection, row):
    command = {"deal_id": row.deal_id, "version": 1, "request_key": row.request_key,
               "expected_funnel": row.expected_funnel, "expected_stage": row.expected_stage}
    deal = connection.execute(select(Deal.funnel, Deal.stage, Deal.win_generation).where(
        Deal.id == row.deal_id)).one_or_none()
    if (row.state != "pending" or row.acknowledged or not row.actor_subject
            or row.expected_generation < 0 or row.expected_generation > 9223372036854775805
            or row.reserved_generation != row.expected_generation + 1
            or row.command != command or row.command_hash != _win_intent_hash(command)
            or deal is None or (deal.funnel, deal.stage) != (row.expected_funnel, row.expected_stage)
            or (deal.win_generation or 0) != row.expected_generation):
        raise ValueError("Win intent requires a current exact reserved command")


@event.listens_for(DealWinIntent, "before_update")
def guard_win_intent_update(_mapper, connection, row):
    state = inspect(row)
    changed = {a.key for a in state.attrs if a.history.has_changes()}
    if not changed or changed - {"state", "acknowledged"}:
        raise ValueError("Win intent command is immutable")
    if "state" in changed:
        resolution = connection.execute(select(DealWinIntentResolution.action).where(
            DealWinIntentResolution.intent_key == row.request_key)).scalar_one_or_none()
        generation = connection.scalar(select(Deal.win_generation).where(Deal.id == row.deal_id))
        if (changed != {"state"} or state.attrs.state.history.deleted != ["pending"]
                or row.state not in {"committed", "cancelled"} or resolution != row.state
                or generation != row.reserved_generation + 1):
            raise ValueError("Win intent terminal state requires its exact resolution")
    else:
        if (state.attrs.acknowledged.history.deleted != [False]
                or row.acknowledged is not True or row.state not in {"committed", "cancelled"}):
            raise ValueError("Win intent acknowledgement requires a terminal result")


@event.listens_for(DealWinIntent, "before_delete")
def guard_win_intent_delete(*_args):
    raise ValueError("Win intent cannot be deleted")


@event.listens_for(DealWinIntentResolution, "before_insert")
def guard_win_intent_resolution_insert(_mapper, connection, row):
    intent = connection.execute(select(DealWinIntent.__table__).where(
        DealWinIntent.request_key == row.intent_key)).mappings().one_or_none()
    if (intent is None or intent["state"] != "pending" or row.action not in {"committed", "cancelled"}
            or row.actor_subject != intent["actor_subject"] or row.command_hash != intent["command_hash"]):
        raise ValueError("Win resolution does not match its pending intent")
    generation = connection.scalar(select(Deal.win_generation).where(Deal.id == intent["deal_id"]))
    if generation != intent["reserved_generation"]:
        raise ValueError("Win resolution requires the exact reserved generation")
    receipt = connection.execute(select(DealWinReceipt.__table__).where(
        DealWinReceipt.request_key == row.intent_key)).mappings().one_or_none()
    if row.action == "cancelled":
        if row.win_receipt_key is not None or receipt is not None:
            raise ValueError("Cancelled intent cannot bind a win receipt")
    elif (row.win_receipt_key != row.intent_key or receipt is None
          or receipt["deal_id"] != intent["deal_id"] or receipt["actor_subject"] != intent["actor_subject"]
          or receipt["command_hash"] != intent["command_hash"] or receipt["command"] != intent["command"]
          or (receipt["from_funnel"], receipt["from_stage"]) !=
          (intent["expected_funnel"], intent["expected_stage"])):
        raise ValueError("Committed intent requires its exact win receipt")
    else:
        stage_event = connection.execute(select(DealStageEvent.__table__).where(
            DealStageEvent.id == receipt["stage_event_id"])).mappings().one_or_none()
        if (stage_event is None or stage_event["deal_id"] != intent["deal_id"]
                or stage_event["from_stage"] != intent["expected_stage"]
                or stage_event["to_stage"] != receipt["to_stage"]):
            raise ValueError("Committed intent requires its exact stage event")


event.listen(DealWinIntentResolution, "before_update", reject_win_receipt_change)
event.listen(DealWinIntentResolution, "before_delete", reject_win_receipt_change)


class CrmTimelineComment(Base):
    """Bitrix or local timeline comment linked to exactly one CRM owner.

    Deal and lead references are database-enforced. A source reference is
    unique across owner types, while local comments may leave it null.
    """

    __tablename__ = "crm_timeline_comment"
    __table_args__ = (
        UniqueConstraint("source_ref", name="uq_crm_timeline_comment_source_ref"),
        CheckConstraint(
            "(entity_type = 'deal' AND deal_id IS NOT NULL AND lead_id IS NULL) "
            "OR (entity_type = 'lead' AND lead_id IS NOT NULL AND deal_id IS NULL)",
            name="crm_timeline_comment_owner",
        ),
        Index("ix_crm_timeline_comment_deal_time", "deal_id", "created_at"),
        Index("ix_crm_timeline_comment_lead_time", "lead_id", "created_at"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(16))
    deal_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal.id"))
    lead_id: Mapped[int | None] = mapped_column(ForeignKey("leads.lead.id"))
    source_ref: Mapped[str | None] = mapped_column(String(128))
    source_entity_id: Mapped[str | None] = mapped_column(String(64))
    author_source_id: Mapped[str | None] = mapped_column(String(64))
    author_display: Mapped[str] = mapped_column(String(128), default="", server_default="")
    body: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class CrmTimelineAttachment(Base):
    """Durable content-addressed binary attached to an imported timeline comment."""

    __tablename__ = "crm_timeline_attachment"
    __table_args__ = (
        UniqueConstraint("source_ref", name="uq_crm_timeline_attachment_source_ref"),
        CheckConstraint(
            "size_bytes >= 0 AND size_bytes <= 2147483648",
            name="ck_crm_timeline_attachment_size",
        ),
        CheckConstraint("length(sha256) = 64", name="ck_crm_timeline_attachment_sha256_length"),
        CheckConstraint("length(source_ref) > 0", name="ck_crm_timeline_attachment_source_ref"),
        Index("ix_crm_timeline_attachment_comment", "comment_id"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    # Deliberately no ON DELETE CASCADE: comment cleanup must not silently erase
    # the database reference to a retained historical source file.
    comment_id: Mapped[int] = mapped_column(ForeignKey("sales.crm_timeline_comment.id"))
    source_ref: Mapped[str] = mapped_column(String(255), nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    filename: Mapped[str] = mapped_column(String(512), nullable=False)
    content_type: Mapped[str] = mapped_column(String(255), nullable=False)
    storage_path: Mapped[str] = mapped_column(String(512), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class DealTask(Base):
    """Задача по сделке (SALES-41): что сделать, ответственный, дедлайн, статус.

    ``assignee_id`` — мягкая ссылка на ``hr.employee`` (без cross-schema FK). Просрочка
    вычисляется на лету: ``status == open`` и ``due_at < now``."""

    __tablename__ = "deal_task"
    __table_args__ = (
        UniqueConstraint("source_ref", name="uq_deal_task_source_ref"),
        UniqueConstraint("id", "deal_id", name="uq_deal_task_id_deal_id"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    deal_id: Mapped[int | None] = mapped_column(
        ForeignKey("sales.deal.id"), nullable=True
    )
    title: Mapped[str] = mapped_column(String(255))
    kind: Mapped[str] = mapped_column(String(16), default="other", server_default="other")
    description: Mapped[str | None] = mapped_column(Text)
    description_in_bbcode: Mapped[bool | None] = mapped_column(Boolean)
    source_responsible_id: Mapped[str | None] = mapped_column(String(64))
    source_status_code: Mapped[str | None] = mapped_column(String(16))
    assignee_id: Mapped[int | None] = mapped_column()
    due_at: Mapped[datetime | None] = mapped_column(DateTime)
    status: Mapped[str] = mapped_column(String(16), default="open", server_default="open")
    result: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    done_at: Mapped[datetime | None] = mapped_column(DateTime)
    source_ref: Mapped[str | None] = mapped_column(String(128))


class DealTaskPlan(Base):
    """The expected result and participants of a native task."""

    __tablename__ = "deal_task_plan"
    __table_args__ = {"schema": "sales"}

    task_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_task.id", ondelete="CASCADE"), primary_key=True)
    details: Mapped[dict] = mapped_column(JSON)


class DealTaskCrmLink(Base):
    """A source task's ordered CRM bindings, including resolved ERP leads."""

    __tablename__ = "deal_task_crm_link"
    __table_args__ = (
        UniqueConstraint("task_id", "ordinal", name="uq_deal_task_crm_link_task_ordinal"),
        CheckConstraint(
            "lead_id IS NULL OR (entity_type IS NOT NULL AND entity_type = 'L' AND deal_id IS NULL)",
            name="lead_target",
        ),
        Index("ix_sales_deal_task_crm_link_lead_id", "lead_id"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    task_id: Mapped[int] = mapped_column(
        ForeignKey("sales.deal_task.id"), nullable=False
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    # Preserve the source binding verbatim; its shape is parsed by a later importer slice.
    raw_binding: Mapped[str | None] = mapped_column(Text)
    entity_type: Mapped[str | None] = mapped_column(String(32))
    source_id: Mapped[str | None] = mapped_column(String(64))
    deal_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal.id"))
    lead_id: Mapped[int | None] = mapped_column(ForeignKey("leads.lead.id"))


class DealMeetingStep(Base):
    """Task currently supplying the deal's next step, independent of its display text."""

    __tablename__ = "deal_meeting_step"
    __table_args__ = (
        ForeignKeyConstraint(
            ("task_id", "deal_id"), ("sales.deal_task.id", "sales.deal_task.deal_id"),
            name="fk_deal_meeting_step_task_deal", ondelete="CASCADE",
        ),
        {"schema": "sales"},
    )

    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id", ondelete="CASCADE"), primary_key=True)
    task_id: Mapped[int] = mapped_column(nullable=False)


SQLITE_CLEAR_MEETING_STEP = """CREATE TRIGGER sales_clear_deal_meeting_step
AFTER UPDATE OF next_step, next_step_at ON deal
WHEN OLD.next_step IS NOT NEW.next_step OR OLD.next_step_at IS NOT NEW.next_step_at
BEGIN
    DELETE FROM deal_meeting_step WHERE deal_id = NEW.id;
END"""
event.listen(DealMeetingStep.__table__, "after_create", DDL(SQLITE_CLEAR_MEETING_STEP).execute_if(dialect="sqlite"))
event.listen(DealMeetingStep.__table__, "before_drop", DDL(
    "DROP TRIGGER IF EXISTS sales_clear_deal_meeting_step"
).execute_if(dialect="sqlite"))


class DealNextStepBinding(Base):
    """The atomic task supplying the current step, with no inference from historical text."""

    __tablename__ = "deal_next_step_binding"
    __table_args__ = (
        ForeignKeyConstraint(
            ("task_id", "deal_id"), ("sales.deal_task.id", "sales.deal_task.deal_id"),
            name="fk_deal_next_step_binding_task_deal", ondelete="CASCADE",
        ),
        {"schema": "sales"},
    )

    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id", ondelete="CASCADE"), primary_key=True)
    task_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_next_step_task_receipt.task_id"), nullable=False)


_SQLITE_NEXT_STEP_TRIGGERS = {
    "sales_bind_committed_next_step_task": """
        AFTER INSERT ON deal_next_step_task_receipt
        WHEN EXISTS (
            SELECT 1 FROM deal AS d JOIN deal_task AS t ON t.deal_id = d.id
             WHERE d.id = NEW.deal_id AND t.id = NEW.task_id AND t.source_ref IS NULL
               AND d.next_step = json_extract(NEW.command, '$.next_step')
               AND d.next_step_at = t.due_at AND t.kind = json_extract(NEW.original_result, '$.task.kind')
               AND t.status = 'open' AND t.assignee_id = d.owner_id
        )
        BEGIN
            INSERT INTO deal_next_step_binding (deal_id, task_id) VALUES (NEW.deal_id, NEW.task_id)
            ON CONFLICT (deal_id) DO UPDATE SET task_id = excluded.task_id;
            DELETE FROM deal_meeting_step WHERE deal_id = NEW.deal_id;
        END
    """,
    "sales_clear_deal_next_step_binding": """
        AFTER UPDATE OF next_step, next_step_at ON deal
        WHEN OLD.next_step IS NOT NEW.next_step OR OLD.next_step_at IS NOT NEW.next_step_at
        BEGIN
            DELETE FROM deal_next_step_binding WHERE deal_id = NEW.id;
        END
    """,
    "sales_clear_edited_next_step_task": """
        AFTER UPDATE OF title, due_at, kind, source_ref, status ON deal_task
        WHEN OLD.title IS NOT NEW.title OR OLD.due_at IS NOT NEW.due_at
             OR OLD.kind IS NOT NEW.kind OR OLD.source_ref IS NOT NEW.source_ref
             OR NEW.status NOT IN ('open', 'in_progress', 'awaiting_control', 'postponed')
        BEGIN
            DELETE FROM deal_next_step_binding WHERE task_id = NEW.id AND deal_id = NEW.deal_id;
        END
    """,
    **{
        f"sales_clear_next_step_binding_for_meeting_{operation.lower()}": f"""
            AFTER {operation} ON deal_meeting_step
            BEGIN
                DELETE FROM deal_next_step_binding WHERE deal_id = NEW.deal_id;
            END
        """
        for operation in ("INSERT", "UPDATE")
    },
}
for _name, _body in _SQLITE_NEXT_STEP_TRIGGERS.items():
    event.listen(DealNextStepBinding.__table__, "after_create", DDL(
        f"CREATE TRIGGER {_name} {_body}"
    ).execute_if(dialect="sqlite"))
    event.listen(DealNextStepBinding.__table__, "before_drop", DDL(
        f"DROP TRIGGER IF EXISTS {_name}"
    ).execute_if(dialect="sqlite"))


class CallLog(Base):
    """Журнал звонков (SALES-50) — события телефонии, склеенные по ``call_id``.

    Источник — коннектор ``integrations`` (облачная АТС): доменные события
    ``telephony.call.*`` апсертятся в одну запись по уникальному id вызова провайдера
    (``call_id``, идемпотентность). Резолв продавца (``owner``) — серверная логика
    sales (знает сделки/контрагентов), коннектор про owner не знает. Мягкие ссылки на
    shared kernel / hr / контакт — без cross-schema FK; ``deal_id`` — FK на свою схему.
    """

    __tablename__ = "call_log"
    __table_args__ = (
        CheckConstraint("comment_revision >= 0", name="call_comment_revision_nonnegative"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    call_id: Mapped[str] = mapped_column(String(64), unique=True)  # uniqueid провайдера
    direction: Mapped[str] = mapped_column(String(8), default="in", server_default="in")  # in|out
    phone_e164: Mapped[str | None] = mapped_column(String(32))  # клиент (нормализованный)
    did: Mapped[str | None] = mapped_column(String(32))  # внешняя линия (на какую звонил клиент)
    agent_ext: Mapped[str | None] = mapped_column(String(8))  # внутренний номер сотрудника
    owner: Mapped[str] = mapped_column(String(128), default="", server_default="")  # резолвленный продавец
    owner_id: Mapped[int | None] = mapped_column()  # мягкая ссылка hr.employee
    counterparty_id: Mapped[int | None] = mapped_column()  # мягкая ссылка shared kernel
    contact_id: Mapped[int | None] = mapped_column()  # мягкая ссылка shared kernel
    deal_id: Mapped[int | None] = mapped_column(ForeignKey("sales.deal.id"))
    # ringing → answered → ended | missed | busy | failed
    status: Mapped[str] = mapped_column(String(16), default="ringing", server_default="ringing")
    result: Mapped[str | None] = mapped_column(String(255))  # итог/классификация
    comment: Mapped[str | None] = mapped_column(String(1000))
    # PostgreSQL owns the counter for every writer; the legacy wire schema omits it.
    comment_revision: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0", default=0)
    recording_url: Mapped[str | None] = mapped_column(String(255))
    started_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    answered_at: Mapped[datetime | None] = mapped_column(DateTime)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime)
    duration_sec: Mapped[int | None] = mapped_column()  # разговор, сек
    hold_sec: Mapped[int | None] = mapped_column()  # общее время вызова, сек
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


CALL_COMMENT_REVISION_SQL = """CREATE FUNCTION sales.bump_call_comment_revision() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
      IF TG_OP = 'INSERT' THEN
        IF NEW.comment_revision IS DISTINCT FROM 0 THEN
          RAISE EXCEPTION 'Call comment revision is server managed' USING ERRCODE = '23514';
        END IF;
      ELSE
        IF NEW.comment_revision IS DISTINCT FROM OLD.comment_revision THEN
          RAISE EXCEPTION 'Call comment revision is server managed' USING ERRCODE = '23514';
        END IF;
        IF NEW.comment IS DISTINCT FROM OLD.comment THEN
          NEW.comment_revision := OLD.comment_revision + 1;
        END IF;
      END IF;
      RETURN NEW;
    END $$"""
CALL_COMMENT_REVISION_TRIGGER_SQL = """CREATE TRIGGER server_call_comment_revision BEFORE INSERT OR UPDATE
    ON sales.call_log FOR EACH ROW EXECUTE FUNCTION sales.bump_call_comment_revision()"""
event.listen(CallLog.__table__, "after_create", DDL(CALL_COMMENT_REVISION_SQL).execute_if(dialect="postgresql"))
event.listen(CallLog.__table__, "after_create", DDL(CALL_COMMENT_REVISION_TRIGGER_SQL).execute_if(dialect="postgresql"))
event.listen(CallLog.__table__, "after_drop", DDL("DROP FUNCTION IF EXISTS sales.bump_call_comment_revision()").execute_if(dialect="postgresql"))


class CallCommentReceipt(Base):
    """Many immutable note commands per call; only the request UUID is unique."""

    __tablename__ = "call_comment_receipt"
    __table_args__ = (
        UniqueConstraint("request_key", name="uq_call_comment_request"),
        CheckConstraint("id > 0 AND call_log_id > 0 AND organization_id > 0 AND actor_user_id > 0 "
                        "AND installation_revision > 0", name="call_comment_ids_positive"),
        CheckConstraint("actor = 'app_user:' || CAST(actor_user_id AS TEXT)", name="call_comment_actor"),
        CheckConstraint("(request_key COLLATE \"C\") ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'",
                        name="call_comment_uuid").ddl_if(dialect="postgresql"),
        CheckConstraint("length(request_key) = 36 AND substr(request_key,9,1) = '-' "
                        "AND substr(request_key,14,1) = '-' AND substr(request_key,19,1) = '-' "
                        "AND substr(request_key,24,1) = '-' AND length(replace(request_key,'-','')) = 32 "
                        "AND replace(request_key,'-','') NOT GLOB '*[^0-9a-f]*'",
                        name="call_comment_uuid").ddl_if(dialect="sqlite"),
        CheckConstraint("(request_hash COLLATE \"C\") ~ '^[0-9a-f]{64}$'", name="call_comment_digest").ddl_if(dialect="postgresql"),
        CheckConstraint("length(request_hash) = 64 AND request_hash NOT GLOB '*[^0-9a-f]*'",
                        name="call_comment_digest").ddl_if(dialect="sqlite"),
        CheckConstraint("json_typeof(original_request) = 'object' AND json_typeof(before_snapshot) = 'object' "
                        "AND json_typeof(after_snapshot) = 'object'", name="call_comment_objects").ddl_if(dialect="postgresql"),
        CheckConstraint("json_type(original_request) = 'object' AND json_type(before_snapshot) = 'object' "
                        "AND json_type(after_snapshot) = 'object'", name="call_comment_objects").ddl_if(dialect="sqlite"),
        {"schema": "sales"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    call_log_id: Mapped[int] = mapped_column(ForeignKey("sales.call_log.id"), index=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    installation_revision: Mapped[int] = mapped_column(Integer)
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    actor: Mapped[str] = mapped_column(String(200))
    request_key: Mapped[str] = mapped_column(String(36))
    request_hash: Mapped[str] = mapped_column(String(64))
    original_request: Mapped[dict] = mapped_column(JSON)
    before_snapshot: Mapped[dict] = mapped_column(JSON)
    after_snapshot: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


CALL_COMMENT_RECEIPT_GUARD_SQL = """CREATE FUNCTION sales.reject_call_comment_receipt_mutation() RETURNS trigger
    LANGUAGE plpgsql AS $$ BEGIN
      RAISE EXCEPTION 'Call comment receipt is immutable' USING ERRCODE = '23514';
    END $$"""
CALL_COMMENT_RECEIPT_UPDATE_SQL = """CREATE TRIGGER immutable_call_comment_receipt BEFORE UPDATE OR DELETE
    ON sales.call_comment_receipt FOR EACH ROW EXECUTE FUNCTION sales.reject_call_comment_receipt_mutation()"""
CALL_COMMENT_RECEIPT_TRUNCATE_SQL = """CREATE TRIGGER no_truncate_call_comment_receipt BEFORE TRUNCATE
    ON sales.call_comment_receipt FOR EACH STATEMENT EXECUTE FUNCTION sales.reject_call_comment_receipt_mutation()"""
for _call_comment_sql in (CALL_COMMENT_RECEIPT_GUARD_SQL, CALL_COMMENT_RECEIPT_UPDATE_SQL, CALL_COMMENT_RECEIPT_TRUNCATE_SQL):
    event.listen(CallCommentReceipt.__table__, "after_create", DDL(_call_comment_sql).execute_if(dialect="postgresql"))
event.listen(CallCommentReceipt.__table__, "after_drop", DDL("DROP FUNCTION IF EXISTS sales.reject_call_comment_receipt_mutation()").execute_if(dialect="postgresql"))


def _immutable_call_comment_receipt(*_args):
    raise ValueError("Call comment receipt is immutable")


event.listen(CallCommentReceipt, "before_update", _immutable_call_comment_receipt)
event.listen(CallCommentReceipt, "before_delete", _immutable_call_comment_receipt)


class CallDealCreationReceipt(Base):
    """One immutable strict creation per saved call, independent of relinking."""

    __tablename__ = "call_deal_creation_receipt"
    __table_args__ = (
        UniqueConstraint("call_log_id", name="uq_call_creation_call"),
        UniqueConstraint("request_key", name="uq_call_creation_request"),
        UniqueConstraint("deal_id", name="uq_call_creation_deal"),
        CheckConstraint("installation_revision > 0", name="call_creation_installation_positive"),
        CheckConstraint("id > 0 AND call_log_id > 0 AND deal_id > 0 AND organization_id > 0 AND actor_user_id > 0",
                        name="call_creation_ids_positive"),
        CheckConstraint("actor = 'app_user:' || CAST(actor_user_id AS TEXT)", name="call_creation_actor"),
        CheckConstraint("(request_key COLLATE \"C\") ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'",
                        name="call_creation_uuid").ddl_if(dialect="postgresql"),
        CheckConstraint("length(request_key) = 36 AND substr(request_key,9,1) = '-' "
                        "AND substr(request_key,14,1) = '-' AND substr(request_key,19,1) = '-' "
                        "AND substr(request_key,24,1) = '-' AND length(replace(request_key,'-','')) = 32 "
                        "AND replace(request_key,'-','') NOT GLOB '*[^0-9a-f]*'",
                        name="call_creation_uuid").ddl_if(dialect="sqlite"),
        CheckConstraint("(request_hash COLLATE \"C\") ~ '^[0-9a-f]{64}$'",
                        name="call_creation_digest").ddl_if(dialect="postgresql"),
        CheckConstraint("length(request_hash) = 64 AND request_hash NOT GLOB '*[^0-9a-f]*'",
                        name="call_creation_digest").ddl_if(dialect="sqlite"),
        CheckConstraint("json_typeof(original_request) = 'object' AND json_typeof(original_call) = 'object' "
                        "AND json_typeof(original_result) = 'object'", name="call_creation_objects").ddl_if(dialect="postgresql"),
        CheckConstraint("json_type(original_request) = 'object' AND json_type(original_call) = 'object' "
                        "AND json_type(original_result) = 'object'", name="call_creation_objects").ddl_if(dialect="sqlite"),
        {"schema": "sales"},
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    call_log_id: Mapped[int] = mapped_column(ForeignKey("sales.call_log.id"))
    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"))
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    installation_revision: Mapped[int] = mapped_column(Integer)
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    actor: Mapped[str] = mapped_column(String(200))
    request_key: Mapped[str] = mapped_column(String(36))
    request_hash: Mapped[str] = mapped_column(String(64))
    original_request: Mapped[dict] = mapped_column(JSON)
    original_call: Mapped[dict] = mapped_column(JSON)
    original_result: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def _immutable_call_creation_receipt(*_args):
    raise ValueError("Call creation receipt is immutable")


event.listen(CallDealCreationReceipt, "before_update", _immutable_call_creation_receipt)
event.listen(CallDealCreationReceipt, "before_delete", _immutable_call_creation_receipt)


class PlanTarget(Base):
    """Личный план продаж по периоду (SALES-47).

    Продавец ставит себе план, согласует с РОПом через approvals-движок.
    Метрики (``metric``) — 16 показателей: calls, cold_calls, leads, deal_activities,
    new_deals_count, new_deals_amount, invoice_payment_conv, tenders_count,
    tenders_amount, won_count, won_amount, future_won, payments_vat, shipments,
    gross_profit, avg_deal. Валюта: BYN.

    ``period_type`` / ``period_key``: day/2026-06-12, week/2026-W24,
    month/2026-06, quarter/2026-Q2, year/2026.

    Статусы: ``draft`` → ``pending_approval`` → ``approved`` / ``rejected``.
    """

    __tablename__ = "plan_target"
    __table_args__ = (
        UniqueConstraint("owner_id", "metric", "period_type", "period_key", name="uq_plan_target"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    owner_id: Mapped[int] = mapped_column()  # мягкая ссылка на hr.employee (чей план)
    metric: Mapped[str] = mapped_column(String(32))
    period_type: Mapped[str] = mapped_column(String(8))  # day/week/month/quarter/year
    period_key: Mapped[str] = mapped_column(String(10))  # 2026-06-12 / 2026-W24 / 2026-06 / 2026-Q2 / 2026
    target: Mapped[Decimal] = mapped_column(Numeric(14, 2))
    status: Mapped[str] = mapped_column(String(16), default="draft", server_default="draft")
    approved_by: Mapped[str | None] = mapped_column(String(128))
    approved_at: Mapped[datetime | None] = mapped_column(DateTime)
    # Комментарий РОПа по метрике (при approve/reject) и причина возврата плана «на доработку»
    # (reopen). Один текст-канал обратной связи РОП↔продавец — видно в конструкторе (единый экран).
    rop_comment: Mapped[str | None] = mapped_column(Text)


class PlanItem(Base):
    """Строка декомпозиции месячного плана продавца (конструктор плана).

    Источник строки (``source``): ``committed`` (открытая сделка месяца), ``regular``
    (постоянный клиент по циклу перезаказа) или ``activity`` (калькулятор активности по
    новым). Снапшот целиком на (``owner_id``, ``period_key``) — сохраняется через
    ``PUT /plan-items`` (replace-all, без истории версий); отправка РОПу идёт существующим
    механизмом ``PlanTarget`` (сумма строк → метрика ``gross_profit``), сам ``PlanItem``
    в approvals не участвует.
    """

    __tablename__ = "plan_item"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    owner_id: Mapped[int] = mapped_column()
    period_key: Mapped[str] = mapped_column(String(10))  # месяц "2026-08"
    source: Mapped[str] = mapped_column(String(16))  # committed|regular|activity
    ref: Mapped[str] = mapped_column(String(64))
    title: Mapped[str] = mapped_column(String(255))
    when_label: Mapped[str] = mapped_column(String(64), default="", server_default="")
    revenue: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("0"), server_default="0")
    gross: Mapped[Decimal] = mapped_column(Numeric(14, 2), default=Decimal("0"), server_default="0")
    probability: Mapped[int] = mapped_column(default=100, server_default="100")
    enabled: Mapped[bool] = mapped_column(default=True, server_default="true")
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())


class CompanyBranding(Base):
    """Лого продавца для печатных форм (счёт-протокол/договор) — singleton (id=1).

    Хранится как data-URI (base64) прямо в колонке — в проекте нет установившегося
    паттерна загрузки файлов (диск/S3/StaticFiles), а лого небольшое и единственное
    на компанию; тот же приём, что у ContractTemplate.body (текстовый контент формы
    целиком в БД). Одна строка — оверрайдится при повторной загрузке, история не нужна.
    """

    __tablename__ = "company_branding"
    __table_args__ = {"schema": "sales"}

    id: Mapped[int] = mapped_column(primary_key=True)
    logo_data_url: Mapped[str | None] = mapped_column(Text)
    stamp_data_url: Mapped[str | None] = mapped_column(Text)  # печать (штамп) — факсимиле
    signature_data_url: Mapped[str | None] = mapped_column(Text)  # подпись руководителя — факсимиле
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


# ORM protection also covers internal writers. PostgreSQL migration adds the same
# guard for SQL/other processes; payment/reserve lifecycle fields remain mutable.
_IMMUTABLE_DOCUMENT_FIELDS = (
    "deal_id", "kind", "number", "amount", "created_at", "valid_until",
    "template_id", "payment_terms", "delivery_terms", "terms_json", "version",
    "supersedes_id", "replacement_reason", "snapshot_json", "original_html", "content_sha256",
)


@event.listens_for(DealDocument, "before_update")
def _protect_document_original(mapper, connection, target):
    state = inspect(target)
    status_history = state.attrs.status.history
    if status_history.has_changes() or state.attrs.reserve_status.history.has_changes():
        from modules.sales.invoice_cancellation import InvoiceCancellationReceipt
        prior_status = connection.scalar(select(DealDocument.status).where(DealDocument.id == target.id))
        if prior_status == "cancelled" and connection.scalar(select(InvoiceCancellationReceipt.id).where(
                InvoiceCancellationReceipt.document_id == target.id)):
            raise ValueError("Confirmed invoice cancellation is terminal")
    confirmed_cancel = False
    if status_history.has_changes() and target.status == "cancelled":
        from modules.sales.invoice_cancellation import orm_cancellation_receipt
        confirmed_cancel = orm_cancellation_receipt(connection, target)
        from modules.sales.invoice_issuance import InvoiceIssuanceReceipt
        if not confirmed_cancel and connection.scalar(select(InvoiceIssuanceReceipt.document_id).where(
                InvoiceIssuanceReceipt.document_id == target.id)):
            raise ValueError("ERP invoice requires the atomic cancellation workflow")
        from modules.sales.invoice_settlements import receipt_query

        if not confirmed_cancel and connection.scalar(receipt_query(target.id)):
            raise ValueError("Счёт с подтверждённым поступлением требует сверки полного возврата до аннулирования")
    if not confirmed_cancel and status_history.has_changes() and target.status != "paid" and connection.scalar(
        select(DealDocument.status).where(DealDocument.id == target.id)
    ) == "paid":
        raise ValueError("Оплаченный счёт нельзя аннулировать или сбросить его оплату без подтверждённого возврата")
    history = state.attrs.original_html.history
    prior_html = history.deleted[0] if history.deleted else target.original_html
    # First capture is allowed; every later content update must use another row.
    if history.has_changes() and not history.deleted:
        prior_html = None
    if prior_html and any(state.attrs[key].history.has_changes() for key in _IMMUTABLE_DOCUMENT_FIELDS):
        raise ValueError("Сохранённый оригинал неизменяем; создайте новую версию")
    for key in ("issued_at", "issued_by", "superseded_by_id"):
        history = state.attrs[key].history
        if history.has_changes() and history.deleted and history.deleted[0] is not None:
            raise ValueError("Историю выпуска и замены нельзя переписать")



@event.listens_for(DealDocument, "before_delete")
def _protect_document_delete(mapper, connection, target):
    if target.original_html or target.status in {"posted", "paid", "cancelled"}:
        raise ValueError("Исторический документ нельзя удалить")


@event.listens_for(DocumentPackage, "before_update")
@event.listens_for(DocumentPackage, "before_delete")
def _protect_package(mapper, connection, target):
    raise ValueError("Подготовленный пакет неизменяем")
