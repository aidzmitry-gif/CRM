"""Native per-SKU gross price history mapping; no publication route is registered."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
    event,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base

# Python 3.12 str.strip()/isspace() edge characters; duplicate in migration
# so the live SQL guard and private SQLite model enforce the same boundary.
_PYTHON_STRIP_CHARS = (
    "\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)
_STRIP_SQL = "'" + _PYTHON_STRIP_CHARS + "'"


class CatalogPriceVersionRow(Base):
    __tablename__ = "catalog_price_version"
    __table_args__ = (
        UniqueConstraint("organization_id", "request_key", name="uq_catalog_price_org_request_key"),
        UniqueConstraint("organization_id", "sku_id", "currency", "revision",
                         name="uq_catalog_price_scope_revision"),
        CheckConstraint("id > 0", name="catalog_price_id_positive"),
        CheckConstraint("revision > 0", name="catalog_price_revision_positive"),
        CheckConstraint("state IN ('active', 'withdrawn')", name="catalog_price_state"),
        CheckConstraint(
            "(state = 'active' AND gross_unit IS NOT NULL AND gross_unit > 0 "
            "AND gross_unit < 1000000000000 AND vat_rate IS NOT NULL "
            "AND vat_rate >= 0 AND vat_rate <= 100 AND vat_basis IS NOT NULL) "
            "OR (state = 'withdrawn' AND gross_unit IS NULL AND vat_rate IS NULL "
            "AND vat_basis IS NULL)",
            name="catalog_price_state_fields",
        ),
        CheckConstraint("currency = upper(currency) AND length(currency) = 3",
                        name="catalog_price_currency_code"),
        CheckConstraint(f"vat_basis IS NULL OR (vat_basis = trim(vat_basis, {_STRIP_SQL}) "
                        "AND length(vat_basis) > 0)",
                        name="catalog_price_vat_basis_text"),
        CheckConstraint(f"source_evidence = trim(source_evidence, {_STRIP_SQL}) "
                        "AND length(source_evidence) > 0",
                        name="catalog_price_source_evidence_text"),
        CheckConstraint(f"actor = trim(actor, {_STRIP_SQL}) AND length(actor) > 0",
                        name="catalog_price_actor_text"),
        CheckConstraint(f"request_key = trim(request_key, {_STRIP_SQL}) AND length(request_key) > 0",
                        name="catalog_price_request_key_text"),
        CheckConstraint("length(request_digest) = 64 AND request_digest = lower(request_digest)",
                        name="catalog_price_request_digest_shape"),
        CheckConstraint("length(content_digest) = 64 AND content_digest = lower(content_digest)",
                        name="catalog_price_content_digest_shape"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    sku_id: Mapped[int] = mapped_column(ForeignKey("sku.id"))
    currency: Mapped[str] = mapped_column(String(3), ForeignKey("ref_currency.code"))
    revision: Mapped[int] = mapped_column(Integer)
    effective_from: Mapped[date] = mapped_column(Date)
    state: Mapped[str] = mapped_column(String(9))
    gross_unit: Mapped[Decimal | None] = mapped_column(Numeric(14, 2, asdecimal=True), nullable=True)
    vat_rate: Mapped[Decimal | None] = mapped_column(Numeric(5, 2, asdecimal=True), nullable=True)
    vat_basis: Mapped[str | None] = mapped_column(String(200), nullable=True)
    source_evidence: Mapped[str] = mapped_column(String(1000))
    actor: Mapped[str] = mapped_column(String(200))
    request_key: Mapped[str] = mapped_column(String(160))
    request_digest: Mapped[str] = mapped_column(String(64))
    content_digest: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class CatalogPriceAccessGrant(Base):
    """Organization-scoped permission to publish catalog prices."""

    __tablename__ = "catalog_price_access_grant"
    __table_args__ = (
        UniqueConstraint("organization_id", "user_id", name="uq_catalog_price_grant_org_user"),
        CheckConstraint("id > 0", name="catalog_price_grant_id_positive"),
        CheckConstraint(
            "authority IN ('director', 'price_responsible')",
            name="catalog_price_grant_authority",
        ),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey(
        "accounting.organization.id", name="fk_catalog_price_grant_organization",
    ))
    user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id", name="fk_catalog_price_grant_user"))
    authority: Mapped[str] = mapped_column(String(32))
    is_active: Mapped[bool] = mapped_column(default=True, server_default="true")


class CatalogPriceSettingsVersionRow(Base):
    """Append-only organization default; null is an explicit cleared version."""

    __tablename__ = "catalog_price_settings_version"
    __table_args__ = (
        UniqueConstraint("organization_id", "revision", name="uq_catalog_price_settings_org_revision"),
        UniqueConstraint("organization_id", "request_key", name="uq_catalog_price_settings_org_request"),
        CheckConstraint("id > 0", name="id_positive"),
        CheckConstraint("organization_id > 0", name="organization_positive"),
        CheckConstraint("revision > 0", name="revision_positive"),
        CheckConstraint(
            "currency IS NULL OR (length(currency) = 3 AND (currency COLLATE \"C\") ~ '^[A-Z]{3}$')",
            name="currency_ascii",
        ).ddl_if(dialect="postgresql"),
        CheckConstraint(
            "currency IS NULL OR currency GLOB '[A-Z][A-Z][A-Z]'",
            name="currency_ascii",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint(
            f"actor = trim(actor, {_STRIP_SQL}) AND length(actor) BETWEEN 1 AND 200",
            name="actor_text",
        ),
        CheckConstraint(
            f"request_key = trim(request_key, {_STRIP_SQL}) AND length(request_key) BETWEEN 1 AND 160",
            name="request_key_text",
        ),
        CheckConstraint(
            "length(request_digest) = 64 AND (request_digest COLLATE \"C\") ~ '^[0-9a-f]{64}$'",
            name="request_digest_hex",
        ).ddl_if(dialect="postgresql"),
        CheckConstraint(
            "length(request_digest) = 64 AND request_digest NOT GLOB '*[^0-9a-f]*'",
            name="request_digest_hex",
        ).ddl_if(dialect="sqlite"),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    revision: Mapped[int] = mapped_column(Integer)
    currency: Mapped[str | None] = mapped_column(String(3), ForeignKey("ref_currency.code"), nullable=True)
    request_key: Mapped[str] = mapped_column(String(160))
    request_digest: Mapped[str] = mapped_column(String(64))
    actor: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


def _reject_price_mutation(*_args: object) -> None:
    raise ValueError("Catalog price version is immutable")


event.listen(CatalogPriceVersionRow, "before_update", _reject_price_mutation)
event.listen(CatalogPriceVersionRow, "before_delete", _reject_price_mutation)


def _reject_price_settings_mutation(*_args: object) -> None:
    raise ValueError("Catalog price settings version is immutable")


event.listen(CatalogPriceSettingsVersionRow, "before_update", _reject_price_settings_mutation)
event.listen(CatalogPriceSettingsVersionRow, "before_delete", _reject_price_settings_mutation)
