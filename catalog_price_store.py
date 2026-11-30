"""Unactivated SQLAlchemy candidate; caller owns authorization and transaction."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.domain.installation import PlatformInstallation
from core.domain.models import AuditLog, Sku
from core.domain.reference import Currency
from modules.accounting.models import Organization
from modules.sales.catalog_price_models import (
    CatalogPriceSettingsVersionRow,
    CatalogPriceVersionRow,
)
from modules.sales.catalog_pricing import (
    CatalogPriceVersion,
    PriceContractError,
    _digest,
    _positive_id,
    _text,
    _version_payload,
    select_price_version,
)


class PricePublicationConflict(PriceContractError):
    """A request key, installation context or expected revision is stale."""


class PricePublicationInvalid(PriceContractError):
    """A required native master row is missing or inactive."""


@dataclass(frozen=True, slots=True)
class PricePublicationCommand:
    organization_id: int
    sku_id: int
    currency: str
    expected_revision: int
    expected_installation_revision: int
    effective_from: date
    state: str
    gross_unit: str | None
    vat_rate: str | None
    vat_basis: str | None
    source_evidence: str
    request_key: str

    def __post_init__(self) -> None:
        _positive_id("expected_installation_revision", self.expected_installation_revision)
        if type(self.expected_revision) is not int or not 0 <= self.expected_revision < 2_147_483_647:
            raise PriceContractError("expected_revision must be a nonnegative PostgreSQL integer")
        _version_payload(
            id=1, organization_id=self.organization_id, sku_id=self.sku_id,
            currency=self.currency, revision=1, effective_from=self.effective_from,
            state=self.state, gross_unit=self.gross_unit, vat_rate=self.vat_rate,
            vat_basis=self.vat_basis, source_evidence=self.source_evidence,
            actor="trusted caller", request_key=self.request_key,
        )


def request_digest_for(command: PricePublicationCommand) -> str:
    """Hash the validated command and CAS context, never assigned facts or actor."""
    if type(command) is not PricePublicationCommand:
        raise PriceContractError("publication command must be typed")
    return _digest({
        "organization_id": command.organization_id,
        "sku_id": command.sku_id,
        "currency": command.currency,
        "expected_revision": command.expected_revision,
        "expected_installation_revision": command.expected_installation_revision,
        "effective_from": command.effective_from.isoformat(),
        "state": command.state,
        "gross_unit": command.gross_unit,
        "vat_rate": command.vat_rate,
        "vat_basis": command.vat_basis,
        "source_evidence": command.source_evidence,
        "request_key": command.request_key,
    })


def snapshot(row: CatalogPriceVersionRow) -> CatalogPriceVersion:
    """Verify stored facts before returning a frozen price snapshot."""
    return CatalogPriceVersion(
        id=row.id, organization_id=row.organization_id, sku_id=row.sku_id,
        currency=row.currency, revision=row.revision, effective_from=row.effective_from,
        state=row.state, gross_unit=None if row.gross_unit is None else format(row.gross_unit, ".2f"),
        vat_rate=None if row.vat_rate is None else format(row.vat_rate, ".2f"),
        vat_basis=row.vat_basis, source_evidence=row.source_evidence,
        actor=row.actor, request_key=row.request_key, content_digest=row.content_digest,
    )


async def publish_price(
    session: AsyncSession, command: PricePublicationCommand, *, actor: str,
) -> CatalogPriceVersion:
    """Flush one version; trusted caller authorizes first and commits or rolls back.

    The first replay lookup intentionally precedes the installation check. An exact
    prior command remains replayable after installation context changes.
    """
    digest = request_digest_for(command)
    _text("actor", actor, 200)
    key = (CatalogPriceVersionRow.organization_id == command.organization_id,
           CatalogPriceVersionRow.request_key == command.request_key)
    existing = await session.scalar(select(CatalogPriceVersionRow).where(*key)
                                    .execution_options(populate_existing=True))
    if existing is not None:
        if existing.request_digest != digest:
            raise PricePublicationConflict("request key already has another publication command")
        return snapshot(existing)

    organization = await session.scalar(select(Organization).where(
        Organization.id == command.organization_id,
    ).with_for_update().execution_options(populate_existing=True))
    if organization is None:
        raise PricePublicationInvalid("organization does not exist")
    # Recheck after the organization lock: another publisher may have completed.
    existing = await session.scalar(select(CatalogPriceVersionRow).where(*key)
                                    .execution_options(populate_existing=True))
    if existing is not None:
        if existing.request_digest != digest:
            raise PricePublicationConflict("request key already has another publication command")
        return snapshot(existing)

    installation = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != command.organization_id
            or installation.revision != command.expected_installation_revision):
        raise PricePublicationConflict("saved installation organization or revision changed")
    sku = await session.scalar(select(Sku).where(Sku.id == command.sku_id)
                               .with_for_update(read=True).execution_options(populate_existing=True))
    if sku is None or not sku.is_active:
        raise PricePublicationInvalid("SKU does not exist or is inactive")
    currency = await session.scalar(select(Currency).where(Currency.code == command.currency)
                                    .with_for_update(read=True).execution_options(populate_existing=True))
    if currency is None or not currency.is_active:
        raise PricePublicationInvalid("currency does not exist or is inactive")

    latest = await session.scalar(select(func.max(CatalogPriceVersionRow.revision)).where(
        CatalogPriceVersionRow.organization_id == command.organization_id,
        CatalogPriceVersionRow.sku_id == command.sku_id,
        CatalogPriceVersionRow.currency == command.currency,
    )) or 0
    if latest != command.expected_revision:
        raise PricePublicationConflict("price revision changed")
    revision = latest + 1
    facts = _version_payload(
        id=1, organization_id=command.organization_id, sku_id=command.sku_id,
        currency=command.currency, revision=revision,
        effective_from=command.effective_from, state=command.state,
        gross_unit=command.gross_unit, vat_rate=command.vat_rate,
        vat_basis=command.vat_basis, source_evidence=command.source_evidence,
        actor=actor, request_key=command.request_key,
    )
    content_digest = _digest(facts)
    facts["effective_from"] = command.effective_from
    facts["gross_unit"] = None if command.gross_unit is None else Decimal(command.gross_unit)
    facts["vat_rate"] = None if command.vat_rate is None else Decimal(command.vat_rate)
    row = CatalogPriceVersionRow(**facts, request_digest=digest, content_digest=content_digest)
    session.add(row)
    await session.flush()
    return snapshot(row)


async def current_price(
    session: AsyncSession, *, organization_id: int, sku_id: int, currency: str, on: date,
) -> CatalogPriceVersion | None:
    """Read exact-scope versions; withdrawal is a result, not a fallback."""
    rows = (await session.scalars(select(CatalogPriceVersionRow).where(
        CatalogPriceVersionRow.organization_id == organization_id,
        CatalogPriceVersionRow.sku_id == sku_id,
        CatalogPriceVersionRow.currency == currency,
        CatalogPriceVersionRow.effective_from <= on,
    ).execution_options(populate_existing=True))).all()
    return select_price_version(
        (snapshot(row) for row in rows), organization_id=organization_id,
        sku_id=sku_id, currency=currency, on=on,
    )


async def price_history(
    session: AsyncSession, *, organization_id: int, sku_id: int, currency: str,
    before_revision: int | None = None, limit: int = 50,
) -> list[CatalogPriceVersion]:
    """Read exact-scope publication history, newest revision first."""
    statement = select(CatalogPriceVersionRow).where(
        CatalogPriceVersionRow.organization_id == organization_id,
        CatalogPriceVersionRow.sku_id == sku_id,
        CatalogPriceVersionRow.currency == currency,
    )
    if before_revision is not None:
        statement = statement.where(CatalogPriceVersionRow.revision < before_revision)
    rows = (await session.scalars(
        statement.order_by(CatalogPriceVersionRow.revision.desc()).limit(limit)
        .execution_options(populate_existing=True)
    )).all()
    return [snapshot(row) for row in rows]


@dataclass(frozen=True, slots=True)
class CatalogPriceSettingsCommand:
    organization_id: int
    currency: str | None
    expected_revision: int
    expected_installation_revision: int
    request_key: str

    def __post_init__(self) -> None:
        _positive_id("organization_id", self.organization_id)
        _positive_id("expected_installation_revision", self.expected_installation_revision)
        if type(self.expected_revision) is not int or not 0 <= self.expected_revision < 2_147_483_647:
            raise PriceContractError("expected_revision must be a nonnegative PostgreSQL integer")
        if self.currency is not None and (
            not isinstance(self.currency, str)
            or re.fullmatch(r"[A-Z]{3}", self.currency, flags=re.ASCII) is None
        ):
            raise PriceContractError("currency must be null or three uppercase ASCII letters")
        _text("request_key", self.request_key, 160)


@dataclass(frozen=True, slots=True)
class CatalogPriceSettings:
    organization_id: int
    currency: str | None
    revision: int
    actor: str | None
    created_at: datetime | None


def price_settings_request_digest_for(command: CatalogPriceSettingsCommand) -> str:
    """Include the original CAS context; exclude server-owned actor and time."""
    if type(command) is not CatalogPriceSettingsCommand:
        raise PriceContractError("price settings command must be typed")
    return _digest({
        "organization_id": command.organization_id,
        "currency": command.currency,
        "expected_revision": command.expected_revision,
        "expected_installation_revision": command.expected_installation_revision,
        "request_key": command.request_key,
    })


def _price_settings_snapshot(row: CatalogPriceSettingsVersionRow) -> CatalogPriceSettings:
    return CatalogPriceSettings(
        organization_id=row.organization_id, currency=row.currency, revision=row.revision,
        actor=row.actor, created_at=row.created_at,
    )


async def current_price_settings(session: AsyncSession, *, organization_id: int) -> CatalogPriceSettings:
    """Read the latest explicit setting, without inventing an initial currency."""
    _positive_id("organization_id", organization_id)
    row = await session.scalar(
        select(CatalogPriceSettingsVersionRow).where(
            CatalogPriceSettingsVersionRow.organization_id == organization_id,
        ).order_by(CatalogPriceSettingsVersionRow.revision.desc()).limit(1)
        .execution_options(populate_existing=True)
    )
    if row is None:
        return CatalogPriceSettings(
            organization_id=organization_id, currency=None, revision=0, actor=None, created_at=None,
        )
    return _price_settings_snapshot(row)


async def read_price_settings_currency_active(
    session: AsyncSession, *, currency: str | None,
) -> bool | None:
    """Read live availability for GET only; keep immutable write/replay facts separate."""
    if currency is None:
        return None
    result = await session.execute(select(Currency.is_active).where(Currency.code == currency))
    # A missing referenced row or failed lookup is an error, never an inactive
    # currency. Selecting the scalar also avoids a stale ORM identity-map value.
    active = result.scalar_one()
    if type(active) is not bool:
        raise PriceContractError("currency activity is unavailable")
    return active


async def save_price_settings(
    session: AsyncSession, command: CatalogPriceSettingsCommand, *, actor: str,
) -> CatalogPriceSettings:
    """Flush one setting and audit; caller authorizes first and owns the transaction.

    The organization lock serializes the first version as well as all later CAS
    writes. An authorized exact replay precedes installation/currency validation
    and returns its original version, even when the current setting has advanced.
    """
    digest = price_settings_request_digest_for(command)
    _text("actor", actor, 200)
    organization = await session.scalar(select(Organization).where(
        Organization.id == command.organization_id,
    ).with_for_update().execution_options(populate_existing=True))
    if organization is None:
        raise PricePublicationInvalid("organization does not exist")

    existing = await session.scalar(select(CatalogPriceSettingsVersionRow).where(
        CatalogPriceSettingsVersionRow.organization_id == command.organization_id,
        CatalogPriceSettingsVersionRow.request_key == command.request_key,
    ).execution_options(populate_existing=True))
    if existing is not None:
        if existing.request_digest != digest:
            raise PricePublicationConflict("request key already has another price settings command")
        return _price_settings_snapshot(existing)

    installation = await session.scalar(select(PlatformInstallation).where(
        PlatformInstallation.id == 1,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if (installation is None or installation.organization_id != command.organization_id
            or installation.revision != command.expected_installation_revision):
        raise PricePublicationConflict("saved installation organization or revision changed")
    previous = await current_price_settings(session, organization_id=command.organization_id)
    if previous.revision != command.expected_revision:
        raise PricePublicationConflict("price settings revision changed")
    if command.currency is not None:
        currency = await session.scalar(select(Currency).where(Currency.code == command.currency)
                                        .with_for_update(read=True).execution_options(populate_existing=True))
        if currency is None or not currency.is_active:
            raise PricePublicationInvalid("currency does not exist or is inactive")

    row = CatalogPriceSettingsVersionRow(
        organization_id=command.organization_id, revision=previous.revision + 1,
        currency=command.currency, request_key=command.request_key, request_digest=digest, actor=actor,
    )
    session.add_all([
        row,
        AuditLog(
            actor=actor, action="sales.catalog_price_settings.changed",
            entity_ref=f"organization:{command.organization_id}",
            detail={
                "organization_id": command.organization_id,
                "revision": row.revision,
                "before_revision": previous.revision,
                "before_currency": previous.currency,
                "currency": command.currency,
                "request_key": command.request_key,
                "installation_revision": command.expected_installation_revision,
            },
        ),
    ])
    await session.flush()
    return _price_settings_snapshot(row)
