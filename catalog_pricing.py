"""Unactivated, pure contract for one SKU's published gross price version."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date
from decimal import (
    ROUND_HALF_UP,
    Context,
    Decimal,
    DivisionByZero,
    InvalidOperation,
    Overflow,
    localcontext,
)
from typing import Iterable, Literal

ALGORITHM = "gross_net_first_half_up_v1"
_CENT = Decimal("0.01")
_LIMIT = Decimal("1000000000000")
_DECIMAL = re.compile(r"(?:0|[1-9][0-9]*)\.[0-9]{2}\Z")
_CURRENCY = re.compile(r"[A-Z]{3}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_MONEY_CONTEXT = Context(
    prec=40, rounding=ROUND_HALF_UP, Emin=-999999, Emax=999999,
    capitals=1, clamp=0, flags=[], traps=[InvalidOperation, DivisionByZero, Overflow],
)


class PriceContractError(ValueError):
    """An explicit, unambiguous price fact cannot be selected or calculated."""


def _positive_id(name: str, value: object) -> int:
    if type(value) is not int or not 0 < value <= 2_147_483_647:
        raise PriceContractError(f"{name} must be a positive PostgreSQL integer")
    return value


def _text(name: str, value: object, limit: int) -> str:
    if not isinstance(value, str) or not value or value != value.strip() or len(value) > limit:
        raise PriceContractError(f"{name} must be a nonempty canonical string")
    return value


def _exact_decimal(name: str, value: object, *, positive: bool, maximum: Decimal) -> Decimal:
    if not isinstance(value, str) or len(value) > 15 or _DECIMAL.fullmatch(value) is None:
        raise PriceContractError(f"{name} must be an exact two-place decimal string")
    result = Decimal(value)
    too_high = result >= maximum if maximum == _LIMIT else result > maximum
    if (positive and result <= 0) or too_high:
        raise PriceContractError(f"{name} is outside its supported range")
    return result


def _version_payload(
    *, id: int, organization_id: int, sku_id: int, currency: str, revision: int,
    effective_from: date, state: Literal["active", "withdrawn"],
    gross_unit: str | None, vat_rate: str | None, vat_basis: str | None,
    source_evidence: str, actor: str, request_key: str,
) -> dict:
    for name, value in (("id", id), ("organization_id", organization_id),
                        ("sku_id", sku_id), ("revision", revision)):
        _positive_id(name, value)
    if not isinstance(currency, str) or _CURRENCY.fullmatch(currency) is None:
        raise PriceContractError("currency must be an explicit uppercase ISO-style code")
    if type(effective_from) is not date:
        raise PriceContractError("effective_from must be an exact date")
    if state == "active":
        _exact_decimal("gross_unit", gross_unit, positive=True, maximum=_LIMIT)
        _exact_decimal("vat_rate", vat_rate, positive=False, maximum=Decimal("100.00"))
        _text("vat_basis", vat_basis, 200)
    elif state == "withdrawn":
        if gross_unit is not None or vat_rate is not None or vat_basis is not None:
            raise PriceContractError("withdrawn version must have no price, VAT rate or VAT basis")
    else:
        raise PriceContractError("state must be active or withdrawn")
    _text("source_evidence", source_evidence, 1000)
    _text("actor", actor, 200)
    _text("request_key", request_key, 160)
    return {
        "organization_id": organization_id, "sku_id": sku_id,
        "currency": currency, "revision": revision,
        "effective_from": effective_from.isoformat(), "state": state,
        "gross_unit": gross_unit, "vat_rate": vat_rate, "vat_basis": vat_basis,
        "source_evidence": source_evidence, "actor": actor, "request_key": request_key,
    }


def _digest(payload: dict) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class CatalogPriceVersion:
    id: int
    organization_id: int
    sku_id: int
    currency: str
    revision: int
    effective_from: date
    state: Literal["active", "withdrawn"]
    gross_unit: str | None
    vat_rate: str | None
    vat_basis: str | None
    source_evidence: str
    actor: str
    request_key: str
    content_digest: str

    def __post_init__(self) -> None:
        self.verify()

    def verify(self) -> None:
        if not isinstance(self.content_digest, str) or _DIGEST.fullmatch(self.content_digest) is None:
            raise PriceContractError("content_digest must be a lowercase SHA-256 hex digest")
        if self.content_digest != _digest(self.payload()):
            raise PriceContractError("published price content digest does not match its facts")

    def payload(self) -> dict:
        return _version_payload(
            id=self.id, organization_id=self.organization_id, sku_id=self.sku_id,
            currency=self.currency, revision=self.revision, effective_from=self.effective_from,
            state=self.state, gross_unit=self.gross_unit, vat_rate=self.vat_rate,
            vat_basis=self.vat_basis, source_evidence=self.source_evidence,
            actor=self.actor, request_key=self.request_key,
        )


def make_catalog_price_version(**fields) -> CatalogPriceVersion:
    """Build a validated frozen snapshot; no persistence or publication occurs."""
    payload = _version_payload(**fields)
    return CatalogPriceVersion(**fields, content_digest=_digest(payload))


def bind_price_version(
    version: CatalogPriceVersion, *, version_id: int, content_digest: str,
) -> CatalogPriceVersion:
    """Verify the separately bound database identity and immutable content hash."""
    if type(version) is not CatalogPriceVersion:
        raise PriceContractError("price version must be a frozen snapshot")
    _positive_id("version_id", version_id)
    version.verify()
    if version.id != version_id or version.content_digest != content_digest:
        raise PriceContractError("price version identity or content digest changed")
    return version


def select_price_version(
    versions: Iterable[CatalogPriceVersion], *, organization_id: int,
    sku_id: int, currency: str, on: date,
) -> CatalogPriceVersion | None:
    """Select one latest own SKU version; a withdrawal blocks older prices."""
    _positive_id("organization_id", organization_id)
    _positive_id("sku_id", sku_id)
    if not isinstance(currency, str) or _CURRENCY.fullmatch(currency) is None:
        raise PriceContractError("currency must be an explicit uppercase ISO-style code")
    if type(on) is not date:
        raise PriceContractError("on must be an exact date")
    applicable = []
    for version in versions:
        if type(version) is not CatalogPriceVersion:
            raise PriceContractError("versions must be frozen CatalogPriceVersion snapshots")
        if (version.organization_id, version.sku_id, version.currency) != (organization_id, sku_id, currency):
            continue
        version.verify()
        if version.effective_from <= on:
            applicable.append(version)
    if not applicable:
        return None
    rank = max((version.effective_from, version.revision) for version in applicable)
    top = [version for version in applicable if (version.effective_from, version.revision) == rank]
    if len(top) != 1:
        raise PriceContractError("ambiguous published price versions at the same effective rank")
    return top[0]


@dataclass(frozen=True, slots=True)
class GrossLine:
    gross_line: str
    net_line: str
    tax_line: str
    algorithm: str = ALGORITHM


def calculate_gross_line(*, quantity: str, gross_unit: str, vat_rate: str) -> GrossLine:
    """Calculate from gross once per line, independently of caller Decimal context."""
    qty = _exact_decimal("quantity", quantity, positive=True, maximum=_LIMIT)
    unit = _exact_decimal("gross_unit", gross_unit, positive=True, maximum=_LIMIT)
    rate = _exact_decimal("vat_rate", vat_rate, positive=False, maximum=Decimal("100.00"))
    with localcontext(_MONEY_CONTEXT):
        gross = (qty * unit).quantize(_CENT)
        if gross >= _LIMIT:
            raise PriceContractError("gross line exceeds its supported range")
        net = (gross * Decimal("100") / (Decimal("100") + rate)).quantize(_CENT)
        tax = gross - net
    return GrossLine(format(gross, ".2f"), format(net, ".2f"), format(tax, ".2f"))
