"""Private HTTP adapter for organization-scoped catalog price versions."""

from __future__ import annotations

import inspect
import re
from datetime import date, datetime
from typing import Literal

from fastapi import APIRouter, Depends, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr, field_validator
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse, Response

from config.settings import get_settings
from core.runtime.deps import get_session
from core.services.auth import CurrentUser, get_current_user
from modules.accounting.service import AccountingError
from modules.sales.catalog_price_access import (
    CatalogPriceAuthorizationError,
    authorize_catalog_price_reader,
    publish_price_as_user,
    save_price_settings_as_user,
)
from modules.sales.catalog_price_store import (
    CatalogPriceSettingsCommand,
    PricePublicationCommand,
    PricePublicationConflict,
    PricePublicationInvalid,
    current_price,
    current_price_settings,
    price_history,
    read_price_settings_currency_active,
)
from modules.sales.catalog_pricing import CatalogPriceVersion, PriceContractError

_ASCII_INTEGER = re.compile(r"[0-9]+\Z", re.ASCII)
_ISO_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z", re.ASCII)
_CURRENCY = re.compile(r"[A-Z]{3}\Z", re.ASCII)


class CatalogPricePublicationIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sku_id: StrictInt = Field(gt=0)
    currency: StrictStr
    expected_revision: StrictInt = Field(ge=0)
    expected_installation_revision: StrictInt = Field(gt=0)
    effective_from: StrictStr
    state: Literal["active", "withdrawn"]
    gross_unit: StrictStr | None
    vat_rate: StrictStr | None
    vat_basis: StrictStr | None
    source_evidence: StrictStr = Field(min_length=1, max_length=1000)
    request_key: StrictStr = Field(min_length=1, max_length=160)

    @field_validator("effective_from")
    @classmethod
    def strict_iso_date(cls, value: str) -> str:
        if not _ISO_DATE.fullmatch(value):
            raise ValueError("effective_from must be YYYY-MM-DD")
        try:
            parsed = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError("effective_from is not a calendar date") from exc
        if parsed.isoformat() != value:
            raise ValueError("effective_from must be canonical YYYY-MM-DD")
        return value

    @field_validator("currency")
    @classmethod
    def strict_currency(cls, value: str) -> str:
        if not _CURRENCY.fullmatch(value):
            raise ValueError("currency must be three uppercase ASCII letters")
        return value


class CatalogPriceVersionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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
    content_digest: str


class CatalogPriceCurrentOut(BaseModel):
    organization_id: int
    sku_id: int
    currency: str
    as_of: date
    installation_revision: int
    version: CatalogPriceVersionOut | None


class CatalogPriceHistoryOut(BaseModel):
    organization_id: int
    sku_id: int
    currency: str
    installation_revision: int
    before_revision: int | None
    limit: int
    versions: list[CatalogPriceVersionOut]


class CatalogPriceSettingsIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Required even when null: omission must never silently clear a setting.
    currency: StrictStr | None
    expected_revision: StrictInt = Field(ge=0, lt=2_147_483_647)
    expected_installation_revision: StrictInt = Field(gt=0, le=2_147_483_647)
    request_key: StrictStr = Field(min_length=1, max_length=160)

    @field_validator("currency")
    @classmethod
    def strict_currency(cls, value: str | None) -> str | None:
        if value is not None and not _CURRENCY.fullmatch(value):
            raise ValueError("currency must be null or three uppercase ASCII letters")
        return value


class CatalogPriceSettingsOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    organization_id: int
    currency: str | None
    revision: int
    actor: str | None
    created_at: datetime | None


class CatalogPriceSettingsReadOut(CatalogPriceSettingsOut):
    currency_active: bool | None


def _database_unavailable(error: BaseException) -> bool:
    pending = [error]
    visited: set[int] = set()
    while pending:
        current = pending.pop()
        if id(current) in visited:
            continue
        visited.add(id(current))
        if isinstance(current, DBAPIError) and current.connection_invalidated:
            return True
        if isinstance(current, ConnectionError):
            return True
        sqlstate = getattr(current, "sqlstate", None) or getattr(current, "pgcode", None)
        if sqlstate in {"08000", "08001", "08003", "08004", "08006", "08007", "08P01"}:
            return True
        for linked in (current.__cause__, current.__context__, getattr(current, "orig", None)):
            if isinstance(linked, BaseException):
                pending.append(linked)
    return False


async def _framework_error_response(request: Request, error: Exception) -> Response:
    for exception_type in type(error).__mro__:
        handler = request.app.exception_handlers.get(exception_type)
        if handler is not None:
            response = handler(request, error)
            return await response if inspect.isawaitable(response) else response
    return JSONResponse({"detail": "Request failed"}, status_code=error.status_code)


async def _error_response(request: Request, error: Exception) -> Response:
    if _database_unavailable(error):
        return JSONResponse({"detail": "Price service is temporarily unavailable"}, status_code=503)
    if isinstance(error, CatalogPriceAuthorizationError):
        return JSONResponse({"detail": "Catalog price access denied"}, status_code=403)
    if isinstance(error, AccountingError) and error.args == ("Organization not found",):
        return JSONResponse({"detail": "Catalog price access denied"}, status_code=403)
    if isinstance(error, PricePublicationConflict):
        return JSONResponse({"detail": "Catalog price context or revision changed"}, status_code=409)
    if isinstance(error, PricePublicationInvalid):
        return JSONResponse({"detail": "Invalid catalog price request"}, status_code=422)
    if isinstance(error, (HTTPException, RequestValidationError)):
        return await _framework_error_response(request, error)
    return JSONResponse({"detail": "Internal Server Error"}, status_code=500)


class PrivateNoStoreRoute(APIRoute):
    """Keep catalog responses private and uncached, including handled failures."""

    def get_route_handler(self):
        original = super().get_route_handler()

        async def handler(request: Request) -> Response:
            try:
                response = await original(request)
            except Exception as exc:
                response = await _error_response(request, exc)
            response.headers["Cache-Control"] = "private, no-store"
            return response

        return handler


router = APIRouter(route_class=PrivateNoStoreRoute)


def _ascii_integer(value: str, name: str, *, minimum: int = 1, maximum: int = 2_147_483_647) -> int:
    if len(value) > 10 or not _ASCII_INTEGER.fullmatch(value):
        raise HTTPException(422, f"{name} must be an ASCII integer")
    parsed = int(value)
    if parsed < minimum or parsed > maximum:
        raise HTTPException(422, f"{name} is outside its supported range")
    return parsed


def _ascii_date(value: str, name: str) -> date:
    if not _ISO_DATE.fullmatch(value):
        raise HTTPException(422, f"{name} must be YYYY-MM-DD")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise HTTPException(422, f"{name} is not a calendar date") from exc
    if parsed.isoformat() != value:
        raise HTTPException(422, f"{name} must be canonical YYYY-MM-DD")
    return parsed


def _query_currency(value: str) -> str:
    if not _CURRENCY.fullmatch(value):
        raise HTTPException(422, "currency must be three uppercase ASCII letters")
    return value


def _version_out(version: CatalogPriceVersion) -> CatalogPriceVersionOut:
    return CatalogPriceVersionOut.model_validate(version)


@router.post(
    "/organizations/{org_id}/catalog-price-versions",
    response_model=CatalogPriceVersionOut,
)
async def publish_catalog_price(
    org_id: str,
    payload: CatalogPricePublicationIn,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
):
    try:
        organization_id = _ascii_integer(org_id, "org_id")
        try:
            command = PricePublicationCommand(
                organization_id=organization_id,
                sku_id=payload.sku_id,
                currency=payload.currency,
                expected_revision=payload.expected_revision,
                expected_installation_revision=payload.expected_installation_revision,
                effective_from=_ascii_date(payload.effective_from, "effective_from"),
                state=payload.state,
                gross_unit=payload.gross_unit,
                vat_rate=payload.vat_rate,
                vat_basis=payload.vat_basis,
                source_evidence=payload.source_evidence,
                request_key=payload.request_key,
            )
        except PriceContractError as exc:
            raise HTTPException(422, "Invalid catalog price request") from exc
        version = await publish_price_as_user(
            session, command, user, auth_mode=get_settings().auth_mode,
        )
        result = _version_out(version)
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise


@router.get(
    "/organizations/{org_id}/skus/{sku_id}/catalog-price",
    response_model=CatalogPriceCurrentOut,
)
async def read_current_catalog_price(
    org_id: str,
    sku_id: str,
    currency: str = Query(...),
    as_of: str = Query(...),
    expected_installation_revision: str = Query(...),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
):
    try:
        organization_id = _ascii_integer(org_id, "org_id")
        sku_id_value = _ascii_integer(sku_id, "sku_id")
        currency_value = _query_currency(currency)
        as_of_value = _ascii_date(as_of, "as_of")
        installation_revision = _ascii_integer(
            expected_installation_revision, "expected_installation_revision",
        )
        await authorize_catalog_price_reader(
            session, organization_id, installation_revision, user,
            auth_mode=get_settings().auth_mode,
        )
        version = await current_price(
            session, organization_id=organization_id, sku_id=sku_id_value,
            currency=currency_value, on=as_of_value,
        )
        result = CatalogPriceCurrentOut(
            organization_id=organization_id,
            sku_id=sku_id_value,
            currency=currency_value,
            as_of=as_of_value,
            installation_revision=installation_revision,
            version=None if version is None else _version_out(version),
        )
        await session.rollback()
        return result
    except Exception:
        await session.rollback()
        raise


@router.get(
    "/organizations/{org_id}/skus/{sku_id}/catalog-price-versions",
    response_model=CatalogPriceHistoryOut,
)
async def read_catalog_price_history(
    org_id: str,
    sku_id: str,
    currency: str = Query(...),
    expected_installation_revision: str = Query(...),
    before_revision: str | None = Query(None),
    limit: str = Query("50"),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
):
    try:
        organization_id = _ascii_integer(org_id, "org_id")
        sku_id_value = _ascii_integer(sku_id, "sku_id")
        currency_value = _query_currency(currency)
        installation_revision = _ascii_integer(
            expected_installation_revision, "expected_installation_revision",
        )
        cursor = None if before_revision is None else _ascii_integer(before_revision, "before_revision")
        page_limit = _ascii_integer(limit, "limit", maximum=100)
        await authorize_catalog_price_reader(
            session, organization_id, installation_revision, user,
            auth_mode=get_settings().auth_mode,
        )
        versions = await price_history(
            session, organization_id=organization_id, sku_id=sku_id_value,
            currency=currency_value, before_revision=cursor, limit=page_limit,
        )
        result = CatalogPriceHistoryOut(
            organization_id=organization_id,
            sku_id=sku_id_value,
            currency=currency_value,
            installation_revision=installation_revision,
            before_revision=cursor,
            limit=page_limit,
            versions=[_version_out(version) for version in versions],
        )
        await session.rollback()
        return result
    except Exception:
        await session.rollback()
        raise


@router.get(
    "/organizations/{org_id}/catalog-price-settings",
    response_model=CatalogPriceSettingsReadOut,
)
async def read_catalog_price_settings(
    org_id: str,
    expected_installation_revision: str = Query(...),
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
):
    try:
        organization_id = _ascii_integer(org_id, "org_id")
        installation_revision = _ascii_integer(
            expected_installation_revision, "expected_installation_revision",
        )
        await authorize_catalog_price_reader(
            session, organization_id, installation_revision, user,
            auth_mode=get_settings().auth_mode,
        )
        setting = await current_price_settings(session, organization_id=organization_id)
        currency_active = await read_price_settings_currency_active(session, currency=setting.currency)
        result = CatalogPriceSettingsReadOut(
            **CatalogPriceSettingsOut.model_validate(setting).model_dump(),
            currency_active=currency_active,
        )
        await session.rollback()
        return result
    except Exception:
        await session.rollback()
        raise


@router.put(
    "/organizations/{org_id}/catalog-price-settings",
    response_model=CatalogPriceSettingsOut,
)
async def update_catalog_price_settings(
    org_id: str,
    payload: CatalogPriceSettingsIn,
    session: AsyncSession = Depends(get_session),
    user: CurrentUser = Depends(get_current_user),
):
    try:
        organization_id = _ascii_integer(org_id, "org_id")
        try:
            command = CatalogPriceSettingsCommand(
                organization_id=organization_id, currency=payload.currency,
                expected_revision=payload.expected_revision,
                expected_installation_revision=payload.expected_installation_revision,
                request_key=payload.request_key,
            )
        except PriceContractError as exc:
            raise HTTPException(422, "Invalid catalog price settings request") from exc
        setting = await save_price_settings_as_user(
            session, command, user, auth_mode=get_settings().auth_mode,
        )
        result = CatalogPriceSettingsOut.model_validate(setting)
        await session.commit()
        return result
    except Exception:
        await session.rollback()
        raise
