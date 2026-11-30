"""Organization-scoped facsimile settings and immutable document attachments."""

from __future__ import annotations

import binascii
from base64 import b64decode
from collections.abc import AsyncIterator
from datetime import date, datetime
from io import BytesIO
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from PIL import Image
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints
from sqlalchemy import (
    JSON,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    func,
    select,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

from config.settings import get_settings
from core.db.base import Base
from core.runtime.deps import get_session
from core.services.auth import CurrentUser, get_current_user
from modules.accounting.models import Organization
from modules.sales.catalog_price_routes import _error_response
from modules.sales.crm_config_access import (
    CRMConfigAccessError,
    CRMConfigContextConflict,
    authorize_crm_config,
)

MINSK = ZoneInfo("Europe/Minsk")
_MAX_BYTES = 1_000_000
_MAX_PIXELS = 25_000_000
_IMAGE_PREFIXES = {"data:image/png;base64": "PNG", "data:image/jpeg;base64": "JPEG"}
_Id = Annotated[int, Path(gt=0, le=2_147_483_647)]
_Text = Annotated[str, StringConstraints(strip_whitespace=True, max_length=120)]
_Image = Annotated[str, StringConstraints(max_length=1_333_360)]
_Revision = Annotated[int, Field(strict=True, ge=0, le=2_147_483_647)]


async def _transaction(session: AsyncSession = Depends(get_session)) -> AsyncIterator[AsyncSession]:
    async with session.begin():
        yield session


Transaction = Annotated[AsyncSession, Depends(_transaction, scope="function")]


class DocumentBrandingRevision(Base):
    __tablename__ = "document_branding_revision"
    __table_args__ = (
        CheckConstraint("revision > 0", name="document_branding_revision_positive"),
        CheckConstraint("restored_from < revision", name="document_branding_restore_prior"),
        ForeignKeyConstraint(
            ["organization_id", "restored_from"],
            ["sales.document_branding_revision.organization_id", "sales.document_branding_revision.revision"],
            name="document_branding_restore_scope",
        ),
        {"schema": "sales"},
    )

    organization_id: Mapped[int] = mapped_column(
        ForeignKey("accounting.organization.id"), primary_key=True,
    )
    revision: Mapped[int] = mapped_column(primary_key=True)
    settings: Mapped[dict] = mapped_column(JSON)
    changes: Mapped[list[str]] = mapped_column(JSON)
    actor_user_id: Mapped[int] = mapped_column(ForeignKey("app_user.id"))
    restored_from: Mapped[int | None]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class BrandingSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    signer: _Text = ""
    position: _Text = ""
    valid_until: date | None = None
    basis_confirmed: StrictBool = False
    invoice: StrictBool = False
    contract: StrictBool = False
    signature_data_url: _Image | None = None
    stamp_data_url: _Image | None = None


class BrandingChange(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_revision: _Revision
    settings: BrandingSettings | None = None
    restore_from: Annotated[int, Field(strict=True, gt=0, le=2_147_483_647)] | None = None


class BrandingRoute(APIRoute):
    def get_route_handler(self):
        original = super().get_route_handler()

        async def handler(request: Request):
            try:
                response = await original(request)
            except RequestValidationError:
                response = JSONResponse({"detail": "Проверьте поля настроек и формат изображений."}, status_code=422)
            except Exception as error:
                response = await _error_response(request, error)
            response.headers["Cache-Control"] = "private, no-store"
            return response

        return handler


router = APIRouter(
    prefix="/organizations/{org_id}/document-branding",
    tags=["Подпись и печать"],
    route_class=BrandingRoute,
)


async def _director(session, org_id, installation_revision, user):
    if "director" not in user.roles:
        raise HTTPException(403, "Настройки доступны директору выбранного юрлица.")
    try:
        authority = await authorize_crm_config(
            session, org_id, installation_revision, user, auth_mode=get_settings().auth_mode,
        )
    except CRMConfigContextConflict:
        raise HTTPException(409, {
            "code": "installation_context_changed",
            "message": "Юрлицо или настройка установки изменились.",
        }) from None
    except CRMConfigAccessError:
        raise HTTPException(403, "Настройки доступны директору выбранного юрлица.") from None
    if authority.authority != "director":
        raise HTTPException(403, "Настройки доступны директору выбранного юрлица.")
    return authority


async def _current(session, org_id):
    return await session.scalar(
        select(DocumentBrandingRevision).where(DocumentBrandingRevision.organization_id == org_id)
        .order_by(DocumentBrandingRevision.revision.desc()).limit(1),
    )


def _validate_image(source: str) -> None:
    try:
        prefix, separator, encoded = source.partition(",")
        expected_format = _IMAGE_PREFIXES.get(prefix)
        if not separator or not expected_format:
            raise ValueError
        raw = b64decode(encoded, validate=True)
        if not raw or len(raw) > _MAX_BYTES:
            raise ValueError
        with Image.open(BytesIO(raw), formats=[expected_format]) as img:
            if img.width * img.height > _MAX_PIXELS or getattr(img, "n_frames", 1) != 1:
                raise ValueError
            img.verify()
        with Image.open(BytesIO(raw), formats=[expected_format]) as img:
            img.load()
    except (ValueError, binascii.Error, OSError, SyntaxError, Image.DecompressionBombError):
        raise HTTPException(422, "Выберите исправный PNG или JPG до 1 МБ и 25 млн пикселей.") from None


def _validate_settings(candidate: BrandingSettings, baseline: BrandingSettings) -> None:
    for key in ("signature_data_url", "stamp_data_url"):
        image = getattr(candidate, key)
        if image is not None and image != getattr(baseline, key):
            _validate_image(image)
    if candidate.invoice or candidate.contract:
        if not (candidate.signer and candidate.position and candidate.basis_confirmed
                and candidate.valid_until and candidate.valid_until >= datetime.now(MINSK).date()
                and (candidate.signature_data_url or candidate.stamp_data_url)):
            raise HTTPException(422, "Укажите подписанта, действующий срок и основание применения.")


async def _state(session, org_id, current):
    history = (await session.execute(
        select(DocumentBrandingRevision.revision, DocumentBrandingRevision.created_at,
               DocumentBrandingRevision.actor_user_id, DocumentBrandingRevision.changes,
               DocumentBrandingRevision.restored_from)
        .where(DocumentBrandingRevision.organization_id == org_id)
        .order_by(DocumentBrandingRevision.revision.desc()),
    )).mappings().all()
    return {
        "organization_id": org_id,
        "revision": current.revision if current else 0,
        "settings": current.settings if current else BrandingSettings().model_dump(mode="json"),
        "history": [dict(row) for row in history],
    }


@router.get("")
async def get_settings_view(
    org_id: _Id, installation_revision: Annotated[int, Query(gt=0, le=2_147_483_647)],
    session: Transaction,
    user: CurrentUser = Depends(get_current_user),
):
    await _director(session, org_id, installation_revision, user)
    return await _state(session, org_id, await _current(session, org_id))


@router.put("")
async def save_settings_view(
    org_id: _Id, installation_revision: Annotated[int, Query(gt=0, le=2_147_483_647)],
    change: BrandingChange,
    session: Transaction,
    user: CurrentUser = Depends(get_current_user),
):
    if (change.settings is None) == (change.restore_from is None):
        raise HTTPException(422, "Укажите настройки или одну версию для восстановления.")
    authority = await _director(session, org_id, installation_revision, user)
    current = await _current(session, org_id)
    revision = current.revision if current else 0
    if revision != change.expected_revision:
        raise HTTPException(409, "Настройки уже изменились. Обновите страницу.")
    baseline = BrandingSettings.model_validate(current.settings) if current else BrandingSettings()
    if change.restore_from is not None:
        source = await session.get(DocumentBrandingRevision, (org_id, change.restore_from))
        if source is None:
            raise HTTPException(404, "Версия не найдена.")
        candidate = BrandingSettings.model_validate(source.settings)
    else:
        candidate = change.settings
    assert candidate is not None
    await run_in_threadpool(_validate_settings, candidate, baseline)
    changed = [
        key for key, value in candidate.model_dump().items() if value != getattr(baseline, key)
    ]
    if not changed:
        return await _state(session, org_id, current)
    new = DocumentBrandingRevision(
        organization_id=org_id, revision=revision + 1, actor_user_id=authority.actor_user_id,
        settings=candidate.model_dump(mode="json"), changes=changed, restored_from=change.restore_from,
    )
    session.add(new)
    await session.flush()
    return await _state(session, org_id, new)


async def attachment(
    session: AsyncSession, org_id: int, seller_unp: str, kind: Literal["invoice", "contract"],
    document_date: date,
) -> tuple[dict, dict] | None:
    if not seller_unp or seller_unp != await session.scalar(
        select(Organization.unp).where(Organization.id == org_id),
    ):
        return None
    row = await _current(session, org_id)
    if row is None or not row.settings[kind]:
        return None
    settings = BrandingSettings.model_validate(row.settings)
    today = datetime.now(MINSK).date()
    if settings.valid_until is None or not (
        row.created_at.astimezone(MINSK).date() <= document_date <= settings.valid_until
        and today <= settings.valid_until
    ):
        return None
    metadata = {"organization_id": org_id, "revision": row.revision,
                "signer": settings.signer, "position": settings.position}
    assets = {"signature_data_url": settings.signature_data_url, "stamp_data_url": settings.stamp_data_url}
    return metadata, assets
