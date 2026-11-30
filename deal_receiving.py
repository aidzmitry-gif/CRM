"""Explicit receiving method for an owned deal, independent of the funnel."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import CheckConstraint, ForeignKey, String, text
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from core.domain.models import AuditLog
from core.runtime.deps import get_core, get_session
from core.services.auth import require_permission
from modules.sales.access import get_deal_access, lock_current_deal_writer
from modules.sales.accounting_ownership import DealOwnership

ReceivingMethod = Literal["courier", "pickup"]
router = APIRouter()
writer = require_permission("sales.deal.write")


class DealReceivingMethod(Base):
    __tablename__ = "deal_receiving_method"
    __table_args__ = (
        CheckConstraint("revision > 0", name="crm_deal_receiving_positive_revision"),
        CheckConstraint("method IN ('courier', 'pickup')", name="crm_deal_receiving_method_value"),
        {"schema": "sales"},
    )

    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_ownership.deal_id"), primary_key=True)
    method: Mapped[str | None] = mapped_column(String(16))
    revision: Mapped[int]


class ReceivingMethodChange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    organization_id: int = Field(gt=0, strict=True)
    expected_revision: int = Field(ge=0, le=2147483647, strict=True)
    method: ReceivingMethod | None


class ReceivingMethodState(BaseModel):
    organization_id: int
    deal_id: int
    revision: int
    method: ReceivingMethod | None


async def receiving_method_available(session) -> bool:
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regclass('sales.deal_receiving_method') IS NOT NULL"),
    ))


def _state(owner, row):
    return ReceivingMethodState(
        deal_id=owner.deal_id, organization_id=owner.organization_id,
        revision=row.revision if row else 0, method=row.method if row else None,
    )


async def _scope(session, deal_id, access, core, user, *, read_only):
    from modules.sales.deal_loss import lock_mutation

    deal, _, _ = await lock_mutation(
        session, deal_id, access, core, user, verify_ownership=True, read_only=read_only,
    )
    _, effective_user, _ = await lock_current_deal_writer(session, core, user, deal)
    owner = await session.get(DealOwnership, deal.id)
    if owner is None:
        raise HTTPException(409, "Подтвердите юрлицо сделки перед выбором способа получения")
    if not await receiving_method_available(session):
        raise HTTPException(409, "Выбор способа получения пока недоступен")
    return deal, effective_user, owner, await session.get(DealReceivingMethod, deal.id, populate_existing=True)


@router.get("/deals/{deal_id}/receiving-method", response_model=ReceivingMethodState)
async def read_receiving_method(
    deal_id: int, response: Response, session=Depends(get_session), core=Depends(get_core),
    user=Depends(writer), access=Depends(get_deal_access),
):
    response.headers["Cache-Control"] = "private, no-store"
    _, _, owner, row = await _scope(session, deal_id, access, core, user, read_only=True)
    return _state(owner, row)


@router.put("/deals/{deal_id}/receiving-method", response_model=ReceivingMethodState)
async def save_receiving_method(
    deal_id: int, data: ReceivingMethodChange, response: Response, session=Depends(get_session),
    core=Depends(get_core), user=Depends(writer), access=Depends(get_deal_access),
):
    from modules.sales.deal_loss import assert_not_pending

    response.headers["Cache-Control"] = "private, no-store"
    try:
        deal, effective_user, owner, row = await _scope(session, deal_id, access, core, user, read_only=False)
        before = _state(owner, row)
        if (data.organization_id, data.expected_revision) != (before.organization_id, before.revision):
            raise HTTPException(409, "Способ получения или юрлицо изменились. Обновите карточку")
        if data.method == before.method:
            await session.rollback()
            return before
        await assert_not_pending(session, deal_id)
        if row is None:
            row = DealReceivingMethod(deal_id=deal_id, revision=1, method=data.method)
            session.add(row)
        else:
            row.revision += 1
            row.method = data.method
        session.add(AuditLog(
            actor=effective_user.username, action="sales.deal.fields_updated", entity_ref=f"deal:{deal_id}",
            detail={
                "schema_version": 1, "deal_number": deal.number, "organization_id": owner.organization_id,
                "changes": {"receiving_method": {"before": before.method, "after": row.method}},
                "receiving_method_revision": row.revision,
            },
        ))
        saved = _state(owner, row)
        await session.commit()
        return saved
    except Exception:
        await session.rollback()
        raise
