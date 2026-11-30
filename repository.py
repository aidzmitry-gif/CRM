"""Репозиторий сделок модуля Sales."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from core.db.repository import Repository
from modules.sales.models import Deal, DealStageEvent
from modules.sales.schemas import DealCreate


class DealRepository(Repository[Deal]):
    model = Deal

    async def create(self, data: DealCreate, *, stage_actor: str | None = None) -> Deal:
        deal = await self.add(Deal(**data.model_dump()))
        if stage_actor is not None:
            record_initial_stage(self.session, deal, by=stage_actor)
        return deal


def record_initial_stage(session: AsyncSession, deal: Deal, *, by: str) -> None:
    deal.stage_changed_at = deal.created_at
    session.add(DealStageEvent(
        deal_id=deal.id, from_stage=None, to_stage=deal.stage,
        changed_by=by, changed_at=deal.created_at,
    ))


def _utcnow() -> datetime:
    # наивный UTC — единообразно для SQLite и PostgreSQL
    return datetime.now(timezone.utc).replace(tzinfo=None)


def record_stage(
    session: AsyncSession, deal: Deal, to_stage: str, by: str = "",
    *, win_intent_key: str | None = None,
) -> DealStageEvent:
    """Единая точка смены стадии сделки (SALES-43): пишет историю и денормализует
    ``stage_changed_at``. Не коммитит — границей транзакции владеет вызывающий код.

    Используется из роутов (drag&drop / win / lose) и из обработчика
    ``logistics.shipment.delivered`` — чтобы стадия, дата и история не разъехались.
    """
    stage_event = DealStageEvent(
            deal_id=deal.id,
            from_stage=deal.stage,
            to_stage=to_stage,
            changed_by=by,
            changed_at=_utcnow(),
            win_intent_key=win_intent_key,
        )
    session.add(stage_event)
    deal.stage = to_stage
    deal.stage_changed_at = _utcnow()
    return stage_event
