"""Internal event derived from a deal field change."""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.domain.models import Sku
from core.runtime.core import Core
from modules.sales.models import Deal, DealItem


async def emit_ship_deadline(session: AsyncSession, core: Core, deal: Deal) -> None:
    """Сигнал в закупки о крайней дате отгрузки сделки (``sales.deal.ship_deadline.set``).

    Несёт дату + сводку штрафа за опоздание + позиции (sku/qty) — чтобы закупки видели риск
    срыва и что закупать к сроку. Новое ребро sales→procurement (потребитель подключится позже).
    """
    items_rows = (
        await session.execute(select(DealItem).where(DealItem.deal_id == deal.id))
    ).scalars().all()
    sku_ids = [r.sku_id for r in items_rows]
    sku_map: dict[int, Sku] = {}
    if sku_ids:
        sku_map = {
            s.id: s for s in (
                await session.execute(select(Sku).where(Sku.id.in_(sku_ids)))
            ).scalars().all()
        }
    items = [
        {
            "sku_code": sku_map[r.sku_id].code if r.sku_id in sku_map else "",
            "title": sku_map[r.sku_id].title if r.sku_id in sku_map else "",
            "qty": float(r.qty),
        }
        for r in items_rows
    ]
    core.event_bus.emit(
        session,
        "sales.deal.ship_deadline.set",
        {
            "deal_id": deal.id,
            "number": deal.number,
            "counterparty": deal.counterparty,
            "ship_deadline": deal.ship_deadline,
            "penalty_rate_pct": (
                float(deal.penalty_rate_pct) if deal.penalty_rate_pct is not None else None
            ),
            "penalty_cap_pct": (
                float(deal.penalty_cap_pct) if deal.penalty_cap_pct is not None else None
            ),
            "penalty_terms": deal.penalty_terms,
            "items": items,
            "actor": "sales",
            "entity_ref": f"deal:{deal.id}",
        },
    )
