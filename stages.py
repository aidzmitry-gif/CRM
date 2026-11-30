"""Стадии воронки «Новые клиенты» — источник истины для доски и группировки.

Цвета — для UI; порядок в списке = порядок колонок на канбане.
9 стадий «Сделок 2.0» (цена ДО встречи) — см. coordination/sales-2.0-contract.md.
"""

from fastapi import HTTPException
from sqlalchemy import exists, insert, literal, or_, select, text, union_all
from sqlalchemy.ext.asyncio import AsyncSession

ORGANIZATION_STAGE_PREFIX = "crmorg-"


def global_stage_filter():
    from modules.sales.models import Stage

    return ~Stage.code.startswith(ORGANIZATION_STAGE_PREFIX)


async def organization_stage_schema(session: AsyncSession) -> bool:
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regclass('sales.crm_organization_stage') IS NOT NULL")
    ))


async def stage_scope_filter(session: AsyncSession, organization_id: int | None):
    if organization_id is None or not await organization_stage_schema(session):
        return global_stage_filter()
    from modules.sales.models import CrmOrganizationStage, Stage

    owned = exists().where(
        CrmOrganizationStage.code == Stage.code,
        CrmOrganizationStage.organization_id == organization_id,
        CrmOrganizationStage.retired_at.is_(None),
    ).correlate(Stage)
    return or_(global_stage_filter(), owned)

STAGES: list[dict] = [
    {"id": "new", "title": "Новая заявка", "color": "#3B82F6"},
    {"id": "qual", "title": "Квалифицирован", "color": "#8B5CF6"},
    {"id": "price_req", "title": "Цена запрошена", "color": "#F59E0B"},
    {"id": "has_price", "title": "Есть цена", "color": "#EAB308"},
    {"id": "meeting", "title": "Встреча назначена", "color": "#14B8A6"},
    {"id": "invoice", "title": "Счёт отправлен", "color": "#0EA5E9"},
    {"id": "protected", "title": "Счёт защищён", "color": "#6366F1"},
    {"id": "contract", "title": "Договор/предоплата", "color": "#10B981"},
    {"id": "won", "title": "Успех", "color": "#22C55E"},
    {"id": "cond_lost", "title": "Условный отказ", "color": "#F97316"},
    {"id": "lost", "title": "Отказ", "color": "#EF4444"},
]

# Стадии, в которых сделка считается закрытой (исключаются из «висяков»).
# cond_lost — реанимируемый, НЕ терминал.
TERMINAL_STAGES: frozenset[str] = frozenset({"won", "lost"})

# Дефолтная вероятность закрытия (%) по стадии (SALES-44).
PROBABILITY_BY_STAGE: dict[str, int] = {
    "new":        10,
    "qual":       25,
    "price_req":  35,
    "has_price":  45,
    "meeting":    55,
    "invoice":    70,
    "protected":  85,
    "contract":   95,
    "won":       100,
    "cond_lost":   5,
    "lost":        0,
}

# Быстрый lookup: id → dict (для валидации и UI).
STAGE_BY_ID: dict[str, dict] = {s["id"]: s for s in STAGES}

# Тип стадии для редактора (Сделки 2.0): успех/отказы — особые, прочие — normal.
KIND_BY_STAGE: dict[str, str] = {"won": "won", "cond_lost": "cond_lost", "lost": "lost"}

# Дефолтная воронка — для legacy-сделок без явного значения и для сидов канона.
DEFAULT_FUNNEL = "new_clients"
INCOMING_DEAL_STAGE = "new"

# Справочник воронок (полоса CRM, мульти-воронки). Расширяется через редактор/миграции.
FUNNELS: list[dict] = [
    {"code": "new_clients", "title": "Новые клиенты"},
    {"code": "repeat_clients", "title": "Постоянные клиенты"},
    {"code": "tenders", "title": "Тендеры"},
]

# Канон «Постоянные клиенты»: укороченная воронка (перезаказ, цена уже известна) +
# терминалы успех/отказ. ``cond_lost`` опускаем — для перезаказов это шумная стадия.
REPEAT_STAGES: list[tuple[str, str, int, str, str]] = [
    # (code, title, probability, kind, color)
    ("rp_request", "Запрос повтор", 30, "normal", "#3B82F6"),
    ("rp_invoice", "Счёт повтор", 70, "normal", "#0EA5E9"),
    ("rp_contract", "Договор/предоплата", 90, "normal", "#10B981"),
    ("rp_won", "Успех", 100, "won", "#22C55E"),
    ("rp_lost", "Отказ", 0, "lost", "#EF4444"),
]

# Канон «Тендеры»: воронка госзакупок/конкурсов (цвета — sales-board-mockup.html, ~1899-1910).
TENDER_STAGES: list[tuple[str, str, int, str, str]] = [
    # (code, title, probability, kind, color)
    ("tn_announced", "Объявлен", 15, "normal", "#3B82F6"),
    ("tn_submitted", "Заявка подана", 35, "normal", "#F59E0B"),
    ("tn_bidding", "Торги", 60, "normal", "#14B8A6"),
    ("tn_won", "Выигран", 100, "won", "#22C55E"),
    ("tn_lost", "Проигран", 0, "lost", "#EF4444"),
]


def canonical_stages() -> list[dict]:
    """Канон всех воронок как полные строки — сид таблицы ``sales.stage``, фолбэк редактора.

    Возвращает воронку «Новые клиенты» (11 стадий) + «Постоянные клиенты» (5 стадий) +
    «Тендеры» (5 стадий). ``sort_order`` уникален в пределах воронки (порядок колонок доски).
    """
    rows: list[dict] = [
        {
            "code": s["id"],
            "title": s["title"],
            "sort_order": i,
            "probability": PROBABILITY_BY_STAGE.get(s["id"], 0),
            "kind": KIND_BY_STAGE.get(s["id"], "normal"),
            "color": s["color"],
            "is_active": True,
            "funnel": "new_clients",
        }
        for i, s in enumerate(STAGES)
    ]
    rows += [
        {
            "code": code,
            "title": title,
            "sort_order": i,
            "probability": prob,
            "kind": kind,
            "color": color,
            "is_active": True,
            "funnel": "repeat_clients",
        }
        for i, (code, title, prob, kind, color) in enumerate(REPEAT_STAGES)
    ]
    rows += [
        {
            "code": code,
            "title": title,
            "sort_order": i,
            "probability": prob,
            "kind": kind,
            "color": color,
            "is_active": True,
            "funnel": "tenders",
        }
        for i, (code, title, prob, kind, color) in enumerate(TENDER_STAGES)
    ]
    return rows


async def seed_empty_sqlite_stage_catalog(session: AsyncSession) -> None:
    """Materialize the existing fallback in one write on the SQLite development path."""
    from modules.sales.models import Stage

    table = Stage.__table__
    defaults = canonical_stages()
    columns = tuple(defaults[0])
    canonical_rows = union_all(*(
        select(*(literal(row[key], type_=table.c[key].type).label(key) for key in columns))
        for row in defaults
    )).subquery()
    # Guard the whole batch at the point of the write. A catalog saved by a
    # competing writer after the first GET read takes precedence over the fallback.
    rows = select(*canonical_rows.c).where(~select(table.c.id).exists())
    await session.execute(insert(table).from_select(columns, rows))


async def lock_stage_catalog(session: AsyncSession, *, editing: bool = False) -> None:
    """Keep stage validation and the ensuing write in the same PostgreSQL lock window."""
    if session.get_bind().dialect.name == "postgresql":
        # Take the relation lock before the 0130 trigger takes its advisory lock.
        mode = "SHARE ROW EXCLUSIVE" if editing else "SHARE"
        await session.execute(text(f"LOCK TABLE sales.stage IN {mode} MODE"))


async def require_incoming_deal_stage(session: AsyncSession, funnel: str = DEFAULT_FUNNEL) -> None:
    """Keep the configured starting stage valid through the caller's write."""
    from modules.sales.models import Stage

    current = (await session.execute(
        select(Stage.kind, Stage.is_active)
        .where(Stage.funnel == funnel, Stage.code == INCOMING_DEAL_STAGE)
        .with_for_update(read=True, of=Stage),
    )).one_or_none()
    if current is not None and current.kind == "normal" and current.is_active:
        return
    if (current is None and funnel == DEFAULT_FUNNEL
            and await session.scalar(select(Stage.id).where(global_stage_filter()).limit(1)) is None):
        # Empty installations use the same canonical start as the board.
        return
    raise HTTPException(409, "Начальная стадия CRM должна быть активной обычной стадией")


async def active_board_stages(
    session: AsyncSession, funnel: str = DEFAULT_FUNNEL, *, organization_id: int | None = None,
) -> list[dict]:
    """Active stages in board order, using the canon only before the first configuration."""
    from modules.sales.models import Stage

    rows = (await session.scalars(
        select(Stage).where(
            Stage.is_active, Stage.funnel == funnel, await stage_scope_filter(session, organization_id),
        ).order_by(Stage.sort_order, Stage.id)
    )).all()
    if rows:
        return [
            {"id": row.code, "title": row.title, "description": row.description,
             "color": row.color, "probability": row.probability, "kind": row.kind}
            for row in rows
        ]
    if await session.scalar(select(Stage.id).where(global_stage_filter()).limit(1)) is not None:
        return []
    return [
        {"id": row["code"], "title": row["title"], "color": row["color"],
         "probability": row["probability"], "kind": row["kind"]}
        for row in canonical_stages() if row["funnel"] == funnel and row["is_active"]
    ]


async def active_stage_catalog(
    session: AsyncSession, *, organization_id: int | None = None,
) -> dict[tuple[str, str], dict]:
    """The same active catalog as the board, across all funnels."""
    from modules.sales.models import Stage

    rows = (await session.execute(
        select(Stage.funnel, Stage.code, Stage.title, Stage.kind, Stage.is_active).where(
            await stage_scope_filter(session, organization_id),
        )
    )).mappings().all()
    return {(row["funnel"], row["code"]): dict(row)
            for row in rows or canonical_stages() if row["is_active"]}
