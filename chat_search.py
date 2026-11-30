"""Search the authorized customer conversation archive by deal or message."""

from datetime import datetime

from fastapi import HTTPException
from pydantic import BaseModel
from sqlalchemy import and_, case, func, or_, select

from core.domain.installation import PlatformInstallation
from modules.sales.access import scope_deals
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.models import Deal, Message

UPPER_CYRILLIC = "АБВГДЕЁЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯІЎ"
LOWER_CYRILLIC = UPPER_CYRILLIC.lower().replace("ё", "е")


class ChatSearchHit(BaseModel):
    deal_id: int
    number: str
    company: str
    message_id: int
    channel: str
    direction: str
    created_at: datetime
    title_match: bool
    message_matches: int
    snippet: str
    href: str


class ChatSearchPage(BaseModel):
    rows: list[ChatSearchHit]
    next_cursor: str | None


def scope_chat_deals(statement, access):
    """Exclude conversations explicitly bound to another accounting organization."""
    active_organization = select(PlatformInstallation.organization_id).where(
        PlatformInstallation.id == 1,
    ).scalar_subquery()
    other_book = select(DealOwnership.deal_id).where(
        DealOwnership.deal_id == Deal.id,
        DealOwnership.organization_id.is_distinct_from(active_organization),
    ).correlate(Deal).exists()
    return scope_deals(statement, access).where(~other_book)


def _search_text(text: str) -> str:
    return text.lower().replace("ё", "е")


def _snippet(text: str, terms: list[str], message_matches: int) -> str:
    normalized = _search_text(text)
    offsets = [normalized.find(term) for term in terms] if message_matches else []
    first = min((value for value in offsets if value >= 0), default=0)
    start = max(0, first - 44)
    end = start + 240
    return ("…" if start else "") + text[start:end] + ("…" if len(text) > end else "")


async def search_chat_archive(session, access, query: str, limit: int, cursor: str | None) -> ChatSearchPage:
    terms = list(dict.fromkeys(_search_text(query).split()))
    if not terms:
        raise HTTPException(422, "Введите текст поиска")
    if len(terms) > 12:
        raise HTTPException(422, "Сократите запрос до 12 слов")
    if session.get_bind().dialect.name == "sqlite":
        # SQLite's built-in lower() only covers ASCII.
        raw = await (await session.connection()).get_raw_connection()
        await raw.driver_connection.create_function("crm_chat_search_text", 1, _search_text, deterministic=True)

        def normalized(column):
            return func.crm_chat_search_text(column)
    else:
        def normalized(column):
            return func.replace(func.lower(func.translate(column, UPPER_CYRILLIC, LOWER_CYRILLIC)), "ё", "е")

    title_text = normalized(Deal.counterparty + " " + Deal.number)
    message_text = normalized(Message.text)
    title_match = and_(*(title_text.contains(term, autoescape=True) for term in terms))
    text_match = and_(*(message_text.contains(term, autoescape=True) for term in terms))
    candidates = scope_chat_deals(
        select(
            Deal.id, Deal.number, Deal.counterparty, case((title_match, 1), else_=0).label("rank"),
            func.count().filter(text_match).label("message_matches"),
            func.coalesce(func.max(Message.id).filter(text_match), func.max(Message.id)).label("message_id"),
        ).join(Message, Message.deal_id == Deal.id),
        access,
    ).group_by(Deal.id, Deal.number, Deal.counterparty).having(
        or_(title_match, func.count().filter(text_match) > 0),
    ).subquery("matching_chats")
    hits = select(candidates, Message.channel, Message.direction, Message.created_at, Message.text).join(
        Message, Message.id == candidates.c.message_id,
    )
    if cursor:
        priority, message_id = map(int, cursor.split(":"))
        if message_id > 2_147_483_647:
            raise HTTPException(422, "Некорректная страница поиска")
        hits = hits.where(or_(
            candidates.c.rank < priority,
            and_(candidates.c.rank == priority, candidates.c.message_id < message_id),
        ))
    rows = (await session.execute(hits.order_by(candidates.c.rank.desc(), candidates.c.message_id.desc())
                                  .limit(limit + 1))).all()
    page = rows[:limit]
    return ChatSearchPage(
        rows=[ChatSearchHit(
            deal_id=row.id, number=row.number, company=row.counterparty, message_id=row.message_id,
            channel=row.channel, direction=row.direction, created_at=row.created_at, title_match=bool(row.rank),
            message_matches=row.message_matches, snippet=_snippet(row.text, terms, row.message_matches),
            href=f"/crm/deals/{row.id}#crm-message-{row.message_id}",
        ) for row in page],
        next_cursor=f"{page[-1].rank}:{page[-1].message_id}" if len(rows) > limit else None,
    )
