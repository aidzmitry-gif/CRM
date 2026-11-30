"""Typed values for user-defined deal fields scoped to the confirmed deal and funnel."""

import re
from datetime import date
from typing import Annotated, Literal

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, StringConstraints
from sqlalchemy import JSON, CheckConstraint, ForeignKey, String, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base

CustomFieldKind = Literal["text", "number", "date", "email", "phone"]
CUSTOM_FIELD_TYPES = frozenset(("text", "number", "date", "email", "phone"))
CUSTOM_ID_RE = r"^custom-[0-9a-f]{32}$"
CustomID = Annotated[str, StringConstraints(pattern=CUSTOM_ID_RE)]
CustomValue = Annotated[str, StringConstraints(strict=True, max_length=2000)]


class CustomCardUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    revision: int = Field(strict=True, ge=0, le=2147483647)
    values: dict[CustomID, CustomValue | None] = Field(min_length=1, max_length=512)


class CustomCardField(BaseModel):
    id: CustomID
    label: str
    block: str
    type: CustomFieldKind
    value: str | None = None


class DealCustomCardValues(Base):
    __tablename__ = "deal_custom_card_values"
    __table_args__ = (
        CheckConstraint("revision > 0", name="crm_deal_custom_positive_revision"),
        {"schema": "sales"},
    )

    deal_id: Mapped[int] = mapped_column(ForeignKey("sales.deal.id"), primary_key=True)
    funnel: Mapped[str] = mapped_column(String(32), primary_key=True)
    revision: Mapped[int]
    values: Mapped[dict[str, str]] = mapped_column(JSON().with_variant(JSONB, "postgresql"))


def custom_id(value: str) -> bool:
    return re.fullmatch(CUSTOM_ID_RE, value) is not None


def supported_custom_field(field) -> bool:
    return custom_id(field.id) and field.type in CUSTOM_FIELD_TYPES


async def custom_values_available(session) -> bool:
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regclass('sales.deal_custom_card_values') IS NOT NULL"),
    ))


async def direct_card_values_available(session) -> bool:
    return session.get_bind().dialect.name == "postgresql" and bool(await session.scalar(
        text("SELECT to_regprocedure('sales.require_crm_custom_origin()') IS NOT NULL"),
    ))


def _valid_value(kind: str, value: str) -> bool:
    if "\0" in value or len(value) > 2000:
        return False
    if kind == "text":
        return True
    if kind == "number":
        return re.fullmatch(r"[+-]?[0-9]{1,30}(?:\.[0-9]{1,16})?", value) is not None
    if kind == "date":
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
            return False
        try:
            date.fromisoformat(value)
        except ValueError:
            return False
        return True
    if kind == "email":
        return len(value) <= 254 and re.fullmatch(r"[^\s@]+@[^\s@.]+(?:\.[^\s@.]+)+", value) is not None
    if kind == "phone":
        return (len(value) <= 40 and re.fullmatch(r"\+?[0-9 ()-]+", value) is not None
                and 3 <= sum(char.isdigit() for char in value) <= 20)
    return False


def filled_custom_value(field, value: str | None) -> bool:
    return isinstance(value, str) and bool(value.strip()) and _valid_value(field.type, value)


def visible_custom_fields(template):
    active = {block.id: block.label for block in template.blocks if block.active}
    return {field.id: (field, active[field.block]) for field in template.fields
            if supported_custom_field(field) and field.visible
            and not field.archived and field.block in active}


FORMAT_HINTS = {
    "number": "пример: 12,5",
    "date": "выберите дату в календаре",
    "email": "пример: name@example.com",
    "phone": "пример: +375 29 123-45-67",
}


def apply_custom_delta(template, stored, patch: CustomCardUpdate, version: int, stage_id: int):
    revision = stored.revision if stored else 0
    if patch.revision != revision:
        raise HTTPException(409, detail={
            "code": "crm_custom_values_changed", "message": "Значения полей изменились. Обновите карточку.",
        })
    values = dict(stored.values) if stored else {}
    definitions = visible_custom_fields(template)
    changes = {}
    for key, raw in patch.values.items():
        entry = definitions.get(key)
        label = entry[0].label if entry else key
        value = (raw.strip() or None) if raw is not None else None
        if entry is None or (value is not None and not _valid_value(entry[0].type, value)):
            message = f"Укажите корректное значение поля «{label}»" if entry else "Поле недоступно для редактирования"
            if entry and (hint := FORMAT_HINTS.get(entry[0].type)):
                message += f" ({hint})"
            raise HTTPException(422, detail={
                "code": "crm_custom_value_invalid", "fieldId": key, "stageId": stage_id,
                "ruleVersion": version, "message": message,
            })
        old = values.get(key)
        if old == value:
            continue
        changes[f"custom:{key}"] = {"before": old, "after": value, "label": label}
        if value is None:
            values.pop(key, None)
        else:
            values[key] = value
    return values, changes
