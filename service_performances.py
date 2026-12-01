"""Immutable service act evidence used by accounting registers."""

from datetime import date

from sqlalchemy import JSON, ForeignKey, Integer, String, UniqueConstraint, event
from sqlalchemy.orm import Mapped, mapped_column

from core.db.base import Base
from modules.sales.accounting_ownership import immutable


class ServicePerformance(Base):
    __tablename__ = "service_performance"
    __table_args__ = (
        UniqueConstraint("organization_id", "document_id", "act_number", name="uq_service_performance_act"),
        UniqueConstraint("organization_id", "request_key", name="uq_service_performance_request"),
        {"schema": "sales"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    document_id: Mapped[int] = mapped_column(ForeignKey("sales.deal_document.id"), index=True)
    document_version: Mapped[int] = mapped_column(Integer)
    content_sha256: Mapped[str] = mapped_column(String(64))
    act_number: Mapped[str] = mapped_column(String(80))
    request_key: Mapped[str] = mapped_column(String(36))
    request_digest: Mapped[str] = mapped_column(String(64))
    entry_id: Mapped[int] = mapped_column(ForeignKey("accounting.entry.id"), unique=True)
    snapshot: Mapped[dict] = mapped_column(JSON)


event.listen(ServicePerformance, "before_update", immutable)
event.listen(ServicePerformance, "before_delete", immutable)


class ServicePerformanceReversal(Base):
    __tablename__ = "service_performance_reversal"
    __table_args__ = (
        UniqueConstraint("organization_id", "request_key", name="uq_service_reversal_request"),
        {"schema": "sales"},
    )

    performance_id: Mapped[str] = mapped_column(ForeignKey("sales.service_performance.id"), primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey("accounting.organization.id"))
    entry_id: Mapped[int] = mapped_column(ForeignKey("accounting.entry.id"), unique=True)
    request_key: Mapped[str] = mapped_column(String(36))
    request_digest: Mapped[str] = mapped_column(String(64))
    reversed_on: Mapped[date]
    command: Mapped[dict] = mapped_column(JSON)


event.listen(ServicePerformanceReversal, "before_update", immutable)
event.listen(ServicePerformanceReversal, "before_delete", immutable)
