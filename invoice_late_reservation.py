"""Internal later reservation command; caller owns commit/rollback, public UI follows."""
import hashlib
import math
import re
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Literal

from fastapi import HTTPException
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StrictStr,
    ValidationError,
    model_validator,
)
from sqlalchemy import select

from modules.accounting.models import AccessGrant, Organization
from core.services.wms import origin_allocation_payload
from modules.sales import documents
from modules.sales.access import DealAccess, visible_deal_or_404
from modules.sales.accounting_ownership import DealOwnership
from modules.sales.deal_loss import assert_not_pending
from modules.sales.invoice_issuance import (
    MODE,
    InvoiceLateReservationReceipt,
    effective_reservation_digest,
    lock_context,
    receipt_anchor,
    service,
    verified_receipt,
)
from modules.sales.invoice_owner_context import require_transaction
from modules.sales.models import Deal, DealDocument
from modules.sales.schemas import DocumentOut, InvoiceAllocation


class _LateReservationIdentityInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    organization_id: int = Field(gt=0, strict=True)
    expected_document_version: int = Field(gt=0, strict=True)
    expected_content_sha256: str = Field(pattern=r"^[a-f0-9]{64}$")


class LateReservationOriginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    line_no: StrictInt = Field(gt=0, le=2_147_483_647)
    warehouse: str = Field(min_length=1, max_length=128)


class LateReservationPreviewInput(_LateReservationIdentityInput):
    origin_requests: list[LateReservationOriginRequest] = Field(default_factory=list, max_length=1000)

    @model_validator(mode="after")
    def unique_origin_requests(self):
        pairs = [(row.line_no, row.warehouse) for row in self.origin_requests]
        if len(set(pairs)) != len(pairs):
            raise ValueError("Origin preview pairs must be unique")
        return self


class LateReservationInput(_LateReservationIdentityInput):
    request_key: str = Field(min_length=8, max_length=64)
    allocations: list[InvoiceAllocation] = Field(min_length=1, max_length=1000)
    evidence: str = Field(min_length=1, max_length=1000)
    journal_complete: bool = Field(strict=True)


class LateReservationHistoricalResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    document_id: StrictInt = Field(gt=0, le=2_147_483_647)
    document_version: StrictInt = Field(gt=0, le=2_147_483_647)
    content_sha256: StrictStr = Field(pattern=r"^[a-f0-9]{64}$")
    status_at_reservation: Literal["issued", "paid"]
    reservation_digest: StrictStr = Field(pattern=r"^[a-f0-9]{64}$")
    created_at: AwareDatetime


class LateReservationReconcileOut(BaseModel):
    """Historical reservation evidence is separate from the live document state."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    state: Literal["found", "not_observed"]
    request_key: StrictStr = Field(min_length=8, max_length=64)
    request_hash: StrictStr = Field(pattern=r"^[a-f0-9]{64}$")
    retry_allowed: Literal[False] = False
    reservation: LateReservationHistoricalResult | None
    current_document: DocumentOut | None

    @model_validator(mode="after")
    def state_matches_evidence(self):
        if self.state == "not_observed":
            if self.reservation is not None or self.current_document is not None:
                raise ValueError("A not-observed command cannot include receipt evidence")
        elif self.reservation is None or self.current_document is None:
            raise ValueError("A found command requires verified historical and current evidence")
        return self


def late_reservation_request(deal_id: int, document_id: int, data: LateReservationInput):
    """Canonical command shared by submission and exact receipt reconciliation."""
    body = data.model_dump(mode="json")
    body["allocations"] = sorted(
        [origin_allocation_payload(row, mode="json") for row in data.allocations],
        key=lambda row: (row["line_no"], row["warehouse"]),
    )
    return body, documents.digest({"deal_id": deal_id, "document_id": document_id, **body})


_ACCOUNTING_MEMBER_ROLES = frozenset({"reader", "accountant", "chief"})


def _late_accounting_subject(user) -> str:
    roles = getattr(user, "roles", None)
    if not roles or any(role in roles for role in ("Гость", "onboarding")):
        raise HTTPException(403, "Accounting access denied")
    actor = getattr(user, "keycloak_user_id", None) or getattr(user, "username", None)
    if not isinstance(actor, str) or not actor or actor == "anonymous":
        raise HTTPException(403, "An identified user is required")
    return actor


async def _lock_late_reservation_read_membership(session, organization_id: int, user) -> str:
    """Recheck membership under Organization→AccessGrant SHARE locks."""
    actor = _late_accounting_subject(user)
    predicate = (AccessGrant.organization_id == organization_id) & (AccessGrant.subject == actor)
    # Avoid allowing a nonmember to lock an arbitrary organization's row.
    if await session.scalar(select(AccessGrant.role).where(predicate)) not in _ACCOUNTING_MEMBER_ROLES:
        raise HTTPException(403, "No access to this organization's books")
    organization = await session.scalar(
        select(Organization).where(Organization.id == organization_id)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )
    if organization is None:
        raise HTTPException(404, "Organization not found")
    grant = await session.scalar(
        select(AccessGrant).where(predicate)
        .with_for_update(read=True).execution_options(populate_existing=True)
    )
    if grant is None or grant.role not in _ACCOUNTING_MEMBER_ROLES:
        raise HTTPException(403, "No access to this organization's books")
    return actor


def _late_reservation_source_lines(doc: DealDocument) -> list[dict]:
    snapshot = doc.snapshot_json
    items = snapshot.get("items") if isinstance(snapshot, dict) else None
    if not isinstance(items, list) or not items:
        raise HTTPException(409, "Immutable invoice lines require reconciliation")
    lines = []
    for row in items:
        if not isinstance(row, dict):
            raise HTTPException(409, "Immutable invoice lines require reconciliation")
        line_no, sku_code, qty = row.get("line_no"), row.get("sku_code"), row.get("qty")
        if (type(line_no) is not int or line_no <= 0
                or (sku_code is not None and (not isinstance(sku_code, str) or not sku_code.strip()))
                or isinstance(qty, (bool, float)) or qty is None):
            raise HTTPException(409, "Immutable invoice lines require reconciliation")
        lines.append({"line_no": line_no, "sku_code": sku_code, "qty": qty})
    return lines


def _verified_late_reservation_response(doc: DealDocument, receipt: InvoiceLateReservationReceipt) -> str:
    response = receipt.response
    if (not isinstance(response, dict) or set(response) != {"document", "reservation_digest", "replayed"}
            or response.get("replayed") is not False
            or response.get("reservation_digest") != receipt.reservation_digest):
        raise HTTPException(409, "Stored reservation response requires reconciliation")
    saved = response.get("document")
    if not isinstance(saved, dict):
        raise HTTPException(409, "Stored reservation document requires reconciliation")
    raw_id, raw_version, raw_amount = saved.get("id"), saved.get("version"), saved.get("amount")
    status_at_reservation = saved.get("status")
    issued_at = doc.issued_at.isoformat() if doc.issued_at is not None else None
    if (type(raw_id) is not int or raw_id != doc.id
            or type(raw_version) is not int or raw_version != receipt.document_version
            or saved.get("kind") != "invoice"
            or not isinstance(saved.get("number"), str)
            or saved.get("number") != doc.number
            or status_at_reservation not in {"issued", "paid"}
            or type(raw_amount) not in {int, float} or not math.isfinite(raw_amount)
            or raw_amount != float(doc.amount)
            or saved.get("reserve_status") != "reserved"
            or saved.get("reserve_mode") != "on_order"
            or saved.get("original_state") != "issued"
            or saved.get("content_sha256") != receipt.content_sha256
            or receipt.content_sha256 != doc.content_sha256
            or saved.get("issued_at") != issued_at
            or doc.snapshot_json.get("number") != doc.number):
        raise HTTPException(409, "Stored reservation document requires reconciliation")
    return status_at_reservation


def _verify_late_wms_command(
    reservation, organization_id: int, source: dict, data: LateReservationInput,
) -> None:
    """Match immutable WMS rows to the exact canonical late-reservation input."""
    from modules.wms.invoice_reservations import (
        _allocation_rows_for_origin_policy,
        _digest,
        _origin_command,
        _reservation_identity,
    )
    from modules.wms.origin_tracking import frozen_origin_policy, origin_policy_payload

    def reject(cause=None):
        error = HTTPException(409, "Warehouse reservation requires reconciliation")
        if cause is None:
            raise error
        raise error from cause

    if type(data.journal_complete) is not bool or data.journal_complete is not True:
        reject()
    try:
        stored_allocations = _reservation_identity(reservation, organization_id, source)
        snapshot = reservation.snapshot
        source_lines = source["lines"]
        original = {line["line_no"]: line for line in source_lines}
        if (not isinstance(snapshot, dict) or len(original) != len(source_lines)
                or not original or snapshot.get("evidence") != data.evidence):
            reject()

        expected_base = []
        totals = {line_no: Decimal("0") for line_no in original}
        seen = set()
        for allocation in sorted(data.allocations, key=lambda row: (row.line_no, row.warehouse)):
            key = (allocation.line_no, allocation.warehouse)
            line = original.get(allocation.line_no)
            if line is None or key in seen:
                reject()
            seen.add(key)
            quantity = Decimal(allocation.qty)
            if (not quantity.is_finite() or quantity <= 0
                    or quantity != quantity.quantize(Decimal("0.01"))):
                reject()
            totals[allocation.line_no] += quantity
            warehouse_key = hashlib.sha256(allocation.warehouse.encode()).hexdigest()[:32]
            expected_base.append({
                "line_no": allocation.line_no,
                "sku_code": line["sku_code"],
                "warehouse": allocation.warehouse,
                "qty": format(quantity, ".2f"),
                "source": f"invoice:{source['document_id']}:{allocation.line_no}:{warehouse_key}",
            })
        if any(totals[number] != Decimal(str(line["qty"])) for number, line in original.items()):
            reject()

        expected_allocations = expected_base
        if "origin_policy" in snapshot:
            policy = frozen_origin_policy(
                snapshot["origin_policy"], {row["warehouse"] for row in expected_base},
            )
            expected_policy = origin_policy_payload(policy)
            expected_allocations = _allocation_rows_for_origin_policy(data, expected_base, policy)
            expected_command = _origin_command(
                data, source, organization_id, expected_allocations, policy,
            )
            if (snapshot.get("origin_policy") != expected_policy
                    or snapshot.get("allocations") != expected_allocations
                    or snapshot.get("command") != expected_command
                    or snapshot.get("command_digest") != _digest(expected_command)):
                reject()
        else:
            expected_legacy_basis = {
                "document_id": source["document_id"],
                "organization_id": organization_id,
                "version": source["version"],
                "content_sha256": source["content_sha256"],
                "allocations": expected_base,
                "evidence": data.evidence,
            }
            if ("command" in snapshot or "command_digest" in snapshot
                    or any("origin_slices" in row.model_fields_set for row in data.allocations)
                    or snapshot.get("allocations") != expected_base
                    or reservation.digest != documents.digest(expected_legacy_basis)):
                reject()

        if sorted(stored_allocations, key=lambda row: row["source"]) != sorted(
                expected_allocations, key=lambda row: row["source"]):
            reject()
    except HTTPException as exc:
        reject(exc)
    except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
        reject(exc)


async def reconcile_later(
    session, core, user, access: DealAccess, deal_id: int, document_id: int,
    data: LateReservationInput,
) -> LateReservationReconcileOut:
    """Read one exact later-reservation outcome; never authorizes another reserve."""
    body, request_hash = late_reservation_request(deal_id, document_id, data)
    try:
        with session.no_autoflush:
            await require_transaction(session)
            await visible_deal_or_404(session, deal_id, access)
            accounting_actor = await _lock_late_reservation_read_membership(
                session, data.organization_id, user,
            )
            deal = await session.scalar(
                select(Deal).where(Deal.id == deal_id).with_for_update(read=True)
                .execution_options(populate_existing=True)
            )
            if deal is None:
                raise HTTPException(404, "Deal not found")

            from modules.sales.next_step_command import _current_actor_and_access

            _persisted_user, effective_user, fresh_access, _locked_users = await _current_actor_and_access(
                session, core, user, deal, required_permission="sales.deal.read",
            )
            if _late_accounting_subject(effective_user) != accounting_actor:
                raise HTTPException(403, "Current organization identity changed")
            await visible_deal_or_404(session, deal_id, fresh_access)

            ownership = await session.scalar(
                select(DealOwnership).where(DealOwnership.deal_id == deal_id)
                .with_for_update(read=True).execution_options(populate_existing=True)
            )
            if ownership is None or ownership.organization_id != data.organization_id:
                raise HTTPException(409, "Invoice organization ownership requires reconciliation")
            doc = await session.scalar(
                select(DealDocument).where(
                    DealDocument.id == document_id,
                    DealDocument.deal_id == deal_id,
                    DealDocument.kind == "invoice",
                ).with_for_update(read=True).execution_options(populate_existing=True)
            )
            if doc is None:
                raise HTTPException(404, "Invoice not found")
            if (doc.version != data.expected_document_version
                    or doc.content_sha256 != data.expected_content_sha256):
                raise HTTPException(409, "Invoice identity changed; retain the original request")
            try:
                issuance = await verified_receipt(session, doc, data.organization_id)
            except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
                raise HTTPException(409, "Issued receipt requires reconciliation") from exc
            if (issuance is None or doc.reserve_mode != "on_order"
                    or issuance.reservation_digest is not None):
                raise HTTPException(409, "Later reservation requires a verified on-order original")

            late_receipt = await session.scalar(
                select(InvoiceLateReservationReceipt)
                .where(
                    InvoiceLateReservationReceipt.request_key == data.request_key,
                    InvoiceLateReservationReceipt.document_id == document_id,
                    InvoiceLateReservationReceipt.organization_id == data.organization_id,
                    InvoiceLateReservationReceipt.actor == accounting_actor,
                )
                .with_for_update(read=True).execution_options(populate_existing=True)
            )
            if late_receipt is None:
                if doc.reserve_status != "unreserved":
                    raise HTTPException(409, "Reservation state has no matching immutable receipt")
                result = LateReservationReconcileOut(
                    version=1, state="not_observed", request_key=data.request_key,
                    request_hash=request_hash, retry_allowed=False,
                    reservation=None, current_document=None,
                )
                result.model_dump(mode="json")
                return result
            if (type(late_receipt.document_id) is not int or late_receipt.document_id != document_id
                    or type(late_receipt.organization_id) is not int
                    or late_receipt.organization_id != data.organization_id
                    or late_receipt.actor != accounting_actor
                    or late_receipt.request_key != data.request_key
                    or late_receipt.request_hash != request_hash
                    or type(late_receipt.document_version) is not int
                    or late_receipt.document_version != doc.version
                    or late_receipt.content_sha256 != doc.content_sha256
                    or late_receipt.issuance_snapshot_digest != issuance.snapshot_digest
                    or not isinstance(late_receipt.reservation_digest, str)
                    or re.fullmatch(r"[0-9a-f]{64}", late_receipt.reservation_digest) is None):
                raise HTTPException(409, "Reservation receipt requires reconciliation")
            try:
                effective_digest = await effective_reservation_digest(session, doc, issuance)
            except (ValueError, KeyError, TypeError, ArithmeticError) as exc:
                raise HTTPException(409, "Reservation receipt requires reconciliation") from exc
            if effective_digest != late_receipt.reservation_digest:
                raise HTTPException(409, "Reservation digest requires reconciliation")

            from modules.wms.invoice_reservations import InvoiceReservation

            wms_reservation = await session.scalar(
                select(InvoiceReservation).where(InvoiceReservation.document_id == document_id)
                .with_for_update(read=True).execution_options(populate_existing=True)
            )
            if (wms_reservation is None or wms_reservation.organization_id != data.organization_id
                    or wms_reservation.digest != late_receipt.reservation_digest
                    or wms_reservation.actor != accounting_actor):
                raise HTTPException(409, "Warehouse reservation requires reconciliation")
            source = {
                "organization_id": data.organization_id,
                "document_id": document_id,
                "version": doc.version,
                "content_sha256": doc.content_sha256,
                "lines": _late_reservation_source_lines(doc),
            }
            try:
                _verify_late_wms_command(
                    wms_reservation, data.organization_id, source, data,
                )
                status_at_reservation = _verified_late_reservation_response(doc, late_receipt)
                current_document = DocumentOut.model_validate(doc)
            except HTTPException as exc:
                raise HTTPException(409, "Reservation receipt requires reconciliation") from exc
            except (ValidationError, ValueError, KeyError, TypeError, ArithmeticError) as exc:
                raise HTTPException(409, "Reservation receipt requires reconciliation") from exc
            result = LateReservationReconcileOut(
                version=1, state="found", request_key=data.request_key,
                request_hash=request_hash, retry_allowed=False,
                reservation=LateReservationHistoricalResult(
                    document_id=document_id,
                    document_version=late_receipt.document_version,
                    content_sha256=late_receipt.content_sha256,
                    status_at_reservation=status_at_reservation,
                    reservation_digest=late_receipt.reservation_digest,
                    created_at=late_receipt.created_at,
                ),
                current_document=current_document,
            )
            result.model_dump(mode="json")
            return result
    finally:
        await session.rollback()


async def preview_later(session, core, user, access, deal_id, document_id, data: LateReservationPreviewInput):
    """Use immutable invoice lines, never the current mutable deal items."""
    try:
        await lock_context(session, core, user, access, deal_id, data.organization_id)
        base_scope = await service(
            core, "wms_reservations", "resolve_warehouse_access_scope",
        ).resolve_warehouse_access_scope(session, data.organization_id, user)
        doc = await session.scalar(select(DealDocument).where(DealDocument.id == document_id,
            DealDocument.deal_id == deal_id).with_for_update().execution_options(populate_existing=True))
        if doc is None:
            raise HTTPException(404, "Invoice not found")
        receipt = await verified_receipt(session, doc, data.organization_id)
        if (receipt is None or doc.reserve_mode != "on_order"
                or doc.version != data.expected_document_version or doc.content_sha256 != data.expected_content_sha256
                or doc.status not in {"issued", "paid"} or doc.reserve_status != "unreserved"
                or doc.superseded_by_id is not None or doc.valid_until is None or doc.valid_until < date.today()):
            raise HTTPException(409, "Invoice identity, validity or state requires review before reservation")
        await assert_not_pending(session, deal_id)
        lines = doc.snapshot_json["items"]
        availability = {
            "organization_id": data.organization_id,
            "source": "wms_physical",
            "rows": [],
            "basis_by_warehouse": {},
        }
        if base_scope is not None:
            read_scope = await service(
                core, "wms_reservations", "invoice_warehouse_access_scope",
            ).invoice_warehouse_access_scope(
                session, data.organization_id, base_scope,
                warehouse_names=None, action="read",
            )
            if read_scope is not None:
                availability = await service(
                    core, "wms_reservations", "invoice_availability",
                ).invoice_availability(
                    session, data.organization_id,
                    sorted({line["sku_code"] for line in lines}),
                    warehouse_scope=read_scope,
                )
        result = {"organization_id": data.organization_id, "deal_id": deal_id, "document_id": document_id,
                  "document_version": doc.version, "content_sha256": doc.content_sha256,
                  "lines": lines, "availability": availability}
        if data.origin_requests:
            line_by_number = {
                line.get("line_no"): line for line in lines
                if isinstance(line, dict) and type(line.get("line_no")) is int
            }
            requested_lines = {}
            for request in data.origin_requests:
                line = line_by_number.get(request.line_no)
                if line is None or type(line.get("sku_id")) is not int or line["sku_id"] <= 0 \
                        or not isinstance(line.get("sku_code"), str) or not line["sku_code"].strip():
                    raise HTTPException(409, "Immutable invoice SKU requires reconciliation before lot preview")
                requested_lines[request.line_no] = line
            if base_scope is None:
                raise HTTPException(403, "Нет доступа к выбранному складу")
            warehouse_names = sorted({request.warehouse for request in data.origin_requests})
            reserve_scope = await service(
                core, "wms_reservations", "invoice_warehouse_access_scope",
            ).invoice_warehouse_access_scope(
                session, data.organization_id, base_scope,
                warehouse_names=warehouse_names, action="reserve",
            )
            if (reserve_scope is None or reserve_scope.warehouse_ids is None
                    or reserve_scope.warehouse_names is None
                    or set(reserve_scope.warehouse_names) != set(warehouse_names)
                    or len(reserve_scope.warehouse_ids) != len(reserve_scope.warehouse_names)):
                raise HTTPException(403, "Нет доступа к выбранному складу")
            warehouse_ids = dict(zip(reserve_scope.warehouse_names, reserve_scope.warehouse_ids, strict=True))
            wms = service(core, "wms_reservations", "catalog_origin_choices")
            selected_scopes = {}
            for warehouse_name in warehouse_names:
                warehouse_id = warehouse_ids[warehouse_name]
                selected_scope = await wms.restrict_warehouse_access_scope(
                    session, reserve_scope, [warehouse_id], "reserve",
                )
                if (selected_scope.warehouse_ids != (warehouse_id,)
                        or selected_scope.warehouse_names != (warehouse_name,)):
                    raise HTTPException(403, "Нет доступа к выбранному складу")
                selected_scopes[warehouse_name] = selected_scope
            origin_previews = []
            for request in sorted(data.origin_requests, key=lambda row: (row.line_no, row.warehouse)):
                line = requested_lines[request.line_no]
                projection = await wms.catalog_origin_choices(
                    session, data.organization_id, warehouse_ids[request.warehouse], request.warehouse,
                    line["sku_id"], line["sku_code"], include_origin_metadata=True,
                    selected_scope=selected_scopes[request.warehouse],
                    access_action="read", metadata_version=2,
                )
                choices = projection.get("origin_choices") if isinstance(projection, dict) else None
                metadata = projection.get("origin_metadata") if isinstance(projection, dict) else None
                if (not isinstance(choices, dict) or set(choices) != {
                        "schema_version", "organization_id", "warehouse_id", "warehouse",
                        "sku_id", "sku_code", "policy", "certified", "choices", "digest",
                    } or not isinstance(metadata, dict) or set(metadata) != {
                        "schema_version", "origin_choices_digest", "rows",
                    }
                        or type(choices.get("schema_version")) is not int or choices["schema_version"] != 1
                        or choices.get("organization_id") != data.organization_id
                        or choices.get("warehouse_id") != warehouse_ids[request.warehouse]
                        or choices.get("warehouse") != request.warehouse
                        or choices.get("sku_id") != line["sku_id"]
                        or choices.get("sku_code") != line["sku_code"]
                        or choices.get("policy") not in {"legacy", "receipt_bound_v1"}
                        or choices.get("certified") is not (choices.get("policy") == "receipt_bound_v1")
                        or not isinstance(choices.get("digest"), str)
                        or re.fullmatch(r"[0-9a-f]{64}", choices["digest"]) is None
                        or not isinstance(choices.get("choices"), list)
                        or metadata.get("schema_version") != 2
                        or metadata.get("origin_choices_digest") != choices.get("digest")
                        or not isinstance(metadata.get("rows"), list)):
                    raise HTTPException(409, "Метаданные источника требуют сверки")
                origin_previews.append({
                    "line_no": request.line_no,
                    "warehouse": request.warehouse,
                    "sku_id": line["sku_id"],
                    "sku_code": line["sku_code"],
                    "origin_choices": choices,
                    "origin_metadata": metadata,
                })
            result["origin_previews"] = origin_previews
        return result
    finally:
        await session.rollback()


async def reserve_later(session, core, user, access, deal_id, document_id, data: LateReservationInput):
    _, actor = await lock_context(session, core, user, access, deal_id, data.organization_id)
    receipt_hint = await session.scalar(select(InvoiceLateReservationReceipt).where(
        InvoiceLateReservationReceipt.request_key == data.request_key,
        InvoiceLateReservationReceipt.document_id == document_id,
        InvoiceLateReservationReceipt.organization_id == data.organization_id,
    ).execution_options(populate_existing=True))
    base_scope = None
    if receipt_hint is None:
        # Resolve identity before the document lock, but defer a missing scope
        # until the immutable replay receipt has been checked under that lock.
        base_scope = await service(
            core, "wms_reservations", "resolve_warehouse_access_scope",
        ).resolve_warehouse_access_scope(session, data.organization_id, user)
    doc = await session.scalar(select(DealDocument).where(DealDocument.id == document_id,
        DealDocument.deal_id == deal_id).with_for_update().execution_options(populate_existing=True))
    if doc is None:
        raise HTTPException(404, "Invoice not found")
    receipt = await verified_receipt(session, doc, data.organization_id)
    if receipt is None or doc.reserve_mode != "on_order":
        raise HTTPException(409, "Later reservation requires an issued on-order original")
    body, request_hash = late_reservation_request(deal_id, document_id, data)
    previous = await session.scalar(select(InvoiceLateReservationReceipt).where(
        InvoiceLateReservationReceipt.request_key == data.request_key)
        .execution_options(populate_existing=True))
    if receipt_hint is not None and previous is None:
        raise HTTPException(409, "Later reservation receipt changed; retry the command")
    if previous:
        if previous.document_id != document_id or previous.organization_id != data.organization_id or previous.request_hash != request_hash:
            raise HTTPException(409, "Later reservation key identifies another command")
        await effective_reservation_digest(session, doc, receipt)
        return {**previous.response, "replayed": True}
    if await session.get(InvoiceLateReservationReceipt, document_id):
        raise HTTPException(409, "Invoice already reserved; replay its original reservation command")
    await assert_not_pending(session, deal_id)
    if (doc.version != data.expected_document_version or doc.content_sha256 != data.expected_content_sha256
            or doc.status not in {"issued", "paid"} or doc.reserve_status != "unreserved"
            or doc.superseded_by_id is not None or doc.valid_until is None or doc.valid_until < date.today()):
        raise HTTPException(409, "Invoice identity, validity or state requires review before reservation")
    if base_scope is None:
        raise HTTPException(403, "Нет доступа к выбранному складу")
    warehouse_names = sorted({allocation["warehouse"] for allocation in body["allocations"]})
    warehouse_scope = await service(
        core, "wms_reservations", "invoice_warehouse_access_scope",
    ).invoice_warehouse_access_scope(
        session, data.organization_id, base_scope,
        warehouse_names=warehouse_names, action="reserve",
    )
    if (warehouse_scope is None or warehouse_scope.warehouse_ids is None
            or warehouse_scope.warehouse_names is None
            or set(warehouse_scope.warehouse_names) != set(warehouse_names)):
        raise HTTPException(403, "Нет доступа к выбранному складу")
    gateway = service(core, "wms_reservations", "reserve_invoice")
    source = {"organization_id": data.organization_id, "document_id": doc.id, "deal_id": deal_id,
        "version": doc.version, "content_sha256": doc.content_sha256, "reserve_status": "reserved",
        "lines": [{k: line[k] for k in ("line_no", "sku_code", "qty")} for line in doc.snapshot_json["items"]]}
    reserved = await gateway.reserve_invoice(
        session, data.organization_id, source,
        {k: body[k] for k in ("allocations", "evidence", "journal_complete")}, actor,
        warehouse_scope=warehouse_scope,
    )
    doc.reserve_status = "reserved"
    doc.reserved_at = datetime.now(timezone.utc).replace(tzinfo=None)
    # The receipt INSERT guard reads the document state in this same transaction.
    # Persist that state first; neither flush commits the reservation.
    await session.flush()
    response = {"document": DocumentOut.model_validate(doc).model_dump(mode="json"),
                "reservation_digest": reserved["digest"], "replayed": False}
    session.add(InvoiceLateReservationReceipt(document_id=doc.id, organization_id=data.organization_id,
        document_version=doc.version, content_sha256=doc.content_sha256, issuance_snapshot_digest=receipt.snapshot_digest,
        request_key=data.request_key, request_hash=request_hash, reservation_digest=reserved["digest"],
        response=response, actor=actor))
    await session.flush()
    core.event_bus.emit(session, "sales.stock.reserved", {"schema_version": 1, "issuance_mode": MODE,
        "document_id": doc.id, "deal_id": deal_id, "organization_id": data.organization_id,
        "document_version": doc.version, "content_sha256": doc.content_sha256,
        "reservation_digest": reserved["digest"], "issuance_receipt": receipt_anchor(receipt),
        "items": reserved["snapshot"]["allocations"], "valid_until": doc.valid_until.isoformat(),
        "issued_at": doc.issued_at.isoformat(), "by": actor, "entity_ref": f"deal:{deal_id}"})
    return response
