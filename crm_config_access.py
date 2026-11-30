"""Narrow, installation-scoped authorization for CRM configuration settings.

Callers own the active PostgreSQL READ COMMITTED transaction and keep its locks
through their configuration write and commit.

Lock order is mandatory: Organization UPDATE -> PlatformInstallation SHARE ->
User UPDATE -> latest specialist-grant revision SHARE. Appointment locks both
actor and target before reading the target grant. The organization lock
serializes settings edits and appointments for the same organization.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
    event,
    func,
    or_,
    select,
    text,
)
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Mapped, mapped_column

from config.access import (
    CRM_INVITATION_OPERATOR_ROLE,
    IDENTITY_PROVISIONER_ROLE,
    ONBOARDING_ROLE,
)
from core.db.base import Base
from core.domain.installation import PlatformInstallation
from core.domain.models import User
from core.services.auth import (
    GUEST,
    CurrentUser,
    EffectiveIdentityLookupError,
    resolve_effective_dev_user,
    resolve_effective_oidc_user,
)
from modules.accounting.models import AccessGrant, Organization


class CRMConfigAccessError(PermissionError):
    """Current identity has no dedicated CRM-configuration authority."""


class CRMConfigContextConflict(RuntimeError):
    """The active transaction or selected installation context is stale."""


class CRMConfigTargetNotFound(LookupError):
    """The addressed local account does not exist."""


@dataclass(frozen=True)
class CRMConfigAuthority:
    organization_id: int
    installation_revision: int
    actor_user_id: int
    authority: Literal["director", "technical_specialist"]
    grant_revision: int | None


@dataclass(frozen=True)
class CRMConfigAppointment:
    organization_id: int
    installation_revision: int
    user_id: int
    revision: int
    appointed: bool


class CRMConfigAccessGrantRevision(Base):
    """Append-only history of explicit per-organization specialist grants.

    Every row means only "technical specialist for this organization". The
    latest revision is effective; a later ``revoked`` row permanently
    supersedes an earlier ``active`` row. No role is implicitly appointed.
    """

    __tablename__ = "crm_config_access_grant_revision"
    __table_args__ = (
        UniqueConstraint(
            "organization_id", "user_id", "revision",
            name="uq_crm_config_grant_org_user_revision",
        ),
        CheckConstraint("id > 0", name="crm_config_grant_id_positive"),
        CheckConstraint("organization_id > 0", name="crm_config_grant_org_positive"),
        CheckConstraint("user_id > 0", name="crm_config_grant_user_positive"),
        CheckConstraint("revision > 0", name="crm_config_grant_revision_positive"),
        CheckConstraint(
            "state IN ('active', 'revoked')", name="crm_config_grant_state",
        ),
        CheckConstraint(
            "actor_identity = trim(actor_identity) AND length(actor_identity) BETWEEN 1 AND 200",
            name="crm_config_grant_actor_identity",
        ),
        {"schema": "sales"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    organization_id: Mapped[int] = mapped_column(ForeignKey(
        "accounting.organization.id", name="fk_crm_config_grant_organization",
    ))
    user_id: Mapped[int] = mapped_column(ForeignKey(
        "app_user.id", name="fk_crm_config_grant_user",
    ))
    revision: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(String(7))
    # Stable local actor identity, for example ``app_user:42``; it does not
    # encode who is allowed to appoint specialists.
    actor_identity: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False,
    )


def _reject_grant_revision_mutation(*_args: object) -> None:
    raise ValueError("CRM configuration grant revisions are immutable")


event.listen(CRMConfigAccessGrantRevision, "before_update", _reject_grant_revision_mutation)
event.listen(CRMConfigAccessGrantRevision, "before_delete", _reject_grant_revision_mutation)


def _require_clean_transaction(session: AsyncSession) -> None:
    transaction = session.sync_session.get_transaction()
    nested = session.sync_session.get_nested_transaction()
    if (
        not session.is_active
        or not session.in_transaction()
        or transaction is None
        or not transaction.is_active
        or nested is not None
        or session.new
        or session.dirty
        or session.deleted
    ):
        raise CRMConfigContextConflict("CRM configuration requires a clean active transaction")


async def _require_postgres_read_committed(session: AsyncSession) -> None:
    bind = session.get_bind()
    if bind.dialect.name != "postgresql":
        raise CRMConfigContextConflict("CRM configuration requires PostgreSQL")
    isolation = await session.scalar(text("SHOW transaction_isolation"))
    if not isinstance(isolation, str) or isolation.lower() != "read committed":
        raise CRMConfigContextConflict("CRM configuration requires READ COMMITTED")


async def _lock_current_identity(
    session: AsyncSession,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
    target_user_id: int | None = None,
) -> tuple[User, CurrentUser, User | None]:
    if auth_mode == "oidc":
        subject = claimed_user.keycloak_user_id
        if not isinstance(subject, str) or not subject or subject != subject.strip():
            raise CRMConfigAccessError("A verified OIDC subject is required")
        identity_column = User.keycloak_user_id
        identity_value = subject
        resolve_identity = resolve_effective_oidc_user
    elif auth_mode == "dev":
        username = claimed_user.username
        if (claimed_user.keycloak_user_id is not None
                or not isinstance(username, str) or not username
                or username != username.strip() or username == "anonymous"):
            raise CRMConfigAccessError("A named dev identity is required")
        identity_column = User.username
        identity_value = username
        resolve_identity = resolve_effective_dev_user
    else:
        raise CRMConfigAccessError("Unsupported authentication mode")

    user_filter = identity_column == identity_value
    if target_user_id is not None:
        user_filter = or_(user_filter, User.id == target_user_id)
    locked_users = (await session.scalars(
        select(User).where(user_filter).order_by(User.id).with_for_update(of=User)
        .execution_options(populate_existing=True)
    )).all()
    persisted_user = next(
        (row for row in locked_users if getattr(row, identity_column.key) == identity_value), None,
    )
    if persisted_user is None:
        raise CRMConfigAccessError("A persisted user is required")
    try:
        effective_user = await resolve_identity(claimed_user, session)
    except EffectiveIdentityLookupError as exc:
        raise CRMConfigAccessError("Current identity could not be verified") from exc

    same_identity = (
        effective_user.keycloak_user_id == claimed_user.keycloak_user_id
        if auth_mode == "oidc"
        else effective_user.username == claimed_user.username
    )
    if (
        not same_identity
        or persisted_user.status != "active"
        or effective_user.local_status != "active"
        or GUEST in effective_user.roles
        or ONBOARDING_ROLE in effective_user.roles
        or effective_user.crm_restricted
        or CRM_INVITATION_OPERATOR_ROLE in effective_user.roles
        or IDENTITY_PROVISIONER_ROLE in effective_user.roles
    ):
        raise CRMConfigAccessError("Current active identity is required")
    target = next((row for row in locked_users if row.id == target_user_id), None)
    return persisted_user, effective_user, target


async def _lock_configuration_context(
    session: AsyncSession, expected_organization_id: int, expected_installation_revision: int,
) -> None:
    if (type(expected_organization_id) is not int or expected_organization_id <= 0
            or type(expected_installation_revision) is not int
            or expected_installation_revision <= 0):
        raise CRMConfigContextConflict("Exact organization and installation revision are required")
    _require_clean_transaction(session)
    await _require_postgres_read_committed(session)

    organization = await session.scalar(
        select(Organization).where(Organization.id == expected_organization_id)
        .with_for_update(of=Organization)
        .execution_options(populate_existing=True)
    )
    if organization is None:
        raise CRMConfigContextConflict("Выбранное юрлицо или версия установки изменились")

    installation = await session.scalar(
        select(PlatformInstallation).where(PlatformInstallation.id == 1)
        .with_for_update(read=True, of=PlatformInstallation)
        .execution_options(populate_existing=True)
    )
    if (
        installation is None
        or type(installation.id) is not int or installation.id != 1
        or type(installation.organization_id) is not int
        or installation.organization_id != expected_organization_id
        or type(installation.revision) is not int
        or installation.revision != expected_installation_revision
        or installation.organization_unp != organization.unp
    ):
        raise CRMConfigContextConflict("Выбранное юрлицо или версия установки изменились")


async def _latest_grant(session: AsyncSession, organization_id: int, user_id: int):
    latest_grant = await session.scalar(
        select(CRMConfigAccessGrantRevision).where(
            CRMConfigAccessGrantRevision.organization_id == organization_id,
            CRMConfigAccessGrantRevision.user_id == user_id,
        )
        .order_by(CRMConfigAccessGrantRevision.revision.desc())
        .limit(1)
        .with_for_update(read=True, of=CRMConfigAccessGrantRevision)
        .execution_options(populate_existing=True)
    )
    if latest_grant is not None and (
        type(latest_grant.organization_id) is not int
        or latest_grant.organization_id != organization_id
        or type(latest_grant.user_id) is not int
        or latest_grant.user_id != user_id
        or type(latest_grant.revision) is not int
        or latest_grant.revision <= 0
        or latest_grant.state not in {"active", "revoked"}
    ):
        raise CRMConfigAccessError("Specialist grant evidence is invalid")
    return latest_grant


async def _is_organization_director(
    session: AsyncSession, organization_id: int, user: User, effective_user: CurrentUser,
) -> bool:
    if user.role != "director" or "director" not in effective_user.roles:
        return False
    subject = effective_user.keycloak_user_id or effective_user.username
    # The organization row is already locked. Membership writers take the same lock.
    member_role = await session.scalar(select(AccessGrant.role).where(
        AccessGrant.organization_id == organization_id,
        AccessGrant.subject == subject,
    ))
    return member_role in {"reader", "accountant", "chief"}


async def authorize_crm_config(
    session: AsyncSession,
    expected_organization_id: int,
    expected_installation_revision: int,
    claimed_user: CurrentUser,
    *,
    auth_mode: Literal["dev", "oidc"],
) -> CRMConfigAuthority:
    """Authorize before settings DML and retain the locks through caller commit.

    The caller must start a clean READ COMMITTED transaction and may only
    lock configuration rows in this organization after authorization.
    """
    await _lock_configuration_context(session, expected_organization_id, expected_installation_revision)
    persisted_user, effective_user, _ = await _lock_current_identity(session, claimed_user, auth_mode=auth_mode)
    latest_grant = await _latest_grant(session, expected_organization_id, persisted_user.id)

    if await _is_organization_director(session, expected_organization_id, persisted_user, effective_user):
        authority: Literal["director", "technical_specialist"] = "director"
    elif latest_grant is not None and latest_grant.state == "active":
        authority = "technical_specialist"
    else:
        raise CRMConfigAccessError("Dedicated CRM configuration authority is required")

    return CRMConfigAuthority(
        organization_id=expected_organization_id,
        installation_revision=expected_installation_revision,
        actor_user_id=persisted_user.id,
        authority=authority,
        grant_revision=latest_grant.revision if latest_grant is not None else None,
    )


async def manage_crm_config_appointment(
    session: AsyncSession,
    organization_id: int,
    installation_revision: int,
    claimed_user: CurrentUser,
    user_id: int,
    *,
    auth_mode: Literal["dev", "oidc"],
    expected_revision: int | None = None,
    appointed: bool = False,
) -> CRMConfigAppointment:
    """Read or append a director's organization-scoped appointment."""
    if "director" not in claimed_user.roles:
        raise CRMConfigAccessError("Требуется директор выбранного юрлица")
    await _lock_configuration_context(session, organization_id, installation_revision)
    director, effective_user, target = await _lock_current_identity(
        session, claimed_user, auth_mode=auth_mode, target_user_id=user_id,
    )
    if not await _is_organization_director(session, organization_id, director, effective_user):
        raise CRMConfigAccessError("Требуется директор выбранного юрлица")
    if target is None:
        raise CRMConfigTargetNotFound("Учётная запись не найдена")
    latest = await _latest_grant(session, organization_id, user_id)
    revision = latest.revision if latest is not None else 0
    current = latest is not None and latest.state == "active"
    if expected_revision is None:
        return CRMConfigAppointment(organization_id, installation_revision, user_id, revision, current)
    if expected_revision != revision:
        raise CRMConfigContextConflict("Назначение изменилось. Обновите данные")

    if appointed:
        # Evaluate local eligibility without treating a director's request as a target token.
        try:
            eligible = await resolve_effective_dev_user(
                CurrentUser(username=target.username, roles=[target.role] if target.role else [GUEST]), session,
            )
        except EffectiveIdentityLookupError as exc:
            raise CRMConfigAccessError("Не удалось проверить учётную запись специалиста") from exc
        if (target.id == director.id or target.status != "active" or eligible.crm_restricted
                or any(role in eligible.roles for role in (
                    GUEST, ONBOARDING_ROLE, CRM_INVITATION_OPERATOR_ROLE, IDENTITY_PROVISIONER_ROLE,
                ))
                or (auth_mode == "oidc" and not target.keycloak_user_id)):
            raise CRMConfigAccessError("Выберите действующую учётную запись технического специалиста")

    if current != appointed:
        revision += 1
        session.add(CRMConfigAccessGrantRevision(
            organization_id=organization_id, user_id=user_id, revision=revision,
            state="active" if appointed else "revoked", actor_identity=f"app_user:{director.id}",
        ))
        await session.flush()
    return CRMConfigAppointment(organization_id, installation_revision, user_id, revision, appointed)
