"""Resolve stable shared-kernel party IDs without guessing ambiguous legacy names."""
from fastapi import HTTPException
from sqlalchemy import and_, or_, select

from core.domain.models import Counterparty, CounterpartyBranch


async def resolve_new_selection(session, name):
    if not name:
        return None
    rows = (await session.scalars(select(Counterparty).where(
        Counterparty.name == name,
    ).order_by(Counterparty.id).limit(2).with_for_update(read=True)
        .execution_options(populate_existing=True))).all()
    if len(rows) > 1:
        raise HTTPException(409, "Несколько контрагентов с этим названием; выберите по ID")
    if rows:
        return rows[0]
    raise HTTPException(
        422,
        "Создайте карточку контрагента с УНП и юридическим адресом в справочнике "
        "и выберите её по ID",
    )


async def party_for_deal(session, deal, *, create=False):
    if deal.counterparty_id is not None:
        cp = await session.get(Counterparty, deal.counterparty_id)
        if cp is None:
            raise HTTPException(409, "Связанный контрагент не найден; выберите сторону сделки")
    else:
        # Migration already bound the provably unique legacy rows. Repeating name
        # matching later could assign an ambiguous row after another party renames.
        if create:
            raise HTTPException(409, "Контрагент сделки не установлен; выберите или создайте карточку и свяжите её по ID")
        return None
    if cp is not None and create:
        if not cp.is_active or cp.merged_into_id is not None:
            raise HTTPException(409, "Контрагент архивирован или объединён; выберите актуальную сторону")
        deal.counterparty_id = cp.id
    return cp


async def validate_crm_document_buyer(session, deal, buyer):
    """A confirmed document buyer must agree with the known CRM identity."""
    if deal.crm_client_id is None:
        return
    from modules.sales.models import CrmClient

    client = await session.get(CrmClient, deal.crm_client_id)
    if (client is None
            or client.counterparty_id not in (None, buyer.id)
            or (client.unp and client.unp != buyer.unp)):
        raise HTTPException(409, "Покупатель документа расходится с карточкой CRM-клиента")


def confirmed_document_buyer_id():
    """An exact buyer with consistent document, book and current CRM identities."""
    from modules.sales.accounting_ownership import DealOwnership
    from modules.sales.client_document_register import DealClientBinding
    from modules.sales.models import CrmClient, Deal

    return (select(DealClientBinding.counterparty_id)
            .join(DealOwnership, and_(
                DealOwnership.deal_id == DealClientBinding.deal_id,
                DealOwnership.organization_id == DealClientBinding.organization_id,
            ))
            .join(Counterparty, Counterparty.id == DealClientBinding.counterparty_id)
            .outerjoin(CrmClient, CrmClient.id == Deal.crm_client_id)
            .where(
                DealClientBinding.deal_id == Deal.id,
                or_(Deal.counterparty_id.is_(None), Deal.counterparty_id == DealClientBinding.counterparty_id),
                Counterparty.is_active.is_(True),
                Counterparty.merged_into_id.is_(None),
                or_(Deal.crm_client_id.is_(None), and_(
                    CrmClient.id.is_not(None),
                    or_(CrmClient.counterparty_id.is_(None), CrmClient.counterparty_id == Counterparty.id),
                    or_(CrmClient.unp.is_(None), CrmClient.unp == "", CrmClient.unp == Counterparty.unp),
                )),
            ).correlate(Deal).scalar_subquery())


async def party_for_contract(session, deal, *, read_only=False):
    if deal.counterparty_id is not None or deal.crm_client_id is None:
        buyer = await party_for_deal(session, deal, create=not read_only)
        if read_only and (buyer is None or not buyer.is_active or buyer.merged_into_id is not None):
            raise HTTPException(409, "Выберите действующего контрагента сделки перед подготовкой договора")
        return buyer
    from modules.sales.accounting_ownership import DealOwnership
    from modules.sales.client_document_register import DealClientBinding, exact_client

    owner = await session.get(DealOwnership, deal.id)
    binding = await session.get(DealClientBinding, deal.id)
    if owner is None or binding is None or owner.organization_id != binding.organization_id:
        raise HTTPException(409, "Подтвердите покупателя этой сделки перед подготовкой договора")
    buyer = await exact_client(session, binding.counterparty_id, for_claim=not read_only)
    if read_only and (not buyer.is_active or buyer.merged_into_id is not None):
        raise HTTPException(409, "Выберите действующего контрагента сделки перед подготовкой договора")
    await validate_crm_document_buyer(session, deal, buyer)
    return buyer


async def prepare_missing_card_party(session, deal, access, data):
    """Repair the missing legacy party using the same scope as the CRM directory."""
    from modules.sales.access import scope_counterparties

    if deal.crm_client_id is not None or deal.counterparty_id is not None:
        raise HTTPException(409, "Клиент сделки уже связан. Обновите карточку")
    party = await session.scalar(scope_counterparties(
        select(Counterparty).where(Counterparty.id == data["counterparty_id"]),
        access,
    ).with_for_update(read=True).execution_options(populate_existing=True))
    if party is None or not party.is_active or party.merged_into_id is not None:
        raise HTTPException(422, detail={
            "code": "crm_deal_identity_required", "message": "Выберите действующего контрагента из доступного справочника",
        })
    data["counterparty"] = party.display_name or party.name
    if deal.branch_id is not None:
        data["branch_id"] = deal.branch_id


async def prepare_party_change(session, data, *, deal=None):
    """Validate explicit selection; changing only old text clears any stale binding."""
    if deal is not None and not ({"counterparty", "counterparty_id", "branch_id"} & data.keys()):
        return
    cp_id = data.get("counterparty_id", deal.counterparty_id if deal else None)
    branch_id = data.get("branch_id", deal.branch_id if deal else None)
    name = data.get("counterparty", deal.counterparty if deal else "")
    if name is None or not name.strip():
        raise HTTPException(422, "Название контрагента не может быть пустым")
    if deal is not None and deal.counterparty_id is not None and cp_id is None and name == deal.counterparty:
        raise HTTPException(422, "Нельзя удалить связь с контрагентом без выбора новой стороны")
    if deal is not None and "counterparty_id" not in data and name != deal.counterparty:
        cp_id = None
        branch_id = data.get("branch_id")
    if deal is not None and cp_id != deal.counterparty_id and "branch_id" not in data:
        branch_id = None
    if deal is not None:
        from modules.sales.client_document_register import DealClientBinding
        binding = await session.get(DealClientBinding, deal.id)
        if binding is not None and cp_id != binding.counterparty_id:
            raise HTTPException(409, "Выбранная сторона расходится с подтверждённым покупателем; требуется сверка")
    cp = (await session.scalars(select(Counterparty).where(
        Counterparty.id == cp_id,
    ).with_for_update(read=True).execution_options(populate_existing=True))).one_or_none() if cp_id is not None else None
    if cp_id is not None and cp is None:
        raise HTTPException(422, "Выбранный контрагент не найден")
    if cp is None and branch_id is None and (deal is None or name != deal.counterparty):
        cp = await resolve_new_selection(session, name)
    if cp is not None:
        if not cp.is_active or cp.merged_into_id is not None:
            raise HTTPException(409, "Контрагент архивирован или объединён")
        cp_id = cp.id
        # Stable ID is authoritative; untrusted display text cannot identify a party.
        name = cp.display_name or cp.name
    if branch_id is not None:
        branch = (await session.scalars(select(CounterpartyBranch).where(
            CounterpartyBranch.id == branch_id,
        ).with_for_update(read=True).execution_options(populate_existing=True))).one_or_none()
        if cp_id is None or branch is None or branch.legal_entity_id != cp_id or not branch.is_active:
            raise HTTPException(422, "Филиал не принадлежит выбранному активному контрагенту")
    data.update(counterparty=name, counterparty_id=cp_id, branch_id=branch_id)
