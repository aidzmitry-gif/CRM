"""Модуль Sales (CRM) — реализация ModuleContract.

Заглушка-каркас: регистрирует API-роутер, обработчик события, пустой workflow,
права RBAC, Telegram-команды и виджет панели владельца — чтобы на живом примере
увидеть, как модуль подключается к ядру. Наполнение — части 7–11 дорожной карты.
"""
from __future__ import annotations

import logging

from core.runtime.contract import ModuleContract, Widget
from core.runtime.core import Core
from core.services.logistics import DELIVERY_QUANTITIES_RECORDED, PICKUP_RECEIPT_RECORDED
from modules.sales import (
    accounting_ownership,
    catalog_price_routes,
    client_document_register,
    crm_config_access_routes,
    customer_services,
    deal_loss,
    deal_receiving,
    document_branding,
    document_register,
    document_registry,
    invoice_cancellation,
    invoice_notification_routes,
    invoice_reconciliation,
    invoice_settlements,
    mail_inbound,
    mail_routes,
    mail_routing,
    routes,
    service_performances,
    staff_chats,
    telegram,
    tender_submission,
)
from modules.sales.calls import (
    on_call_answered,
    on_call_ended,
    on_call_transfer,
    on_incoming_call,
)
from modules.sales.crm_client_lookup import SalesCrmClientLookup
from modules.sales.events import (
    on_deal_created,
    on_deal_won_handoff,
    on_delivery_quantities_recorded,
    on_incoming_message_ai,
    on_lead_converted,
    on_payment_paid,
    on_pickup_receipt_recorded,
    on_plan_approved,
    on_procurement_received,
    on_shipment_delivered,
)
from modules.sales.invoice_notifications import (
    on_invoice_cancelled_notification,
    on_invoice_expiring_notification,
)
from modules.sales.mail_queue import EmailWorker
from modules.sales.permissions import PERMISSIONS, ROLES
from modules.sales.reservation_source import SalesReservationSource
from modules.sales.reserve import tick_invoice_reserve
from modules.sales.touch_history import SalesTouchHistory
from modules.sales.workflows import DealApprovalWorkflow

logger = logging.getLogger("aios.sales")


class SalesModule(ModuleContract):
    name = "sales"
    version = "0.1.0"
    api_prefix = "/sales"

    def register(self, core: Core) -> None:
        from modules.sales.shipping_producer import SalesShippingProducer

        core.services.shipping_producer.register("order", SalesShippingProducer(core))
        core.include_router(routes.router, prefix=self.api_prefix)
        core.include_router(catalog_price_routes.router, prefix=self.api_prefix)
        core.include_router(customer_services.router, prefix=self.api_prefix)
        core.include_router(deal_loss.router, prefix=self.api_prefix)
        core.include_router(tender_submission.router, prefix=self.api_prefix)
        core.include_router(document_register.router, prefix=self.api_prefix)
        core.include_router(document_branding.router, prefix=self.api_prefix)
        core.include_router(staff_chats.router, prefix=self.api_prefix)
        core.include_router(document_registry.router, prefix=self.api_prefix)
        core.include_router(client_document_register.router, prefix=self.api_prefix)
        core.include_router(crm_config_access_routes.router, prefix=self.api_prefix)
        core.include_router(deal_receiving.router, prefix=self.api_prefix)
        core.include_router(accounting_ownership.router, prefix=self.api_prefix)
        core.include_router(invoice_settlements.router, prefix=self.api_prefix)
        core.include_router(invoice_reconciliation.router, prefix=self.api_prefix)
        core.include_router(invoice_cancellation.router, prefix=self.api_prefix)
        core.include_router(service_performances.router, prefix=self.api_prefix)
        core.include_router(invoice_notification_routes.router, prefix=self.api_prefix)
        core.include_router(mail_routes.router, prefix=self.api_prefix)
        core.include_router(mail_routing.router, prefix=self.api_prefix)
        core.include_router(mail_inbound.router)
        email_worker = EmailWorker(core.services)
        core.on_startup(email_worker.start)
        core.on_shutdown(email_worker.stop)
        # Лиды: фронт бьёт в /leads (был 404 — отдавались на /sales/leads). Монтируем тот же
        # роутер на /leads (фронт) и /sales/leads (back-compat). Полный вынос — Шаг 2 ТЗ.
        core.include_router(routes.leads_router, prefix="/leads")
        core.include_router(routes.leads_router, prefix="/sales/leads")
        core.subscribe("sales.deal.created", on_deal_created)
        # П10 ТЗ: won → handoff downstream (контракт для логистики/финансов/офиса).
        core.subscribe("sales.deal.won", on_deal_won_handoff)
        # AI-агент модуля как обработчик событий (Итерация 1, §2.5)
        core.subscribe("sales.message.sent", on_incoming_message_ai)
        # обратные межмодульные связи, замыкающие циклы (§2.5)
        core.subscribe("leads.lead.converted", on_lead_converted)  # лид → сделка (репо лидов)
        core.subscribe("finance.payment.paid", on_payment_paid)  # оплата → документ оплачен
        core.subscribe("logistics.shipment.delivered", on_shipment_delivered)
        core.subscribe(DELIVERY_QUANTITIES_RECORDED, on_delivery_quantities_recorded)
        core.subscribe(PICKUP_RECEIPT_RECORDED, on_pickup_receipt_recorded)
        # S3-3: поставка пришла → сигнал продавцу на сделках с этим SKU (sales.supply.arrived)
        core.subscribe("procurement.received", on_procurement_received)
        # S3-5: согласованный план РОП → цель скорборда (KpiTarget), не из сида
        core.subscribe("sales.plan.approved", on_plan_approved)
        core.subscribe("sales.invoice.expiring", on_invoice_expiring_notification)
        core.subscribe("sales.invoice.cancelled", on_invoice_cancelled_notification)
        # телефония (SALES-50): события коннектора → журнал звонков + push карточки продавцу
        core.subscribe("telephony.call.incoming", on_incoming_call)
        core.subscribe("telephony.call.answered", on_call_answered)
        core.subscribe("telephony.call.ended", on_call_ended)
        core.subscribe("telephony.call.transfer", on_call_transfer)
        core.register_workflow(DealApprovalWorkflow.name, DealApprovalWorkflow)
        core.declare_permissions(PERMISSIONS)
        for role in ROLES:
            core.declare_role(role)
        for command in telegram.COMMANDS:
            core.register_telegram(command)
        core.register_widget(Widget("sales_pipeline", "Воронка продаж", source="sales.deals"))
        # M5: наполняем фасад истории касаний для 360°-карточки контрагента в ядре
        # (звонки/сообщения/сделки). Без этого core.services.touch_history=None → карточка
        # без истории (graceful). Реализация не лезет в схему ядра — только читает свою.
        core.services.touch_history = SalesTouchHistory()
        core.services.sales_source = SalesReservationSource()
        core.services.crm_clients = SalesCrmClientLookup()
        core.on_startup(self._on_startup)
        # SALES-51: периодический шаг — срок/напоминание/аннулирование резерва под счёт
        core.on_tick(tick_invoice_reserve)

    async def _on_startup(self) -> None:
        logger.info("Sales: модуль готов (каркас)")


def get_module() -> ModuleContract:
    """Фабрика модуля, вызываемая загрузчиком ядра."""
    return SalesModule()
