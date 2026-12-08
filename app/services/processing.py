"""Фиксация результата шлюза и доставка уведомления под временным владением."""

import asyncio
import logging
from datetime import timedelta
from uuid import UUID, uuid4, uuid5

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums import PaymentStatus
from app.core.exceptions import (
    PaymentBusyError,
    PermanentProcessingError,
    ProcessingFailure,
    RetryableProcessingError,
)
from app.gateways.payment import GATEWAY_TIMEOUT, PaymentGateway
from app.models.payment import Payment
from app.repositories.payment import PaymentRepository
from app.schemas.events import MAX_ATTEMPTS, PaymentCreated
from app.schemas.webhook import PaymentWebhook
from app.services.webhook import WebhookService

logger = logging.getLogger(__name__)


class PaymentProcessingService:
    """Проводит платёж и уведомляет клиента без сетевых вызовов в транзакциях."""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        gateway: PaymentGateway,
        webhook: WebhookService,
        lease_seconds: int,
    ) -> None:
        """Получает ресурсы worker и срок владения одной доставкой.

        Args:
            sessions: Фабрика независимых транзакций PostgreSQL.
            gateway: Платёжный провайдер.
            webhook: Сервис доставки результата.
            lease_seconds: Срок исключительного владения в секундах.
        """
        self.sessions = sessions
        self.gateway = gateway
        self.webhook = webhook
        self.lease_duration = timedelta(seconds=lease_seconds)

    async def process(self, event: PaymentCreated) -> None:
        """Завершает обработку и записывает доставку под одним токеном владения.

        Args:
            event: Доставка события платежа.

        Raises:
            PaymentBusyError: Другой обработчик пока владеет платежом.
            PermanentProcessingError: Платёж отсутствует или webhook отклонён постоянно.
            ProcessingFailure: Зафиксирован неудачный исход текущей или прежней попытки.
        """
        token = uuid4()
        payment = await self.claim(event, token)
        if payment is None:
            return
        logger.info(
            "Начата обработка payment_id=%s event_id=%s attempt=%s",
            event.payment_id,
            event.event_id,
            event.attempt,
        )
        try:
            if payment.status == PaymentStatus.PENDING:
                try:
                    async with asyncio.timeout(GATEWAY_TIMEOUT):
                        status = await self.gateway.charge(payment.id)
                except (TimeoutError, OSError) as error:
                    raise RetryableProcessingError("Временный сбой платёжного шлюза") from error
                async with self.sessions.begin() as session:
                    payment = await PaymentRepository(session).finalize(payment.id, token, status)
                    if payment is None:
                        raise PaymentBusyError("Истёк срок владения обработкой")
                logger.info("Результат шлюза payment_id=%s status=%s", event.payment_id, status)
            if payment.processed_at is None or payment.status == PaymentStatus.PENDING:
                raise RuntimeError("Невозможно уведомить о незавершённом платеже")
            payload = PaymentWebhook(
                event_id=uuid5(payment.id, "payment.processed"),
                payment_id=payment.id,
                status=payment.status,
                amount=payment.amount,
                currency=payment.currency,
                metadata=payment.payment_metadata,
                processed_at=payment.processed_at,
            )
            await self.webhook.send(payment.webhook_url, payload)
        except PaymentBusyError:
            raise
        except Exception as error:
            reason = (
                str(error)
                if isinstance(error, (PermanentProcessingError, RetryableProcessingError))
                else f"Ошибка обработки ({type(error).__name__})"
            )
            failure = ProcessingFailure(
                event.attempt,
                reason,
                terminal=isinstance(error, PermanentProcessingError)
                or event.attempt >= MAX_ATTEMPTS,
            )
            async with self.sessions.begin() as session:
                saved = await PaymentRepository(session).finish_attempt(
                    event.payment_id, token, failure=failure
                )
                if not saved:
                    raise PaymentBusyError(
                        "Истёк срок владения до записи исхода попытки"
                    ) from error
            raise failure from error
        async with self.sessions.begin() as session:
            saved = await PaymentRepository(session).finish_attempt(
                event.payment_id, token, failure=None
            )
            if not saved:
                raise PaymentBusyError("Истёк срок владения при доставке webhook")
        logger.info(
            "Обработка завершена payment_id=%s event_id=%s", event.payment_id, event.event_id
        )

    async def claim(self, event: PaymentCreated, token: UUID) -> Payment | None:
        """Блокирует строку на время проверки состояния и назначения нового токена.

        Args:
            event: Событие с номером логической попытки.
            token: Уникальный токен текущей доставки.

        Returns:
            Платёж для обработки или None, если webhook уже доставлен.

        Raises:
            PermanentProcessingError: Платёж отсутствует.
            PaymentBusyError: Право обработки уже выдано и ещё действует.
            ProcessingFailure: Исход прежней попытки уже записан.
        """
        async with self.sessions.begin() as session:
            payment, now = await PaymentRepository(session).get_for_processing(event.payment_id)
            if payment is None:
                raise PermanentProcessingError("Платёж для обработки не найден")
            if payment.webhook_delivered_at is not None:
                return None
            if payment.processing_lease_until is not None and payment.processing_lease_until > now:
                raise PaymentBusyError("Платёж уже обрабатывается")
            failed_attempt = payment.processing_failure_attempt
            reason = payment.processing_failure_reason
            if (
                failed_attempt is not None
                and reason is not None
                and (payment.processing_failure_terminal or event.attempt <= failed_attempt)
            ):
                raise ProcessingFailure(
                    failed_attempt, reason, terminal=payment.processing_failure_terminal
                )
            payment.processing_token = token
            payment.processing_lease_until = now + self.lease_duration
            return payment
