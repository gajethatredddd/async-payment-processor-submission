"""Маршрутизация результата доставки RabbitMQ после вызова сервиса."""

import asyncio
import json
import logging
from uuid import UUID, uuid4

from faststream import AckPolicy
from faststream.rabbit import RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from pydantic import ValidationError

from app.core.exceptions import PaymentBusyError, PermanentProcessingError, ProcessingFailure
from app.messaging.publisher import PaymentPublisher
from app.messaging.queues import (
    DEAD,
    DEAD_EXCHANGE,
    PAYMENTS,
    PAYMENTS_EXCHANGE,
    RETRY_EXCHANGE,
    PaymentQueues,
)
from app.schemas.events import MAX_ATTEMPTS, PaymentCreated
from app.services.processing import PaymentProcessingService

logger = logging.getLogger(__name__)


def register_payment_consumer(
    broker: RabbitBroker,
    processing: PaymentProcessingService,
    publisher: PaymentPublisher,
    queues: PaymentQueues,
    fatal: asyncio.Event,
) -> None:
    """Добавляет единственный обработчик с ручным подтверждением.

    Args:
        broker: Брокер worker.
        processing: Сервис проведения платежей и отправки уведомлений.
        publisher: Подтверждаемый издатель повторов и DLQ.
        queues: Маршруты отложенных доставок.
        fatal: Сигнал остановки при сбое передачи ответственности.
    """

    async def decode_raw(message: RabbitMessage) -> bytes:
        """Оставляет валидацию JSON получателю, чтобы ошибки попали в DLQ.

        Args:
            message: Полученная доставка FastStream.

        Returns:
            Исходное тело AMQP-сообщения.
        """
        return message.raw_message.body

    async def dead_letter(
        event_id: str, payment_id: str | None, attempts: int, reason: str
    ) -> None:
        """Публикует безопасную диагностическую запись и ожидает подтверждение.

        Args:
            event_id: Устойчивый идентификатор исходного события.
            payment_id: Идентификатор платежа при наличии.
            attempts: Номер последней логической попытки.
            reason: Безопасная причина завершения доставки.
        """
        body = json.dumps(
            {"event_id": event_id, "payment_id": payment_id, "attempts": attempts, "error": reason},
            ensure_ascii=False,
        )
        await publisher.publish(body, DEAD, DEAD_EXCHANGE, event_id)
        logger.warning(
            "Сообщение направлено в DLQ event_id=%s payment_id=%s attempt=%s причина=%s",
            event_id,
            payment_id,
            attempts,
            reason,
        )

    async def handle(event: PaymentCreated) -> None:
        """Передаёт сообщение в следующий маршрут, если обработку нельзя завершить.

        Args:
            event: Проверенное сообщение текущей попытки.
        """
        event_id = str(event.event_id)
        try:
            await processing.process(event)
        except PaymentBusyError:
            await publisher.publish(event.model_dump_json(), queues.busy, RETRY_EXCHANGE, event_id)
            return
        except ProcessingFailure as error:
            failure = error
        except PermanentProcessingError as error:
            failure = ProcessingFailure(event.attempt, str(error), terminal=True)
        except Exception as error:
            failure = ProcessingFailure(
                event.attempt,
                f"Ошибка обработки ({type(error).__name__})",
                terminal=event.attempt >= MAX_ATTEMPTS,
            )
        else:
            return

        payment_id = str(event.payment_id)
        if failure.terminal:
            await dead_letter(event_id, payment_id, failure.attempt, str(failure))
            return
        retry = event.model_copy(update={"attempt": failure.attempt + 1})
        queue = queues.retries[failure.attempt - 1]
        await publisher.publish(retry.model_dump_json(), queue, RETRY_EXCHANGE, event_id)
        logger.warning(
            "Обработка отложена event_id=%s payment_id=%s attempt=%s причина=%s",
            event_id,
            payment_id,
            retry.attempt,
            failure,
        )

    @broker.subscriber(
        PAYMENTS, PAYMENTS_EXCHANGE, ack_policy=AckPolicy.MANUAL, decoder=decode_raw, no_reply=True
    )
    async def consume(message: RabbitMessage) -> None:
        """Подтверждает только обработанное или переданное сообщение.

        Args:
            message: Доставка, остающаяся неподтверждённой при сбое RabbitMQ.
        """
        try:
            try:
                event = PaymentCreated.model_validate_json(message.raw_message.body)
            except ValidationError:
                event_id, payment_id, attempts = recover_fields(message.raw_message.body)
                await dead_letter(event_id, payment_id, attempts, "Некорректная схема события")
            else:
                await handle(event)
            await message.ack()
        except Exception as error:
            logger.error("Передача сообщения прервана тип=%s", type(error).__name__)
            fatal.set()


def recover_fields(body: bytes) -> tuple[str, str | None, int]:
    """Извлекает из некорректного сообщения только проверенные диагностические поля.

    Args:
        body: Байты исходной доставки.

    Returns:
        Идентификаторы события и платежа и допустимый номер попытки.
    """
    try:
        fields = json.loads(body)
    except (ValueError, RecursionError):
        fields = None
    if not isinstance(fields, dict):
        return str(uuid4()), None, 1
    identifiers: list[str | None] = []
    for name in ("event_id", "payment_id"):
        value = fields.get(name)
        try:
            identifiers.append(str(UUID(value)) if isinstance(value, str) else None)
        except ValueError:
            identifiers.append(None)
    attempt = fields.get("attempt")
    valid_attempt = attempt if type(attempt) is int and 1 <= attempt <= MAX_ATTEMPTS else 1
    return identifiers[0] or str(uuid4()), identifiers[1], valid_attempt
