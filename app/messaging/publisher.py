"""Публикация постоянных сообщений с проверкой подтверждения RabbitMQ."""

import asyncio
from typing import Protocol

from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from pamqp.commands import Basic

from app.messaging.queues import PAYMENTS, PAYMENTS_EXCHANGE
from app.schemas.events import PaymentCreated

PUBLISH_TIMEOUT = 3


class EventPublisher(Protocol):
    """Контракт публикации, используемый процессом Transactional Outbox."""

    async def publish_created(self, event: PaymentCreated) -> None:
        """Передаёт ответственность подтверждённому маршруту RabbitMQ.

        Args:
            event: Событие принятого платежа.
        """


class PaymentPublisher:
    """Публикует сообщения в настроенные маршруты FastStream."""

    def __init__(self, broker: RabbitBroker) -> None:
        """Использует работающий брокер процесса consumer.

        Args:
            broker: Брокер с включёнными подтверждениями.
        """
        self.broker = broker

    async def publish_created(self, event: PaymentCreated) -> None:
        """Публикует исходное событие в очередь payments.new.

        Args:
            event: Событие Outbox.
        """
        await self.publish(
            event.model_dump_json(), PAYMENTS, PAYMENTS_EXCHANGE, str(event.event_id)
        )

    async def publish(
        self, body: str, queue: RabbitQueue, exchange: RabbitExchange, message_id: str
    ) -> None:
        """Ограничивает ожидание доставки и требует подтверждение Basic.Ack.

        Args:
            body: Сериализованное сообщение.
            queue: Очередь назначения.
            exchange: Точка обмена, связанная с очередью.
            message_id: Стабильный идентификатор исходного события.

        Raises:
            RuntimeError: Брокер не подтвердил публикацию.
            TimeoutError: Время передачи превышено.
        """
        async with asyncio.timeout(PUBLISH_TIMEOUT):
            confirmation = await self.broker.publish(
                body.encode(),
                queue=queue,
                exchange=exchange,
                routing_key=queue.name,
                content_type="application/json",
                mandatory=True,
                persist=True,
                timeout=PUBLISH_TIMEOUT,
                message_id=message_id,
            )
        if not isinstance(confirmation, Basic.Ack):
            raise RuntimeError("RabbitMQ не подтвердил публикацию")
