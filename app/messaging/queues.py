"""Постоянные очереди RabbitMQ, включая отложенную доставку."""

from faststream.rabbit import RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas.queue import QueueType

from app.schemas.events import MAX_ATTEMPTS

PAYMENTS_EXCHANGE = RabbitExchange("payments.exchange")
RETRY_EXCHANGE = RabbitExchange("payments.retry.exchange")
DEAD_EXCHANGE = RabbitExchange("payments.dlx")
PAYMENTS = RabbitQueue("payments.new", QueueType.QUORUM, arguments={"x-delivery-limit": -1})
DEAD = RabbitQueue("payments.dlq", QueueType.QUORUM)


class PaymentQueues:
    """Две очереди повторов и очередь ожидания временно занятого платежа."""

    def __init__(self, base_delay: int) -> None:
        """Вычисляет TTL отложенных очередей при запуске worker.

        Args:
            base_delay: Задержка перед первым повтором в секундах.
        """
        self.retries = tuple(
            self.delayed_queue(f"payments.retry.{repeat}", base_delay * 2 ** (repeat - 1))
            for repeat in range(1, MAX_ATTEMPTS)
        )
        self.busy = self.delayed_queue("payments.busy", base_delay)

    @staticmethod
    def delayed_queue(name: str, delay: int) -> RabbitQueue:
        """Настраивает подтверждаемую доставку в основную очередь после TTL.

        Args:
            name: Имя очереди ожидания.
            delay: TTL сообщения в секундах.

        Returns:
            Постоянная quorum-очередь с доставкой через DLX как минимум один раз.
        """
        return RabbitQueue(
            name,
            QueueType.QUORUM,
            arguments={
                "x-message-ttl": delay * 1000,
                "x-dead-letter-exchange": PAYMENTS_EXCHANGE.name,
                "x-dead-letter-routing-key": PAYMENTS.name,
                "x-dead-letter-strategy": "at-least-once",
                "x-overflow": "reject-publish",
            },
        )

    async def declare(self, broker: RabbitBroker) -> None:
        """Создаёт и связывает маршруты до приёма и публикации сообщений.

        Args:
            broker: Подключённый брокер FastStream.
        """
        bindings = (
            (PAYMENTS_EXCHANGE, (PAYMENTS,)),
            (RETRY_EXCHANGE, (*self.retries, self.busy)),
            (DEAD_EXCHANGE, (DEAD,)),
        )
        for exchange, queues in bindings:
            declared_exchange = await broker.declare_exchange(exchange)
            for queue in queues:
                declared_queue = await broker.declare_queue(queue)
                await declared_queue.bind(declared_exchange, routing_key=queue.name)
