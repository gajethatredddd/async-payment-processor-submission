"""Настройка соединения FastStream с подтверждением маршрутизации."""

from faststream.rabbit import Channel, RabbitBroker

from app.core.config import Settings


def create_broker(settings: Settings) -> RabbitBroker:
    """Создаёт брокер с ограниченным числом доставок в работе.

    Args:
        settings: Адрес RabbitMQ и предел предварительной доставки.

    Returns:
        Брокер с publisher confirms и исключением при возврате сообщения.
    """
    return RabbitBroker(
        str(settings.rabbitmq_url),
        default_channel=Channel(
            prefetch_count=settings.broker_prefetch_count,
            publisher_confirms=True,
            on_return_raises=True,
        ),
        graceful_timeout=settings.processing_lease_seconds,
        timeout=5,
        logger=None,
    )
