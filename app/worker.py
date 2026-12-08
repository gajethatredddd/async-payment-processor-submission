"""Запуск общего процесса consumer и Transactional Outbox."""

import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx

from app.consumers.payment import register_payment_consumer
from app.core.config import Settings
from app.core.database import create_database
from app.core.logging import configure_logging
from app.gateways.payment import PaymentGateway, SimulatedPaymentGateway
from app.messaging.broker import create_broker
from app.messaging.publisher import PaymentPublisher
from app.messaging.queues import PaymentQueues
from app.services.outbox import OutboxService
from app.services.processing import PaymentProcessingService
from app.services.webhook import WebhookService

logger = logging.getLogger(__name__)


@asynccontextmanager
async def running_worker(
    settings: Settings,
    gateway: PaymentGateway,
    client: httpx.AsyncClient,
    fatal: asyncio.Event,
) -> AsyncIterator[None]:
    """Создаёт ресурсы worker, топологию RabbitMQ и запускает публикацию Outbox.

    Args:
        settings: Параметры подключений и обработки.
        gateway: Шлюз, внедряемый для предсказуемых тестов.
        client: HTTP-клиент, живущий дольше всех доставок.
        fatal: Сигнал сбоя передачи ответственности RabbitMQ.

    Yields:
        Управление после объявления очередей и запуска consumer.
    """
    engine, sessions = create_database(settings)
    broker = create_broker(settings)
    queues = PaymentQueues(settings.retry_base_delay)
    publisher = PaymentPublisher(broker)
    webhook = WebhookService(client, settings.webhook_timeout, settings.webhook_allowed_test_hosts)
    processing = PaymentProcessingService(
        sessions, gateway, webhook, settings.processing_lease_seconds
    )
    register_payment_consumer(broker, processing, publisher, queues, fatal)
    stop = asyncio.Event()
    try:
        async with broker:
            await queues.declare(broker)
            await broker.start()
            outbox = OutboxService(sessions, publisher, settings.outbox_batch_size)
            task = asyncio.create_task(outbox.run(stop, settings.outbox_poll_interval))
            logger.info("Consumer и Outbox запущены")
            try:
                yield
            finally:
                stop.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
    finally:
        await engine.dispose()
        logger.info("Consumer и Outbox остановлены")


async def main() -> None:
    """Обрабатывает сигналы ОС и завершает процесс при сбое передачи RabbitMQ.

    Raises:
        RuntimeError: Передача не подтверждена и worker должен быть перезапущен.
    """
    configured = Settings()  # type: ignore[call-arg]
    configure_logging(configured.log_level)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    fatal = asyncio.Event()

    def request_stop(_signal: int, _frame: object) -> None:
        """Переводит сигнал процесса в событие асинхронного цикла.

        Args:
            _signal: Полученный сигнал ОС.
            _frame: Неиспользуемый кадр Python.
        """
        loop.call_soon_threadsafe(stop.set)

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    async with httpx.AsyncClient(
        timeout=configured.webhook_timeout,
        trust_env=False,
        follow_redirects=False,
        limits=httpx.Limits(max_keepalive_connections=0),
    ) as client:
        async with running_worker(configured, SimulatedPaymentGateway(), client, fatal):
            tasks = [asyncio.create_task(stop.wait()), asyncio.create_task(fatal.wait())]
            try:
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
    if fatal.is_set():
        raise RuntimeError("Worker остановлен после сбоя передачи сообщения RabbitMQ")


if __name__ == "__main__":
    asyncio.run(main())
