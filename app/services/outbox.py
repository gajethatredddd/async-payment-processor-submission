"""Регулярная подтверждаемая публикация сохранённых сообщений."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from random import uniform

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.messaging.publisher import EventPublisher
from app.repositories.outbox import OutboxRepository
from app.schemas.events import PaymentCreated

logger = logging.getLogger(__name__)
MAX_PUBLISH_DELAY = 60


class OutboxService:
    """Выбирает события с блокировкой и повторяет неудавшиеся публикации."""

    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], publisher: EventPublisher, batch_size: int
    ) -> None:
        """Связывает Outbox с фабрикой сессий и подтверждаемым издателем.

        Args:
            sessions: Фабрика сессий worker.
            publisher: Издатель событий RabbitMQ.
            batch_size: Верхняя граница событий за проход.
        """
        self.sessions = sessions
        self.publisher = publisher
        self.batch_size = batch_size

    async def publish_batch(self) -> int:
        """Обрабатывает порцию событий отдельными транзакциями с короткими блокировками.

        Returns:
            Число обработанных записей, включая отложенные после ошибки.
        """
        for index in range(self.batch_size):
            async with self.sessions.begin() as session:
                event = await OutboxRepository(session).next_pending()
                if event is None:
                    return index
                event.attempts += 1
                try:
                    await self.publisher.publish_created(
                        PaymentCreated.model_validate(event.payload)
                    )
                except Exception as error:
                    event.last_error = f"Ошибка публикации ({type(error).__name__})"
                    limit = min(MAX_PUBLISH_DELAY, 2 ** min(event.attempts, 6))
                    event.next_attempt_at = datetime.now(UTC) + timedelta(
                        seconds=uniform(limit / 2, limit)
                    )
                    logger.warning(
                        "Публикация отложена event_id=%s payment_id=%s attempt=%s тип=%s",
                        event.id,
                        event.aggregate_id,
                        event.attempts,
                        type(error).__name__,
                    )
                else:
                    event.published_at = datetime.now(UTC)
                    event.last_error = None
                    logger.info(
                        "Событие опубликовано event_id=%s payment_id=%s",
                        event.id,
                        event.aggregate_id,
                    )
        return self.batch_size

    async def run(self, stop: asyncio.Event, interval: float) -> None:
        """Проверяет Outbox до остановки, переживая временный сбой PostgreSQL.

        Args:
            stop: Событие корректной остановки worker.
            interval: Интервал повторной выборки.
        """
        while not stop.is_set():
            try:
                await self.publish_batch()
            except Exception as error:
                logger.error("Ошибка обращения к Outbox тип=%s", type(error).__name__)
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except TimeoutError:
                continue
