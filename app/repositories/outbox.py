"""Операции с событиями Transactional Outbox."""

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent
from app.schemas.events import PaymentCreated


class OutboxRepository:
    """Записывает события в транзакции, управляемой сервисом."""

    def __init__(self, session: AsyncSession) -> None:
        """Привязывает операции к транзакции создания или публикации.

        Args:
            session: Сессия вызывающего сервиса.
        """
        self.session = session

    def add(self, event: PaymentCreated) -> None:
        """Ставит событие в очередь записи той же транзакции, что создаёт платёж.

        Args:
            event: Версионированное сообщение для последующей публикации.
        """
        self.session.add(
            OutboxEvent(
                id=event.event_id,
                aggregate_id=event.payment_id,
                event_type=event.event_type,
                payload=event.model_dump(mode="json", exclude={"attempt"}),
            )
        )

    async def next_pending(self) -> OutboxEvent | None:
        """Блокирует одно готовое к публикации событие до конца транзакции.

        Returns:
            Первая свободная запись либо None, если готовых событий нет.
        """
        statement = (
            select(OutboxEvent)
            .where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.next_attempt_at <= func.now(),
            )
            .order_by(OutboxEvent.next_attempt_at, OutboxEvent.created_at, OutboxEvent.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        return (await self.session.scalars(statement)).one_or_none()
