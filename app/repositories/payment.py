"""Доступ к записям платежей через текущую сессию."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import DateTime, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import PaymentStatus
from app.core.exceptions import ProcessingFailure
from app.models.payment import Payment
from app.schemas.payment import PaymentCreate


class PaymentRepository:
    """Операции с таблицей payments без самостоятельной фиксации изменений."""

    def __init__(self, session: AsyncSession) -> None:
        """Привязывает операции к сессии вызывающего сервиса.

        Args:
            session: Сессия, общая с Outbox для операции создания.
        """
        self.session = session

    async def insert(self, request: PaymentCreate, key: str, digest: str) -> Payment | None:
        """Вставляет платёж атомарно относительно уникального ключа.

        Args:
            request: Проверенные данные платежа.
            key: Ключ идемпотентности клиента.
            digest: Отпечаток нормализованного запроса.

        Returns:
            Созданная запись или None при конфликте уникального ключа.
        """
        statement = (
            insert(Payment)
            .values(
                amount=request.amount,
                currency=request.currency,
                description=request.description,
                payment_metadata=request.metadata,
                idempotency_key=key,
                request_hash=digest,
                webhook_url=str(request.webhook_url),
            )
            .on_conflict_do_nothing(constraint="uq_payments_idempotency_key")
            .returning(Payment)
        )
        return (await self.session.scalars(statement)).one_or_none()

    async def get_by_key(self, key: str) -> Payment | None:
        """Читает запись по ключу в отдельном SQL-выражении после конфликта вставки.

        Args:
            key: Ключ идемпотентности.

        Returns:
            Видимая в текущей транзакции запись или None.
        """
        return (
            await self.session.scalars(select(Payment).where(Payment.idempotency_key == key))
        ).one_or_none()

    async def get_by_id(self, payment_id: UUID) -> Payment | None:
        """Читает текущее состояние платежа.

        Args:
            payment_id: Идентификатор платежа.

        Returns:
            Найденная запись или None.
        """
        return await self.session.get(Payment, payment_id)

    async def get_for_processing(self, payment_id: UUID) -> tuple[Payment | None, datetime]:
        """Блокирует платёж до фиксации временного владения и читает время БД.

        Args:
            payment_id: Идентификатор платежа.

        Returns:
            Заблокированная запись или None и показание часов PostgreSQL.
        """
        payment = await self.session.get(Payment, payment_id, with_for_update=True)
        now = (
            await self.session.execute(select(func.clock_timestamp(type_=DateTime(timezone=True))))
        ).scalar_one()
        return payment, now

    async def finalize(
        self, payment_id: UUID, token: UUID, status: PaymentStatus
    ) -> Payment | None:
        """Фиксирует переход из pending только от имени действующего владельца.

        Args:
            payment_id: Идентификатор платежа.
            token: Токен владельца.
            status: Полученный финальный результат шлюза.

        Returns:
            Обновлённая запись или None при потере права обработки.
        """
        statement = (
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.processing_token == token,
                Payment.processing_lease_until > func.clock_timestamp(),
                Payment.status == PaymentStatus.PENDING,
            )
            .values(status=status, processed_at=func.clock_timestamp())
            .returning(Payment)
        )
        return (await self.session.scalars(statement)).one_or_none()

    async def finish_attempt(
        self,
        payment_id: UUID,
        token: UUID,
        *,
        failure: ProcessingFailure | None = None,
    ) -> bool:
        """Освобождает владение и атомарно фиксирует исход текущей попытки.

        Args:
            payment_id: Идентификатор платежа.
            token: Токен текущей доставки.
            failure: Неудачный исход или None после подтверждённой доставки webhook.

        Returns:
            Признак обновления записи данным владельцем.
        """
        statement = (
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.processing_token == token,
                Payment.processing_lease_until > func.clock_timestamp(),
            )
            .values(processing_token=None, processing_lease_until=None)
            .returning(Payment.id)
        )
        if failure is None:
            statement = statement.values(
                webhook_delivered_at=func.clock_timestamp(),
                processing_failure_attempt=None,
                processing_failure_reason=None,
                processing_failure_terminal=False,
            )
        else:
            statement = statement.values(
                processing_failure_attempt=failure.attempt,
                processing_failure_reason=str(failure),
                processing_failure_terminal=failure.terminal,
            )
        return (await self.session.scalars(statement)).one_or_none() is not None
