"""Создание платежа с идемпотентной записью события."""

import logging
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import IdempotencyConflictError, PaymentNotFoundError
from app.repositories.outbox import OutboxRepository
from app.repositories.payment import PaymentRepository
from app.schemas.events import PaymentCreated
from app.schemas.payment import PaymentAccepted, PaymentCreate, PaymentDetails

logger = logging.getLogger(__name__)


class PaymentService:
    """Создаёт и читает платежи независимо от доступности RabbitMQ."""

    def __init__(
        self, session: AsyncSession, payments: PaymentRepository, outbox: OutboxRepository
    ) -> None:
        """Принимает репозитории, работающие в одной сессии.

        Args:
            session: Сессия для общей транзакции.
            payments: Репозиторий платежей.
            outbox: Репозиторий событий.
        """
        self.session = session
        self.payments = payments
        self.outbox = outbox

    async def create(self, request: PaymentCreate, key: str) -> PaymentAccepted:
        """Создаёт платёж и событие или возвращает первоначальную квитанцию.

        Args:
            request: Нормализованные данные запроса.
            key: Ключ идемпотентности.

        Returns:
            Квитанция о приёме, сохраняющая исходный статус даже после обработки.

        Raises:
            IdempotencyConflictError: Ключ связан с запросом другого содержания.
        """
        digest = request.request_hash()
        async with self.session.begin():
            payment = await self.payments.insert(request, key, digest)
            event_id = None
            if payment is None:
                payment = await self.payments.get_by_key(key)
                if payment is None:
                    raise RuntimeError("Не найдена запись, вызвавшая конфликт ключа")
                if payment.request_hash != digest:
                    logger.warning("Конфликт идемпотентности payment_id=%s", payment.id)
                    raise IdempotencyConflictError("Ключ идемпотентности уже использован")
            else:
                event_id = uuid4()
                self.outbox.add(
                    PaymentCreated(
                        event_id=event_id,
                        event_type="payment.created",
                        payment_id=payment.id,
                        occurred_at=payment.created_at,
                        schema_version=1,
                    )
                )
            accepted = PaymentAccepted(payment_id=payment.id, created_at=payment.created_at)
        if event_id is None:
            logger.info("Повторный запрос принят payment_id=%s", accepted.payment_id)
        else:
            logger.info(
                "Платёж и событие созданы payment_id=%s event_id=%s", accepted.payment_id, event_id
            )
        return accepted

    async def get(self, payment_id: UUID) -> PaymentDetails:
        """Получает публичное состояние платежа.

        Args:
            payment_id: Идентификатор платежа.

        Returns:
            Поля платежа, доступные клиенту.

        Raises:
            PaymentNotFoundError: Платёж отсутствует.
        """
        async with self.session.begin():
            payment = await self.payments.get_by_id(payment_id)
            if payment is None:
                raise PaymentNotFoundError("Платёж не найден")
            return PaymentDetails.model_validate(payment)
