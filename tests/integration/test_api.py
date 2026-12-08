"""Публичное API и атомарное создание платежей в PostgreSQL."""

import asyncio
import os
from collections.abc import AsyncIterator
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.database import create_database
from app.main import create_app
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.repositories.outbox import OutboxRepository
from app.repositories.payment import PaymentRepository
from app.schemas.events import PaymentCreated
from app.schemas.payment import PaymentCreate
from app.services.payment import PaymentService

pytestmark = pytest.mark.integration
PATH = "/api/v1/payments"
PAYMENT = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Оплата заказа",
    "webhook_url": "https://example.com/notify",
}


@pytest.fixture
async def sessions(settings: Settings) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Предоставляет фабрику сессий отдельной мигрированной базы.

    Args:
        settings: Параметры тестовой базы.

    Yields:
        Фабрика сессий тестового пула.
    """
    if not os.getenv("TEST_DATABASE_URL"):
        pytest.skip("TEST_DATABASE_URL не задан для отдельной базы PostgreSQL")
    engine, factory = create_database(settings)
    try:
        yield factory
    finally:
        await engine.dispose()


@pytest.fixture
async def client(
    settings: Settings, sessions: async_sessionmaker[AsyncSession]
) -> AsyncIterator[AsyncClient]:
    """Запускает маршруты с тестовой базой и HTTP-клиентом в одном процессе.

    Args:
        settings: Настройки API.
        sessions: Фабрика сессий тестового пула.

    Yields:
        Клиент ASGI с действующим ключом.
    """
    app = create_app(settings)
    app.state.sessions = sessions
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://api",
        headers={"X-API-Key": "test-key"},
    ) as http:
        yield http


async def test_concurrent_creation_and_replay(
    client: AsyncClient, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Подтверждает одну запись платежа и одно событие при конкурентном повторе.

    Args:
        client: Клиент HTTP API.
        sessions: Фабрика сессий для проверки сохранённых данных.
    """
    key = str(uuid4())
    headers = {"Idempotency-Key": key}
    responses = await asyncio.gather(
        *(client.post(PATH, json=PAYMENT, headers=headers) for _ in range(5))
    )
    assert all(item.status_code == 202 for item in responses)
    accepted = responses[0].json()
    assert all(item.json() == accepted for item in responses)
    assert accepted["status"] == "pending"
    async with sessions() as session:
        payment = await session.scalar(select(Payment).where(Payment.idempotency_key == key))
        assert payment is not None
        assert str(payment.id) == accepted["payment_id"]
        assert (
            await session.scalar(
                select(func.count())
                .select_from(OutboxEvent)
                .where(OutboxEvent.aggregate_id == payment.id)
            )
            == 1
        )
    current = await client.get(f"{PATH}/{accepted['payment_id']}")
    assert current.status_code == 200
    assert current.json()["amount"] == "1500.00"
    assert "request_hash" not in current.json()
    conflict = await client.post(PATH, json={**PAYMENT, "amount": "10.00"}, headers=headers)
    assert conflict.status_code == 409
    async with sessions.begin() as session:
        await session.execute(delete(OutboxEvent).where(OutboxEvent.aggregate_id == payment.id))
        await session.execute(delete(Payment).where(Payment.id == payment.id))


async def test_http_errors(client: AsyncClient) -> None:
    """Проверяет 401, 404 и 422 на публичных маршрутах.

    Args:
        client: Клиент HTTP API.
    """
    payment_path = f"{PATH}/{uuid4()}"
    assert (await client.get(payment_path, headers={"X-API-Key": "wrong"})).status_code == 401
    assert (await client.get(payment_path, headers={"X-API-Key": ""})).status_code == 401
    assert (await client.get(payment_path)).status_code == 404
    assert (await client.post(PATH, json=PAYMENT)).status_code == 422
    assert (await client.get("/openapi.json", headers={"X-API-Key": "wrong"})).status_code == 401
    assert (await client.get("/openapi.json")).status_code == 200


async def test_outbox_failure_rolls_back_payment(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    """Проверяет откат платежа при сбое записи связанного события.

    Args:
        sessions: Фабрика сессий мигрированной базы.
    """

    class BrokenOutbox(OutboxRepository):
        """Прерывает транзакцию после успешной вставки платежа."""

        def add(self, event: PaymentCreated) -> None:
            """Сигнализирует об ошибке записи события.

            Args:
                event: Событие вставленного платежа.

            Raises:
                RuntimeError: Имитируемый сбой Outbox.
            """
            raise RuntimeError("Сбой записи события")

    key = str(uuid4())
    async with sessions() as session:
        service = PaymentService(session, PaymentRepository(session), BrokenOutbox(session))
        with pytest.raises(RuntimeError, match="Сбой записи события"):
            await service.create(PaymentCreate.model_validate(PAYMENT), key)
        assert await PaymentRepository(session).get_by_key(key) is None


@pytest.mark.parametrize(
    "invalid",
    [
        {"description": "Заказ\x00"},
        {"metadata": {"nested": [{"invalid\x00": "value"}]}},
        {"metadata": {"nested": ["\x00"]}},
    ],
)
async def test_rejects_values_incompatible_with_postgres(
    client: AsyncClient, invalid: dict[str, object]
) -> None:
    """Возвращает 422 для строк, которые PostgreSQL не может сохранить.

    Args:
        client: Клиент HTTP API.
        invalid: Некорректная строка в тексте или вложенном JSON.
    """
    response = await client.post(
        PATH, json={**PAYMENT, **invalid}, headers={"Idempotency-Key": str(uuid4())}
    )
    assert response.status_code == 422
    assert response.json()["fields"]


async def test_database_rejects_non_finite_amount(
    client: AsyncClient, sessions: async_sessionmaker[AsyncSession]
) -> None:
    """Проверяет ограничение БД независимо от валидации денежного поля в API.

    Args:
        client: Клиент HTTP API.
        sessions: Фабрика сессий мигрированной базы PostgreSQL.
    """
    response = await client.post(PATH, json=PAYMENT, headers={"Idempotency-Key": str(uuid4())})
    assert response.status_code == 202
    payment_id = UUID(response.json()["payment_id"])
    try:
        with pytest.raises(IntegrityError, match="ck_payments_finite_amount"):
            async with sessions.begin() as session:
                await session.execute(
                    update(Payment).where(Payment.id == payment_id).values(amount=Decimal("NaN"))
                )
    finally:
        async with sessions.begin() as session:
            await session.execute(delete(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id))
            await session.execute(delete(Payment).where(Payment.id == payment_id))
