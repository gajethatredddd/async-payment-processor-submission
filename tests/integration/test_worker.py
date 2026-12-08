"""Процессинг платежа через настоящий PostgreSQL, RabbitMQ и HTTP-получатель."""

import asyncio
import json
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import delete, select, update

from app.core.config import Settings
from app.core.database import create_database
from app.core.enums import PaymentStatus
from app.gateways.payment import GatewayResult
from app.main import create_app
from app.messaging.broker import create_broker
from app.messaging.publisher import PaymentPublisher
from app.messaging.queues import DEAD, PAYMENTS, PAYMENTS_EXCHANGE, PaymentQueues
from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.events import PaymentCreated
from app.services.outbox import OutboxService
from app.worker import running_worker

pytestmark = pytest.mark.integration


@dataclass
class FixedGateway:
    """Записывает идентификаторы вызванных операций и возвращает заданный результат."""

    result: GatewayResult
    calls: list[UUID] = field(default_factory=list)

    async def charge(self, payment_id: UUID) -> GatewayResult:
        """Фиксирует попытку списания.

        Args:
            payment_id: Идентификатор операции.

        Returns:
            Результат текущего тестового сценария.
        """
        self.calls.append(payment_id)
        return self.result


class InterruptedGateway:
    """Останавливает обработку после выдачи токена и до результата шлюза."""

    def __init__(self, interrupted: asyncio.Event) -> None:
        """Получает наблюдаемый сигнал входа в вызов.

        Args:
            interrupted: Событие, которое ждёт тест перезапуска.
        """
        self.interrupted = interrupted

    async def charge(self, payment_id: UUID) -> GatewayResult:
        """Имитирует прерванную доставку до внешнего денежного эффекта.

        Args:
            payment_id: Идентификатор операции.

        Raises:
            asyncio.CancelledError: Вызов прерван подобно остановке worker.
        """
        self.interrupted.set()
        raise asyncio.CancelledError


async def observed[T](probe: Callable[[], Awaitable[T]], ready: Callable[[T], bool]) -> T:
    """Дожидается наблюдаемого результата с ограниченным временем ожидания.

    Args:
        probe: Чтение текущего состояния.
        ready: Признак достижения ожидаемого состояния.

    Returns:
        Состояние, удовлетворяющее условию.

    Raises:
        TimeoutError: Состояние не появилось за отведённое время.
    """
    async with asyncio.timeout(20):
        while True:
            state = await probe()
            if ready(state):
                return state
            await asyncio.sleep(0.05)


@pytest.fixture
async def webhook(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[str, list[tuple[str, dict[str, object]]], list[int]]]:
    """Создаёт ограниченный локальный HTTP-получатель с управляемыми ответами.

    Args:
        monkeypatch: Подмена DNS только для выделенного тестового имени.

    Yields:
        URL получателя, принятые тела и очередь кодов ответов.
    """
    requests: list[tuple[str, dict[str, object]]] = []
    statuses: list[int] = []
    loop = asyncio.get_running_loop()
    original = loop.getaddrinfo

    async def resolve(host: str, port: int, **kwargs: int) -> list:
        """Возвращает loopback для одного имени; остальные запросы передаёт ОС.

        Args:
            host: Запрошенный хост.
            port: Порт соединения.
            **kwargs: Параметры вызова DNS.

        Returns:
            Набор адресов для соединения.
        """
        return await original("127.0.0.1" if host == "webhook.test" else host, port, **kwargs)

    async def receive(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Сохраняет уведомление и возвращает заданный код HTTP.

        Args:
            reader: Входящий HTTP-поток.
            writer: Поток для HTTP-ответа.
        """
        try:
            raw_headers = await reader.readuntil(b"\r\n\r\n")
            headers = dict(
                line.decode().lower().split(": ", 1)
                for line in raw_headers.split(b"\r\n")[1:]
                if b": " in line
            )
            body = await reader.readexactly(int(headers["content-length"]))
            requests.append((headers["idempotency-key"], json.loads(body)))
            status = statuses.pop(0) if statuses else 204
            writer.write(f"HTTP/1.1 {status} Test\r\nContent-Length: 0\r\n\r\n".encode())
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    monkeypatch.setattr(loop, "getaddrinfo", resolve)
    async with await asyncio.start_server(receive, host="127.0.0.1", port=0) as server:
        port = server.sockets[0].getsockname()[1]
        yield f"http://webhook.test:{port}/notify", requests, statuses


@pytest.mark.parametrize(
    ("result", "statuses", "delivered", "count"),
    [
        (PaymentStatus.SUCCEEDED, [204], True, 1),
        (PaymentStatus.FAILED, [503, 429, 204], True, 3),
        (PaymentStatus.SUCCEEDED, [503, 503, 503], False, 3),
        (PaymentStatus.SUCCEEDED, [400], False, 1),
    ],
)
async def test_end_to_end(
    settings: Settings,
    webhook: tuple[str, list[tuple[str, dict[str, object]]], list[int]],
    result: GatewayResult,
    statuses: list[int],
    delivered: bool,
    count: int,
) -> None:
    """Проверяет откладывание Outbox, повторы webhook, DLQ и дедупликацию списания.

    Args:
        settings: Параметры отдельных тестовых PostgreSQL и RabbitMQ.
        webhook: Локальный получатель уведомлений.
        result: Финальный результат шлюза.
        statuses: Ответы получателя по порядку.
        delivered: Должна ли доставка завершиться успешно.
        count: Ожидаемое число HTTP-запросов.
    """
    if not os.getenv("TEST_DATABASE_URL") or not os.getenv("TEST_RABBITMQ_URL"):
        pytest.skip("Нужны TEST_DATABASE_URL и TEST_RABBITMQ_URL для отдельного окружения")
    destination, requests, responses = webhook
    responses.extend(statuses)
    settings = settings.model_copy(
        update={"webhook_allowed_test_hosts": frozenset({"webhook.test"})}
    )
    engine, factory = create_database(settings)
    broker = create_broker(settings)
    gateway = FixedGateway(result)
    fatal = asyncio.Event()
    app = create_app(settings)
    payment_id = None
    event = None
    try:
        app.state.sessions = factory
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://api",
            headers={"X-API-Key": "test-key", "Idempotency-Key": str(uuid4())},
        ) as client:
            response = await client.post(
                "/api/v1/payments",
                json={
                    "amount": "10.00",
                    "currency": "EUR",
                    "description": "Заказ",
                    "webhook_url": destination,
                    "metadata": {"order": "1"},
                },
            )
        assert response.status_code == 202
        payment_id = UUID(response.json()["payment_id"])

        async def read_outbox() -> OutboxEvent:
            """Читает сохранённое событие созданного платежа.

            Returns:
                Событие с текущим состоянием публикации.
            """
            async with factory() as session:
                return (
                    await session.scalars(
                        select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id)
                    )
                ).one()

        async def read_payment() -> Payment:
            """Читает результат и отметку доставки платежа.

            Returns:
                Сохранённая запись PostgreSQL.
            """
            async with factory() as session:
                return (
                    await session.scalars(select(Payment).where(Payment.id == payment_id))
                ).one()

        event = PaymentCreated.model_validate((await read_outbox()).payload)
        if delivered and count == 1:
            async with factory.begin() as session:
                await session.execute(
                    update(OutboxEvent)
                    .where(OutboxEvent.id == event.event_id)
                    .values(next_attempt_at=datetime.now(UTC) - timedelta(seconds=1))
                )
            await OutboxService(factory, PaymentPublisher(broker), 10).publish_batch()
            delayed = await read_outbox()
            assert delayed.attempts == 1 and delayed.published_at is None and delayed.last_error
            async with factory.begin() as session:
                await session.execute(
                    update(Payment)
                    .where(Payment.id == payment_id)
                    .values(
                        processing_token=uuid4(),
                        processing_lease_until=datetime.now(UTC) + timedelta(seconds=1),
                    )
                )

        async with broker:
            queues = PaymentQueues(settings.retry_base_delay)
            await queues.declare(broker)
            dead = await broker.declare_queue(DEAD)

            async def read_dead() -> dict[str, object] | None:
                """Забирает диагностическое сообщение тестового платежа.

                Returns:
                    Запись DLQ или None, пока записи нет.
                """
                message = await dead.get(fail=False)
                if message is None:
                    return None
                data = json.loads(message.body)
                await message.ack()
                return data if data["event_id"] == str(event.event_id) else None

            async with httpx.AsyncClient(
                trust_env=False, limits=httpx.Limits(max_keepalive_connections=0)
            ) as http:
                if delivered and count == 1:
                    interrupted = asyncio.Event()
                    async with running_worker(
                        settings, InterruptedGateway(interrupted), http, fatal
                    ):
                        await asyncio.wait_for(interrupted.wait(), timeout=20)
                    pending = await read_payment()
                    assert pending.status == PaymentStatus.PENDING
                    assert pending.processing_token is not None
                    async with factory.begin() as session:
                        await session.execute(
                            update(Payment)
                            .where(Payment.id == payment_id)
                            .values(processing_lease_until=datetime.now(UTC) - timedelta(seconds=1))
                        )
                async with running_worker(settings, gateway, http, fatal):
                    await observed(read_outbox, lambda row: row.published_at is not None)
                    if delivered:
                        await observed(
                            read_payment, lambda row: row.webhook_delivered_at is not None
                        )
                    else:
                        diagnostic = await observed(read_dead, lambda row: row is not None)
                        assert diagnostic is not None
                        assert diagnostic["payment_id"] == str(payment_id)
                        assert diagnostic["attempts"] == count
                        assert (await read_payment()).webhook_delivered_at is None
                        await PaymentPublisher(broker).publish_created(event)

                        async def read_replay() -> tuple[dict[str, object] | None, int]:
                            """Отслеживает повтор DLQ или ошибочный повтор запроса.

                            Returns:
                                Диагностика DLQ и текущее число HTTP-запросов.
                            """
                            return await read_dead(), len(requests)

                        replay, calls = await observed(
                            read_replay, lambda state: state[0] is not None or state[1] > count
                        )
                        assert calls == count
                        assert replay == diagnostic
                    if delivered:
                        publisher = PaymentPublisher(broker)
                        await publisher.publish_created(event)
                        marker = str(uuid4())
                        await publisher.publish(
                            json.dumps({"event_id": marker}), PAYMENTS, PAYMENTS_EXCHANGE, marker
                        )

                        async def read_marker() -> bool:
                            """Проверяет подтверждённую обработку маркера очереди.

                            Returns:
                                True после появления маркера в DLQ.
                            """
                            message = await dead.get(fail=False)
                            if message is None:
                                return False
                            data = json.loads(message.body)
                            await message.ack()
                            return data["event_id"] == marker

                        await observed(read_marker, bool)
                    assert not fatal.is_set()
        assert (await read_payment()).status == result
        assert gateway.calls == [payment_id]
        assert len(requests) == count
        assert len({key for key, _ in requests}) == 1
        key, payload = requests[-1]
        assert payload["event_id"] == key
        assert payload["status"] == result
        assert payload["amount"] == "10.00"
    finally:
        if payment_id is not None:
            async with factory.begin() as session:
                await session.execute(
                    delete(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id)
                )
                await session.execute(delete(Payment).where(Payment.id == payment_id))
        await engine.dispose()
