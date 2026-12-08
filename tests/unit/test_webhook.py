"""Классификация ответов webhook и запрет соединения с закрытым адресом."""

from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest

from app.core.enums import Currency, PaymentStatus
from app.core.exceptions import PermanentProcessingError, RetryableProcessingError
from app.schemas.webhook import PaymentWebhook
from app.services.webhook import WebhookService


@pytest.fixture
def payload() -> PaymentWebhook:
    """Формирует завершённый платёж для передачи получателю.

    Returns:
        Уведомление о проведении платежа.
    """
    return PaymentWebhook(
        event_id=uuid4(),
        payment_id=uuid4(),
        status=PaymentStatus.SUCCEEDED,
        amount=Decimal("10.50"),
        currency=Currency.RUB,
        metadata={},
        processed_at=datetime.now(UTC),
    )


@pytest.mark.parametrize(
    ("code", "failure"),
    [
        (204, None),
        (301, PermanentProcessingError),
        (400, PermanentProcessingError),
        (408, RetryableProcessingError),
        (429, RetryableProcessingError),
        (503, RetryableProcessingError),
    ],
)
async def test_classifies_webhook(
    payload: PaymentWebhook, code: int, failure: type[Exception] | None
) -> None:
    """Проверяет классификацию HTTP и стабильный идентификатор уведомления.

    Args:
        payload: Уведомление о финальном статусе.
        code: Ответ тестового получателя.
        failure: Ожидаемая категория ошибки или None при успехе.
    """

    def reply(request: httpx.Request) -> httpx.Response:
        """Отвечает заданным кодом после проверки контракта HTTP.

        Args:
            request: Запрос к получателю.

        Returns:
            Контролируемый ответ без сетевого обращения.
        """
        assert request.method == "POST"
        assert request.headers["Idempotency-Key"] == str(payload.event_id)
        assert request.headers["Host"] == "8.8.8.8"
        assert PaymentWebhook.model_validate_json(request.content) == payload
        return httpx.Response(code, headers={"Location": "http://127.0.0.1/"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(reply)) as client:
        sender = WebhookService(client, 2, frozenset())
        if failure is None:
            await sender.send("https://8.8.8.8/notify", payload)
        else:
            with pytest.raises(failure):
                await sender.send("https://8.8.8.8/notify", payload)


async def test_refuses_non_public_connection(payload: PaymentWebhook) -> None:
    """Проверяет, что закрытый адрес отклоняется до вызова HTTP-клиента.

    Args:
        payload: Уведомление, которое не должно уйти по сети.
    """

    def unexpected(request: httpx.Request) -> httpx.Response:
        """Обнаруживает попытку подключения к запрещённому получателю.

        Args:
            request: Запрос, который не должен создаваться.

        Returns:
            Управление прерывается ошибкой теста.
        """
        pytest.fail(f"Произошло обращение к закрытому адресу {request.url.host}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(unexpected)) as client:
        with pytest.raises(PermanentProcessingError, match="закрытый"):
            await WebhookService(client, 2, frozenset()).send("http://127.0.0.1/notify", payload)
