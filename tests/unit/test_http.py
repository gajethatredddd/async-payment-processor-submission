"""Проверяет HTTP-контракты без подключения к PostgreSQL."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx

from app.api.dependencies import payment_service
from app.api.request_guard import MAX_REQUEST_BYTES
from app.core.config import Settings
from app.main import create_app
from app.schemas.payment import PaymentAccepted
from app.services.payment import PaymentService


async def test_oversize_stream_is_rejected(settings: Settings) -> None:
    """Останавливает разбор JSON при превышении лимита потоком без Content-Length.

    Args:
        settings: Настройки с тестовым ключом доступа.
    """

    async def content() -> AsyncIterator[bytes]:
        """Даёт два фрагмента, которые превышают лимит только вместе.

        Yields:
            Байты входящего потока HTTP.
        """
        yield b" " * MAX_REQUEST_BYTES
        yield b" "

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(settings)), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/payments",
            content=content(),
            headers={
                "X-API-Key": "test-key",
                "Idempotency-Key": "oversize",
                "Content-Type": "application/json",
            },
        )
    assert response.status_code == 413
    assert response.json() == {"detail": "Размер запроса превышает 1 МиБ"}


async def test_openapi_matches_error_responses(settings: Settings) -> None:
    """Проверяет схемы ответов и наличие общей аутентификации в OpenAPI.

    Args:
        settings: Настройки с тестовым ключом доступа.
    """
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(settings)), base_url="http://test"
    ) as client:
        response = await client.get("/openapi.json", headers={"X-API-Key": "test-key"})
    assert response.status_code == 200
    post = response.json()["paths"]["/api/v1/payments"]["post"]
    assert post["security"] == [{"APIKeyHeader": []}]
    for code in ("401", "409", "413", "429", "500"):
        schema = post["responses"][code]["content"]["application/json"]["schema"]
        assert schema == {"$ref": "#/components/schemas/ErrorResponse"}
    schema = post["responses"]["422"]["content"]["application/json"]["schema"]
    assert schema == {"$ref": "#/components/schemas/InvalidRequestResponse"}


async def test_requires_key_before_body_parsing(settings: Settings) -> None:
    """Отклоняет неавторизованный запрос до разбора некорректного JSON.

    Args:
        settings: Настройки с тестовым ключом доступа.
    """
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app(settings)), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/v1/payments", content=b"{", headers={"Content-Type": "application/json"}
        )
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "APIKey"


async def test_payment_creation_rate_limit(settings: Settings) -> None:
    """Проверяет лимит POST до вызова сервиса и отдельный счётчик для другого IP.

    Args:
        settings: Настройки с тестовым ключом доступа.
    """
    app = create_app(settings)
    service = AsyncMock(spec=PaymentService)
    service.create.return_value = PaymentAccepted(payment_id=uuid4(), created_at=datetime.now(UTC))
    app.dependency_overrides[payment_service] = lambda: service
    body = {
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Проверка лимита",
        "webhook_url": "https://example.com/notify",
    }
    headers = {"X-API-Key": "test-key", "Idempotency-Key": "rate-limit"}
    path = "/api/v1/payments"
    transport = httpx.ASGITransport(app=app, client=("192.0.2.10", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for _ in range(30):
            response = await client.post(path, json=body, headers=headers)
            assert response.status_code == 202
        response = await client.post(path, json=body, headers=headers)
        assert response.status_code == 429
        assert response.json() == {"detail": "Слишком много запросов"}
        assert service.create.await_count == 30

    transport = httpx.ASGITransport(app=app, client=("192.0.2.11", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(path, json=body, headers=headers)
        assert response.status_code == 202
