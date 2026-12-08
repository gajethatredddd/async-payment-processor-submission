"""Аутентификация и сборка сервиса на время HTTP-запроса."""

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import HTTPException, Request, Security
from fastapi.security import APIKeyHeader

from app.core.config import Settings
from app.core.security import matches_api_key
from app.repositories.outbox import OutboxRepository
from app.repositories.payment import PaymentRepository
from app.services.payment import PaymentService

API_KEY_ERROR = "Отсутствует или неверен ключ доступа"
API_KEY_HEADER = "X-API-Key"
API_KEY_RESPONSE_HEADERS = {"WWW-Authenticate": "APIKey"}
api_key_header = APIKeyHeader(
    name=API_KEY_HEADER, description="Статический ключ доступа к API", auto_error=False
)


async def require_api_key(
    request: Request, key: Annotated[str | None, Security(api_key_header)]
) -> None:
    """Проверяет ключ до выполнения прикладной операции.

    Args:
        request: Запрос, связанный с работающим экземпляром API.
        key: Значение заголовка авторизации.

    Raises:
        HTTPException: Ключ отсутствует или неверен.
    """
    if getattr(request.state, "api_key_verified", False):
        return
    settings: Settings = request.app.state.settings
    if not matches_api_key(key, settings.api_key.get_secret_value()):
        raise HTTPException(
            status_code=401,
            detail=API_KEY_ERROR,
            headers=API_KEY_RESPONSE_HEADERS,
        )


async def payment_service(request: Request) -> AsyncIterator[PaymentService]:
    """Выделяет отдельную сессию и закрывает её по завершении запроса.

    Args:
        request: Запрос, в состоянии приложения которого хранится фабрика сессий.

    Yields:
        Сервис с общей сессией для репозиториев платежа и события.
    """
    async with request.app.state.sessions() as session:
        yield PaymentService(session, PaymentRepository(session), OutboxRepository(session))
