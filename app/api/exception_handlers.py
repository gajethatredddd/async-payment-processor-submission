"""Преобразование ошибок приложения в безопасные HTTP-ответы."""

import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from slowapi.errors import RateLimitExceeded
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from app.core.exceptions import IdempotencyConflictError, PaymentNotFoundError
from app.schemas.errors import InvalidRequestResponse

logger = logging.getLogger(__name__)


def install_exception_handlers(app: FastAPI) -> None:
    """Регистрирует обработчики ожидаемых и внутренних ошибок.

    Args:
        app: Экземпляр FastAPI.
    """

    @app.exception_handler(PaymentNotFoundError)
    @app.exception_handler(IdempotencyConflictError)
    async def application_error(_: Request, error: Exception) -> JSONResponse:
        """Возвращает безопасное описание конфликта или отсутствующей записи.

        Args:
            _: Запрос, завершившийся прикладной ошибкой.
            error: Прикладное исключение.

        Returns:
            Ответ с кодом 404 или 409.
        """
        code = 404 if isinstance(error, PaymentNotFoundError) else 409
        return JSONResponse({"detail": str(error)}, status_code=code)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, error: RequestValidationError) -> JSONResponse:
        """Возвращает пути ошибочных полей без отражения входных данных.

        Args:
            _: Запрос с ошибкой валидации.
            error: Структурированные ошибки проверки.

        Returns:
            Ответ с кодом 422 и путями ошибочных полей.
        """
        fields = [
            [
                part.encode("utf-8", errors="replace").decode("utf-8")
                if isinstance(part, str)
                else part
                for part in item["loc"]
            ]
            for item in error.errors()
        ]
        body = InvalidRequestResponse(detail="Некорректные данные запроса", fields=fields)
        return JSONResponse(body.model_dump(mode="json"), status_code=422)

    @app.exception_handler(RateLimitExceeded)
    async def rate_limit_error(_: Request, error: RateLimitExceeded) -> JSONResponse:
        """Возвращает 429 с сообщением о превышении лимита.

        Args:
            _: Запрос, превысивший ограничение.
            error: Исключение SlowAPI.

        Returns:
            Ответ о превышении допустимой частоты запросов.
        """
        return JSONResponse({"detail": "Слишком много запросов"}, status_code=error.status_code)

    @app.middleware("http")
    async def unexpected_error(request: Request, call_next: RequestResponseEndpoint) -> Response:
        """Останавливает передачу непредвиденной ошибки серверу с доступом к исходным данным.

        Args:
            request: Обрабатываемый HTTP-запрос.
            call_next: Следующий обработчик HTTP.

        Returns:
            Обычный ответ маршрута или безопасный ответ с кодом 500.
        """
        try:
            return await call_next(request)
        except Exception as error:
            logger.error("Внутренняя ошибка API тип=%s", type(error).__name__)
            return JSONResponse({"detail": "Внутренняя ошибка сервиса"}, status_code=500)
