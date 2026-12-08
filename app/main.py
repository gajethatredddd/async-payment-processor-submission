"""Фабрика приложения FastAPI и жизненный цикл пула соединений."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.responses import JSONResponse

from app.api.dependencies import require_api_key
from app.api.exception_handlers import install_exception_handlers
from app.api.request_guard import RequestGuard
from app.api.v1.router import router
from app.core.config import Settings
from app.core.database import create_database
from app.core.logging import configure_logging

logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Собирает API с защищённой схемой OpenAPI.

    Args:
        settings: Явные настройки теста или None для чтения окружения.

    Returns:
        Приложение, создающее пул PostgreSQL в своём жизненном цикле.
    """
    configured = settings if settings is not None else Settings()  # type: ignore[call-arg]

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        """Открывает фабрику сессий и освобождает соединения при остановке.

        Args:
            app: Экземпляр API.

        Yields:
            Управление серверу после инициализации.
        """
        configure_logging(configured.log_level)
        engine, app.state.sessions = create_database(configured)
        logger.info("HTTP API запущен")
        try:
            yield
        finally:
            await engine.dispose()
            logger.info("HTTP API остановлен")

    app = FastAPI(
        title="Асинхронный процессинг платежей",
        version="0.1.0",
        lifespan=lifespan,
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        redirect_slashes=False,
    )
    app.state.settings = configured
    app.include_router(router)
    app.add_middleware(RequestGuard, api_key=configured.api_key.get_secret_value())
    install_exception_handlers(app)

    @app.get("/openapi.json", include_in_schema=False, dependencies=[Depends(require_api_key)])
    async def openapi() -> JSONResponse:
        """Возвращает схему OpenAPI авторизованному клиенту.

        Returns:
            Схема HTTP-маршрутов и полей.
        """
        return JSONResponse(app.openapi())

    return app
