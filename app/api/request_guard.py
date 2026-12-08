"""Проверка ключа и объёма запроса до разбора тела FastAPI."""

from starlette.datastructures import Headers
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.dependencies import API_KEY_ERROR, API_KEY_HEADER, API_KEY_RESPONSE_HEADERS
from app.core.security import matches_api_key

MAX_REQUEST_BYTES = 1024 * 1024


class RequestGuard:
    """Проверяет ключ до декодирования и ограничивает объём независимо от заголовков размера."""

    def __init__(self, app: ASGIApp, api_key: str) -> None:
        """Оборачивает приложение до того, как маршрут прочитает входящий поток.

        Args:
            app: Следующий обработчик ASGI.
            api_key: Настроенный статический ключ.
        """
        self.app = app
        self.api_key = api_key

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Проверяет размер каждого HTTP-фрагмента без копирования тела.

        Args:
            scope: Описание запроса ASGI.
            receive: Источник входящих фрагментов.
            send: Отправка ответа.
        """
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        provided = Headers(scope=scope).get(API_KEY_HEADER)
        if not matches_api_key(provided, self.api_key):
            response = JSONResponse(
                {"detail": API_KEY_ERROR}, 401, headers=API_KEY_RESPONSE_HEADERS
            )
            await response(scope, receive, send)
            return
        scope.setdefault("state", {})["api_key_verified"] = True
        size = 0

        async def limited_receive() -> Message:
            """Передаёт фрагмент до достижения ограничения на весь HTTP-запрос.

            Returns:
                Входящее сообщение ASGI.

            Raises:
                HTTPException: Размер тела превышает допустимый.
            """
            nonlocal size
            message = await receive()
            if message["type"] == "http.request":
                size += len(message.get("body", b""))
                if size > MAX_REQUEST_BYTES:
                    raise HTTPException(413, "Размер запроса превышает 1 МиБ")
            return message

        await self.app(scope, limited_receive, send)
