"""Доставка уведомления на проверенный и закреплённый IP-адрес."""

import asyncio
import ipaddress
import logging
import socket

import httpx

from app.core.exceptions import PermanentProcessingError, RetryableProcessingError
from app.core.webhook_network import is_public_webhook_address
from app.schemas.webhook import PaymentWebhook

logger = logging.getLogger(__name__)
RETRYABLE_STATUS = {408, 429}


class WebhookService:
    """Отправляет результат платежа без перенаправлений и повторного разрешения DNS."""

    def __init__(
        self, client: httpx.AsyncClient, timeout: float, allowed_test_hosts: frozenset[str]
    ) -> None:
        """Получает HTTP-клиент без прокси и повторного использования соединений.

        Args:
            client: Клиент, которым управляет жизненный цикл worker.
            timeout: Общий предел времени DNS и HTTP.
            allowed_test_hosts: Внутренние имена для управляемых тестовых получателей.
        """
        self.client = client
        self.timeout = timeout
        self.allowed_test_hosts = allowed_test_hosts

    async def resolve(self, url: httpx.URL) -> str:
        """Разрешает имя один раз и проверяет весь набор ответов IPv4 и IPv6.

        Args:
            url: Адрес, сохранённый у платежа.

        Returns:
            Допустимый IP, который будет использован напрямую при подключении.

        Raises:
            PermanentProcessingError: Запрещённый хост или закрытый IP.
            OSError: Имя временно не разрешается.
        """
        host = url.raw_host.decode("ascii").rstrip(".").lower()
        if not host or host == "localhost" or host.endswith(".localhost"):
            raise PermanentProcessingError("Локальный адрес webhook запрещён")
        answers = await asyncio.get_running_loop().getaddrinfo(
            host, url.port or (443 if url.scheme == "https" else 80), type=socket.SOCK_STREAM
        )
        addresses = [ipaddress.ip_address(answer[4][0]) for answer in answers]
        if not addresses:
            raise OSError("Не найден IP-адрес webhook")
        if any(address.is_multicast for address in addresses) or (
            host not in self.allowed_test_hosts
            and any(not is_public_webhook_address(address) for address in addresses)
        ):
            raise PermanentProcessingError("Webhook разрешается в закрытый IP-адрес")
        return str(addresses[0])

    async def send(self, destination: str, payload: PaymentWebhook) -> None:
        """Отправляет POST и классифицирует ошибки по возможности повторной доставки.

        Args:
            destination: Сохранённый HTTP-адрес клиента.
            payload: Финальное состояние платежа и идентификатор уведомления.

        Raises:
            RetryableProcessingError: Сбой DNS, соединения, таймаут, HTTP 408, 429 или 5xx.
            PermanentProcessingError: Запрещённый адрес или постоянный отказ получателя.
        """
        try:
            url = httpx.URL(destination)
        except httpx.InvalidURL as error:
            raise PermanentProcessingError("Некорректный адрес webhook") from error
        if url.scheme not in {"http", "https"} or url.userinfo or url.fragment:
            raise PermanentProcessingError("Некорректный адрес webhook")
        try:
            async with asyncio.timeout(self.timeout):
                address = await self.resolve(url)
                request_headers = {
                    "Host": url.netloc.decode("ascii"),
                    "Idempotency-Key": str(payload.event_id),
                    "Content-Type": "application/json",
                    "Connection": "close",
                }
                async with self.client.stream(
                    "POST",
                    url.copy_with(host=address),
                    headers=request_headers,
                    extensions={"sni_hostname": url.raw_host.decode("ascii")},
                    content=payload.model_dump_json(),
                    follow_redirects=False,
                ) as response:
                    status = response.status_code
        except (TimeoutError, OSError, httpx.TransportError) as error:
            raise RetryableProcessingError("Временная ошибка связи при доставке webhook") from error
        if 200 <= status < 300:
            logger.info(
                "Webhook доставлен payment_id=%s event_id=%s", payload.payment_id, payload.event_id
            )
            return
        if status in RETRYABLE_STATUS or 500 <= status < 600:
            raise RetryableProcessingError(f"Получатель webhook вернул HTTP {status}")
        raise PermanentProcessingError(f"Получатель webhook вернул HTTP {status}")
