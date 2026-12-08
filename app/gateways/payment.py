"""Контракт платёжного шлюза и его эмулятор."""

import asyncio
from random import random, uniform
from typing import Literal, Protocol
from uuid import UUID

from app.core.enums import PaymentStatus

type GatewayResult = Literal[PaymentStatus.SUCCEEDED, PaymentStatus.FAILED]
GATEWAY_TIMEOUT = 8
MIN_DELAY = 2
MAX_DELAY = 5
SUCCESS_PROBABILITY = 0.9


class PaymentGateway(Protocol):
    """Платёжный провайдер, принимающий устойчивый идентификатор операции."""

    async def charge(self, payment_id: UUID) -> GatewayResult:
        """Возвращает успех или обычный отказ по идентификатору операции.

        Args:
            payment_id: Ключ операции для провайдера.

        Returns:
            Финальный результат списания.
        """


class SimulatedPaymentGateway:
    """Имитирует шлюз с задержкой 2–5 секунд и 10% обычных отказов."""

    async def charge(self, payment_id: UUID) -> GatewayResult:
        """Имитирует результат операции без внешних денежных эффектов.

        Args:
            payment_id: Идентификатор операции, предусмотренный контрактом шлюза.

        Returns:
            Успех в 90% вызовов, иначе обычный отказ.
        """
        await asyncio.sleep(uniform(MIN_DELAY, MAX_DELAY))
        return PaymentStatus.SUCCEEDED if random() < SUCCESS_PROBABILITY else PaymentStatus.FAILED
