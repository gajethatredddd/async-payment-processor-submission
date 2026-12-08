"""Допустимые валюты и состояния платежей."""

from enum import StrEnum


class Currency(StrEnum):
    """Валюты, в которых сервис принимает платежи."""

    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    """Состояния платежа до и после обращения к шлюзу."""

    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
