"""Граничные значения публичного контракта платежей."""

import pytest
from pydantic import ValidationError

from app.core.security import matches_api_key
from app.schemas.payment import PaymentCreate

BASE = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Оплата заказа",
    "webhook_url": "https://example.com",
}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("amount", "0"),
        ("amount", "-200.00"),
        ("amount", "1.001"),
        ("amount", "10000000000000000.00"),
        ("amount", "NaN"),
        ("amount", 1000000000000000.11),
        ("currency", "GBP"),
        ("description", ""),
        ("webhook_url", "http://localhost/"),
        ("webhook_url", "http://127.0.0.1/"),
        ("webhook_url", "http://[fec0::1]/"),
        ("webhook_url", "https://secret@example.com/"),
    ],
)
def test_rejects_invalid_fields(field: str, value: str | float) -> None:
    """Отклоняет недопустимые суммы, валюты и адреса.

    Args:
        field: Имя изменяемого поля.
        value: Недопустимое значение поля.
    """
    with pytest.raises(ValidationError):
        PaymentCreate.model_validate({**BASE, field: value})


def test_normalized_request_hash() -> None:
    """Считает эквивалентные формы суммы, URL и JSON одним запросом."""
    first = PaymentCreate.model_validate({**BASE, "metadata": {"x": 1, "y": {"a": 1, "b": 2}}})
    second = PaymentCreate.model_validate(
        {
            **BASE,
            "amount": "1500.0",
            "webhook_url": "https://EXAMPLE.COM:443/",
            "metadata": {"y": {"b": 2, "a": 1}, "x": 1},
        }
    )
    assert first.request_hash() == second.request_hash()
    assert first.request_hash() != first.model_copy(update={"description": "Другое"}).request_hash()


@pytest.mark.parametrize(
    ("candidate", "expected"), [(None, False), ("wrong", False), ("key", True)]
)
def test_api_key(candidate: str | None, expected: bool) -> None:
    """Допускает к API только держателя действующего ключа.

    Args:
        candidate: Предъявленный ключ.
        expected: Ожидаемый результат сравнения.
    """
    assert matches_api_key(candidate, "key") is expected
