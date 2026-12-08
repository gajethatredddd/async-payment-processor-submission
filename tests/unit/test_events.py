"""Проверяет обязательные признаки версии событий RabbitMQ."""

from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.schemas.events import PaymentCreated


@pytest.mark.parametrize("field", ["schema_version", "event_type"])
def test_requires_explicit_event_contract(field: str) -> None:
    """Отклоняет событие без явной версии или типа.

    Args:
        field: Отсутствующее поле схемы события.
    """
    event = {
        "schema_version": 1,
        "event_type": "payment.created",
        "payment_id": str(uuid4()),
        "event_id": str(uuid4()),
        "occurred_at": "2026-12-07T12:00:00Z",
    }
    del event[field]
    with pytest.raises(ValidationError, match=field):
        PaymentCreated.model_validate(event)
