"""Публичное сообщение о финальном состоянии платежа."""

from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

from app.core.enums import Currency, PaymentStatus


class PaymentWebhook(BaseModel):
    """Полезная нагрузка webhook со стабильным идентификатором уведомления."""

    event_id: UUID = Field(description="Идентификатор уведомления для дедупликации")
    event: Literal["payment.processed"] = "payment.processed"
    payment_id: UUID = Field(description="Идентификатор платежа")
    status: Literal[PaymentStatus.SUCCEEDED, PaymentStatus.FAILED] = Field(
        description="Финальный статус платежа"
    )
    amount: Decimal = Field(description="Сумма платежа")
    currency: Currency = Field(description="Валюта платежа")
    metadata: dict[str, object] = Field(description="Данные клиента")
    processed_at: datetime = Field(description="Дата завершения обработки в UTC")
