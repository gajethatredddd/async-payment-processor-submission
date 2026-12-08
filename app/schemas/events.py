"""Версионированный контракт события RabbitMQ."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

MAX_ATTEMPTS = 3


class PaymentCreated(BaseModel):
    """Событие для запуска процессинга принятого платежа."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(description="Идентификатор события Outbox")
    event_type: Literal["payment.created"] = Field(description="Тип события")
    payment_id: UUID = Field(description="Идентификатор платежа")
    occurred_at: AwareDatetime = Field(description="Время создания платежа в UTC")
    schema_version: Literal[1] = Field(description="Версия контракта")
    attempt: int = Field(
        default=1, ge=1, le=MAX_ATTEMPTS, strict=True, description="Номер логической попытки"
    )
