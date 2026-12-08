"""Входной запрос и публичные представления платежа."""

import hashlib
import json
from datetime import datetime
from decimal import Decimal
from ipaddress import ip_address
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, JsonValue, field_validator

from app.core.enums import Currency, PaymentStatus
from app.core.webhook_network import is_public_webhook_address


def ensure_postgres_text(value: str) -> None:
    """Проверяет совместимость текста с PostgreSQL UTF-8 и JSONB.

    Args:
        value: Строка или ключ вложенного объекта.

    Raises:
        ValueError: Строка содержит нулевой символ либо некорректный Unicode.
    """
    if "\x00" in value:
        raise ValueError("Нулевой символ в тексте запрещён")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError("Некорректный символ Unicode") from error


class PaymentCreate(BaseModel):
    """Нормализованный запрос на создание платежа."""

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    amount: Annotated[
        Decimal, Field(gt=0, max_digits=18, decimal_places=2, description="Сумма платежа")
    ]
    currency: Currency = Field(description="Валюта платежа")
    description: Annotated[
        str, Field(min_length=1, max_length=500, description="Назначение платежа")
    ]
    metadata: dict[str, JsonValue] = Field(default_factory=dict, description="Данные клиента")
    webhook_url: HttpUrl = Field(description="HTTP-адрес для уведомления о результате")

    @field_validator("amount", mode="before", json_schema_input_type=str | int)
    @classmethod
    def require_exact_amount(cls, value: object) -> object:
        """Принимает сумму без неточного разбора дробного числа JSON.

        Args:
            value: Исходное значение денежного поля.

        Returns:
            Строка, целое число либо точный Decimal при внутреннем вызове.

        Raises:
            ValueError: Дробная сумма передана числом вместо строки.
        """
        if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
            raise ValueError("Передайте дробную сумму строкой с десятичной точкой")
        return value

    @field_validator("amount")
    @classmethod
    def normalize_amount(cls, value: Decimal) -> Decimal:
        """Приводит уже проверенную сумму к двум знакам после запятой.

        Args:
            value: Сумма без лишней дробной точности.

        Returns:
            Сумма с двумя десятичными знаками.
        """
        return value.quantize(Decimal("0.01"))

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        """Проверяет текст платежа перед передачей драйверу PostgreSQL.

        Args:
            value: Назначение платежа.

        Returns:
            Исходный текст после проверки.
        """
        ensure_postgres_text(value)
        return value

    @field_validator("metadata")
    @classmethod
    def validate_metadata(cls, value: dict[str, JsonValue]) -> dict[str, JsonValue]:
        """Проверяет строки и ключи метаданных на любом уровне вложенности.

        Args:
            value: Объект клиента, который будет записан в JSONB.

        Returns:
            Исходные метаданные после проверки.
        """
        pending: list[JsonValue] = [value]
        while pending:
            item = pending.pop()
            if isinstance(item, dict):
                pending.extend(item)
                pending.extend(item.values())
            elif isinstance(item, list):
                pending.extend(item)
            elif isinstance(item, str):
                ensure_postgres_text(item)
        return value

    @field_validator("webhook_url")
    @classmethod
    def validate_webhook_url(cls, url: HttpUrl) -> HttpUrl:
        """Отклоняет локальные имена, закрытые IP и неоднозначные части URL.

        Args:
            url: Нормализованный HTTP-адрес.

        Returns:
            Адрес без учётных данных и фрагмента.

        Raises:
            ValueError: Адрес указывает на закрытый IP или содержит запрещённые части.
        """
        host = (url.host or "").strip("[]").rstrip(".").lower()
        if url.username is not None or url.password is not None or url.fragment is not None:
            raise ValueError("Адрес webhook не должен содержать учётные данные или фрагмент")
        if host == "localhost" or host.endswith(".localhost"):
            raise ValueError("Локальный адрес webhook запрещён")
        try:
            address = ip_address(host)
        except ValueError:
            return url
        if not is_public_webhook_address(address):
            raise ValueError("Адрес webhook должен быть общедоступным")
        return url

    def request_hash(self) -> str:
        """Вычисляет SHA-256 нормализованного запроса для проверки идемпотентности.

        Returns:
            Отпечаток с каноническим представлением объекта JSON.
        """
        body = json.dumps(
            self.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        return hashlib.sha256(body.encode("ascii")).hexdigest()


class PaymentAccepted(BaseModel):
    """Первоначальная квитанция о принятии платежа."""

    payment_id: UUID = Field(description="Идентификатор платежа")
    status: PaymentStatus = Field(default=PaymentStatus.PENDING, description="Статус при приёме")
    created_at: datetime = Field(description="Дата принятия запроса в UTC")


class PaymentDetails(BaseModel):
    """Доступное клиенту состояние платежа."""

    model_config = ConfigDict(from_attributes=True, validate_by_name=True)

    payment_id: Annotated[UUID, Field(validation_alias="id", description="Идентификатор платежа")]
    amount: Decimal = Field(description="Сумма платежа")
    currency: Currency = Field(description="Валюта платежа")
    description: str = Field(description="Назначение платежа")
    metadata: dict[str, JsonValue] = Field(
        validation_alias="payment_metadata", description="Данные клиента"
    )
    status: PaymentStatus = Field(description="Текущий статус платежа")
    webhook_url: HttpUrl = Field(description="Адрес доставки результата")
    created_at: datetime = Field(description="Дата создания платежа в UTC")
    processed_at: datetime | None = Field(description="Дата завершения обработки в UTC")
