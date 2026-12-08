"""Настройки API и обработчика сообщений."""

from typing import Annotated, Self

from pydantic import AmqpDsn, Field, PostgresDsn, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Параметры процессов, загружаемые из окружения и файла .env."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore", hide_input_in_errors=True
    )

    database_url: PostgresDsn = Field(description="Строка подключения к PostgreSQL через asyncpg")
    rabbitmq_url: AmqpDsn = Field(description="Строка подключения к RabbitMQ")
    api_key: SecretStr = Field(min_length=1, description="Ключ доступа к HTTP API")
    log_level: Annotated[str, Field(pattern="^(DEBUG|INFO|WARNING|ERROR|CRITICAL)$")] = "INFO"
    outbox_batch_size: Annotated[int, Field(ge=1, le=100)] = 10
    outbox_poll_interval: Annotated[float, Field(gt=0, le=60)] = 0.5
    webhook_timeout: Annotated[float, Field(gt=0, le=60)] = 5
    retry_base_delay: Annotated[int, Field(ge=1, le=60)] = 1
    broker_prefetch_count: Annotated[int, Field(ge=1, le=100)] = 10
    processing_lease_seconds: Annotated[int, Field(ge=15, le=300)] = 30
    webhook_allowed_test_hosts: frozenset[str] = Field(
        default_factory=frozenset,
        description="Явно разрешённые внутренние имена хостов для интеграционных тестов",
    )

    @model_validator(mode="after")
    def validate_dependencies(self) -> Self:
        """Проверяет драйвер PostgreSQL и запас срока владения относительно сетевых вызовов.

        Returns:
            Проверенные настройки.

        Raises:
            ValueError: Драйвер не поддерживает асинхронное подключение или срок слишком мал.
        """
        if self.database_url.scheme != "postgresql+asyncpg":
            raise ValueError("Для PostgreSQL требуется драйвер asyncpg")
        if self.processing_lease_seconds <= self.webhook_timeout + 10:
            raise ValueError(
                "Срок владения обработкой должен превышать таймаут webhook на 10 секунд"
            )
        return self
