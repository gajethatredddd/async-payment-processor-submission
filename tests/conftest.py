"""Настройки независимых модульных и интеграционных проверок."""

import os

import pytest

from app.core.config import Settings


@pytest.fixture
def settings() -> Settings:
    """Создаёт настройки с отдельным адресом для интеграционных тестов.

    Returns:
        Настройки API и consumer для тестового процесса.
    """
    return Settings(
        database_url=os.getenv(
            "TEST_DATABASE_URL", "postgresql+asyncpg://payments:payments@127.0.0.1:5432/payments"
        ),
        rabbitmq_url=os.getenv("TEST_RABBITMQ_URL", "amqp://payments:payments@127.0.0.1:5672/"),
        api_key="test-key",
    )
