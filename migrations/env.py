"""Подключает модели платежей к онлайн- и офлайн-миграциям Alembic."""

import asyncio

from alembic import context
from sqlalchemy.engine import Connection

from app.core.config import Settings
from app.core.database import create_database
from app.models.base import Base


def run_migrations(connection: Connection) -> None:
    """Применяет миграции в транзакции Alembic на открытом соединении.

    Args:
        connection: Синхронное представление асинхронного соединения.
    """
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online(settings: Settings) -> None:
    """Открывает соединение с PostgreSQL и закрывает пул даже при ошибке.

    Args:
        settings: Параметры подключения.
    """
    engine, _ = create_database(settings)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_migrations)
    finally:
        await engine.dispose()


settings = Settings()  # type: ignore[call-arg]
if context.is_offline_mode():
    context.configure(
        url=str(settings.database_url), target_metadata=Base.metadata, literal_binds=True
    )
    with context.begin_transaction():
        context.run_migrations()
else:
    asyncio.run(run_migrations_online(settings))
