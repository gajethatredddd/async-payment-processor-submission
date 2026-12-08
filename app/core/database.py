"""Создание пула PostgreSQL и фабрики асинхронных сессий."""

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings


def create_database(settings: Settings) -> tuple[AsyncEngine, async_sessionmaker[AsyncSession]]:
    """Создаёт отдельную фабрику сессий для процесса API или consumer.

    Args:
        settings: Проверенные настройки подключения.

    Returns:
        Движок для управления пулом и фабрика независимых сессий.
    """
    engine = create_async_engine(
        str(settings.database_url), pool_pre_ping=True, hide_parameters=True
    )
    return engine, async_sessionmaker(engine, expire_on_commit=False)
