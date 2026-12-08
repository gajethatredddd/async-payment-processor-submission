"""Общие метаданные ORM-моделей."""

from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Реестр таблиц, управляемых миграциями Alembic."""
