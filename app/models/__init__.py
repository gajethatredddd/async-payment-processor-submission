"""Модели PostgreSQL, подключаемые к метаданным Alembic."""

from app.models.outbox import OutboxEvent
from app.models.payment import Payment

__all__ = ["OutboxEvent", "Payment"]
