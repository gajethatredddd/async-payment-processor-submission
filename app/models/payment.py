"""Схема хранения платежей, результатов и временного владения."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Enum,
    Numeric,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    false,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import Currency, PaymentStatus
from app.models.base import Base


class Payment(Base):
    """Платёж с уникальным ключом запроса и состоянием доставки уведомления."""

    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_payments_idempotency_key"),
        CheckConstraint("amount > 0", name="ck_payments_positive_amount"),
        CheckConstraint("amount <> 'NaN'::numeric", name="ck_payments_finite_amount"),
        CheckConstraint(
            "(processing_failure_attempt IS NULL AND processing_failure_reason IS NULL "
            "AND NOT processing_failure_terminal) OR (processing_failure_attempt IS NOT NULL "
            "AND processing_failure_attempt BETWEEN 1 AND 3 "
            "AND processing_failure_reason IS NOT NULL)",
            name="ck_payments_processing_failure",
        ),
        CheckConstraint(
            "(status = 'pending') = (processed_at IS NULL)", name="ck_payments_processed"
        ),
        CheckConstraint(
            "(processing_token IS NULL) = (processing_lease_until IS NULL)",
            name="ck_payments_processing_lease",
        ),
        CheckConstraint(
            "webhook_delivered_at IS NULL OR processed_at IS NOT NULL",
            name="ck_payments_webhook_processed",
        ),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    currency: Mapped[Currency] = mapped_column(
        Enum(Currency, native_enum=False, create_constraint=True, name="ck_payments_currency")
    )
    description: Mapped[str] = mapped_column(String(500))
    payment_metadata: Mapped[dict[str, object]] = mapped_column("metadata", JSONB)
    status: Mapped[PaymentStatus] = mapped_column(
        Enum(
            PaymentStatus,
            native_enum=False,
            create_constraint=True,
            name="ck_payments_status",
            values_callable=lambda statuses: [status.value for status in statuses],
        ),
        default=PaymentStatus.PENDING,
    )
    idempotency_key: Mapped[str] = mapped_column(String(128))
    request_hash: Mapped[str] = mapped_column(String(64))
    webhook_url: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    webhook_delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    processing_token: Mapped[UUID | None]
    processing_lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    processing_failure_attempt: Mapped[int | None] = mapped_column(SmallInteger)
    processing_failure_reason: Mapped[str | None] = mapped_column(String(255))
    processing_failure_terminal: Mapped[bool] = mapped_column(server_default=false())
