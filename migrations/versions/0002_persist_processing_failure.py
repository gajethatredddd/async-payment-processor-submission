"""Устойчивое состояние неудачных попыток и конечность суммы платежа."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Добавляет состояние повторов без изменения существующих платежей."""
    op.add_column("payments", sa.Column("processing_failure_attempt", sa.SmallInteger()))
    op.add_column("payments", sa.Column("processing_failure_reason", sa.String(255)))
    op.add_column(
        "payments",
        sa.Column(
            "processing_failure_terminal", sa.Boolean(), server_default=sa.false(), nullable=False
        ),
    )
    op.create_check_constraint(
        "ck_payments_processing_failure",
        "payments",
        "(processing_failure_attempt IS NULL AND processing_failure_reason IS NULL "
        "AND NOT processing_failure_terminal) OR (processing_failure_attempt IS NOT NULL "
        "AND processing_failure_attempt BETWEEN 1 AND 3 AND processing_failure_reason IS NOT NULL)",
    )
    op.create_check_constraint("ck_payments_finite_amount", "payments", "amount <> 'NaN'::numeric")


def downgrade() -> None:
    """Удаляет состояние повторов и дополнительную проверку денежного поля."""
    op.drop_constraint("ck_payments_finite_amount", "payments", type_="check")
    op.drop_constraint("ck_payments_processing_failure", "payments", type_="check")
    op.drop_column("payments", "processing_failure_terminal")
    op.drop_column("payments", "processing_failure_reason")
    op.drop_column("payments", "processing_failure_attempt")
