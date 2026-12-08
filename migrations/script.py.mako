"""${message}."""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa
${imports if imports else ""}

revision: str = ${repr(up_revision)}
down_revision: str | Sequence[str] | None = ${repr(down_revision)}
branch_labels: str | Sequence[str] | None = ${repr(branch_labels)}
depends_on: str | Sequence[str] | None = ${repr(depends_on)}


def upgrade() -> None:
    """Применяет изменения схемы в транзакции Alembic."""
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    """Откатывает изменения схемы в транзакции Alembic."""
    ${downgrades if downgrades else "pass"}
