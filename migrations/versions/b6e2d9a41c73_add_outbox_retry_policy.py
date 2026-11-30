"""Add outbox retry policy.

Revision ID: b6e2d9a41c73
Revises: 8c4f1b7d2a90
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b6e2d9a41c73"
down_revision: str | Sequence[str] | None = "8c4f1b7d2a90"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "outbox",
        sa.Column(
            "attempt_count",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
        ),
    )
    op.add_column(
        "outbox",
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )
    op.add_column(
        "outbox",
        sa.Column("last_error", sa.Text(), nullable=True),
    )

    op.drop_constraint(
        "ck_outbox_status",
        "outbox",
        type_="check",
    )

    op.create_check_constraint(
        "ck_outbox_status",
        "outbox",
        "status IN ('pending', 'processing', 'sent', 'failed')",
    )
    op.create_check_constraint(
        "ck_outbox_attempt_count",
        "outbox",
        "attempt_count >= 0",
    )
    op.create_check_constraint(
        "ck_outbox_next_attempt",
        "outbox",
        "status = 'pending' OR next_attempt_at IS NULL",
    )
    op.create_check_constraint(
        "ck_outbox_failed_error",
        "outbox",
        "status <> 'failed' OR last_error IS NOT NULL",
    )

    op.create_index(
        "ix_outbox_pending_next_attempt",
        "outbox",
        ["next_attempt_at", "created_at", "id"],
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.execute("UPDATE outbox SET status = 'pending' WHERE status = 'failed'")

    op.drop_index(
        "ix_outbox_pending_next_attempt",
        table_name="outbox",
    )

    op.drop_constraint(
        "ck_outbox_failed_error",
        "outbox",
        type_="check",
    )
    op.drop_constraint(
        "ck_outbox_next_attempt",
        "outbox",
        type_="check",
    )
    op.drop_constraint(
        "ck_outbox_attempt_count",
        "outbox",
        type_="check",
    )
    op.drop_constraint(
        "ck_outbox_status",
        "outbox",
        type_="check",
    )

    op.create_check_constraint(
        "ck_outbox_status",
        "outbox",
        "status IN ('pending', 'processing', 'sent')",
    )

    op.drop_column("outbox", "last_error")
    op.drop_column("outbox", "next_attempt_at")
    op.drop_column("outbox", "attempt_count")
