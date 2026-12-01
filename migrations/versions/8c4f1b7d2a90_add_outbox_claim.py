"""Add concurrent outbox claim.

Revision ID: 8c4f1b7d2a90
Revises: 2fe68841688b
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "8c4f1b7d2a90"
down_revision: str | Sequence[str] | None = "2fe68841688b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "outbox",
        sa.Column("claim_token", sa.Uuid(), nullable=True),
    )
    op.add_column(
        "outbox",
        sa.Column(
            "locked_until",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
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

    op.create_check_constraint(
        "ck_outbox_claim",
        "outbox",
        "(status = 'processing' AND claim_token IS NOT NULL "
        "AND locked_until IS NOT NULL) OR "
        "(status <> 'processing' AND claim_token IS NULL "
        "AND locked_until IS NULL)",
    )

    op.create_index(
        "ix_outbox_processing_locked_until",
        "outbox",
        ["locked_until"],
        postgresql_where=sa.text("status = 'processing'"),
    )


def downgrade() -> None:
    op.execute(
        "UPDATE outbox SET status = 'pending', "
        "claim_token = NULL, locked_until = NULL "
        "WHERE status = 'processing'"
    )

    op.drop_index(
        "ix_outbox_processing_locked_until",
        table_name="outbox",
    )

    op.drop_constraint(
        "ck_outbox_claim",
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
        "status IN ('pending', 'sent')",
    )

    op.drop_column("outbox", "locked_until")
    op.drop_column("outbox", "claim_token")
