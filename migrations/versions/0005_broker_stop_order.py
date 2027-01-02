"""stop-loss order kept at the broker for each live position

Revision ID: 0005
Revises: 0004
Create Date: 2027-01-02
"""

import sqlalchemy as sa
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for table in ("positions", "positions_archive"):
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.add_column(sa.Column("stop_order_id", sa.String(length=40), nullable=True))


def downgrade() -> None:
    for table in ("positions_archive", "positions"):
        with op.batch_alter_table(table, schema=None) as batch_op:
            batch_op.drop_column("stop_order_id")
