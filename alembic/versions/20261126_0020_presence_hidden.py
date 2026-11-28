"""presence_hidden: hide my online dot / last seen / typing from one specific friend

Revision ID: 0020_presence_hidden
Revises: 0019_moment_shares
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0020_presence_hidden"
down_revision: Union[str, None] = "0019_moment_shares"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "presence_hidden",
        sa.Column("user_uid", sa.String(128), primary_key=True),
        sa.Column("viewer_uid", sa.String(128), primary_key=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    # "Who hides from me?" is asked on every snapshot build.
    op.create_index("ix_presence_hidden_viewer", "presence_hidden", ["viewer_uid"])


def downgrade() -> None:
    op.drop_index("ix_presence_hidden_viewer", table_name="presence_hidden")
    op.drop_table("presence_hidden")
