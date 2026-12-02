"""Add folders (folder watch policy)

Which folder_id/title the live overview currently shows. `watching` is
the acceptance policy — new folders default to watched (TRUE), the
background refresh never flips it. `last_seen_at` marks staleness for
folders removed on the Telegram side: rows are kept, never deleted.

Revision ID: 018
Revises: 017
"""
from alembic import op
import sqlalchemy as sa


revision = '018'
down_revision = '017'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'folders',
        sa.Column('folder_id', sa.Integer(), nullable=False),
        sa.Column('title', sa.String(255), nullable=False),
        sa.Column('watching', sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column('last_seen_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.PrimaryKeyConstraint('folder_id'),
    )


def downgrade() -> None:
    op.drop_table('folders')
