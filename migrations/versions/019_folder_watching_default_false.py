"""folders.watching server default: false (watching derives from tokens)

A folder is watching exactly when at least one auth token lists it in
folder_ids — the poll's reconcile_folder_watching() recomputes the flag
on every pass. Fresh rows therefore start muted (a folder without a
token never becomes watching); existing rows are left as they are.

Revision ID: 019
Revises: 018
"""
from alembic import op
import sqlalchemy as sa


revision = '019'
down_revision = '018'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column('folders', 'watching', server_default=sa.false())


def downgrade() -> None:
    op.alter_column('folders', 'watching', server_default=sa.true())
