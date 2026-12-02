"""Consolidate (chat_id, message_id) indexes into one unique INCLUDE index

Three indexes served the same key:
- messages_chat_id_message_id_key   UNIQUE (constraint, legacy auto-name)
- idx_messages_chat_id_message_id   plain duplicate
- idx_messages_not_deleted          partial WHERE NOT is_deleted

One unique index with INCLUDE (is_deleted) covers all three roles:
uniqueness for history-load dedup, point lookups, and the "not deleted"
filter via an index-only scan. Saves ~100 MB and two index writes per
INSERT/UPDATE.

Revision ID: 017
Revises: 016
"""
from alembic import op

revision = '017'
down_revision = '016'
branch_labels = None
depends_on = None

# CONCURRENTLY cannot run inside a transaction; every statement goes
# through an autocommit block. Idempotent: a crash between CREATE and the
# DROPs leaves both indexes in place (temporary overlay), and the next
# startup finishes the migration via IF [NOT] EXISTS.
_UPGRADE_STEPS = [
    """
    CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uidx_messages_chat_id_message_id
        ON messages (chat_id, message_id) INCLUDE (is_deleted)
    """,
    "ALTER TABLE messages DROP CONSTRAINT messages_chat_id_message_id_key",
    "DROP INDEX CONCURRENTLY IF EXISTS idx_messages_not_deleted",
    "DROP INDEX CONCURRENTLY IF EXISTS idx_messages_chat_id_message_id",
]

_DOWNGRADE_STEPS = [
    "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS messages_chat_id_message_id_key ON messages (chat_id, message_id)",
    "ALTER TABLE messages ADD CONSTRAINT messages_chat_id_message_id_key UNIQUE USING INDEX messages_chat_id_message_id_key",
    "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_messages_chat_id_message_id ON messages (chat_id, message_id)",
    "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_messages_not_deleted ON messages (chat_id, message_id) WHERE NOT is_deleted",
    "DROP INDEX CONCURRENTLY IF EXISTS uidx_messages_chat_id_message_id",
]


def _run(steps) -> None:
    with op.get_context().autocommit_block():
        for statement in steps:
            op.execute(statement)


def upgrade() -> None:
    _run(_UPGRADE_STEPS)


def downgrade() -> None:
    _run(_DOWNGRADE_STEPS)
