"""Removal semantics: a chat leaves a watching folder.

Binding ruling: refresh_folders() rewrites chats.in_folders from the live
overview, so a chat that left the folder drops it from in_folders on the
next pass — and a token scoped to that folder stops resolving the chat
(frozen contract in src/mcp/auth.py reads in_folders, not the RPC).
Nothing else moves: chats.watching stays on and stored messages are
never deleted (the owner cleans up from the UI if desired). This file
pins the joint behavior across refresh + resolve in one flow.
"""

from sqlalchemy import select

import src.telegram.folders as folders_module
from src.db import AuthTokenRepository, Chat, Message, get_session_factory
from src.mcp.auth import resolve_allowed_ids
from src.telegram.folders import refresh_folders


async def _seed_watched_chat_with_message(chat_id: int, in_folders: list) -> int:
    """A watched chat that is a member of the given folders, holding one
    stored message (to prove removal never touches data)."""
    async with get_session_factory()() as session:
        chat = Chat(chat_id=chat_id, title="t", watching=True, in_folders=in_folders)
        session.add(chat)
        await session.flush()
        session.add(
            Message(chat_id=chat_id, message_id=1, text="kept", date=None, raw_json={"message_id": 1})
        )
        await session.commit()
        return chat.id


async def _read_chat(chat_id: int) -> Chat:
    async with get_session_factory()() as session:
        return (await session.execute(select(Chat).where(Chat.chat_id == chat_id))).scalar_one()


async def _message_count(chat_id: int) -> int:
    async with get_session_factory()() as session:
        return len((await session.execute(select(Message).where(Message.chat_id == chat_id))).all())


async def test_token_resolve_drops_chat_removed_from_watched_folder(db, monkeypatch):
    chat_id = -1001686844692
    internal_id = await _seed_watched_chat_with_message(chat_id, in_folders=[4])
    async with get_session_factory()() as session:
        token = await AuthTokenRepository(session).create(
            comment="t", folder_ids=[4], chat_ids=[],
        )

    # до: the token resolves the chat through the folder scope
    assert await resolve_allowed_ids(token) == {internal_id}

    # the chat left folder 4: the live overview no longer lists it
    async def fake_fetch():
        return [{"folder_id": 4, "title": "Политота", "chat_ids": []}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)
    await refresh_folders()

    chat = await _read_chat(chat_id)
    assert chat.in_folders == [], "the next refresh must drop the folder from in_folders"

    # the token no longer resolves the chat on its next resolve
    assert await resolve_allowed_ids(token) == set(), "folder-scoped access must be revoked"

    # nothing else was touched: watching stays, data stays
    assert chat.watching is True, "leaving a folder must not flip watching off"
    assert await _message_count(chat_id) == 1, "removal must never delete stored messages"
