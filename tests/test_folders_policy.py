"""folders table: folder policy persisted from the live overview.

refresh_folders() writes which folder_id/title are visible right now
into the folders policy table and never touches watching: the flag is
DERIVED from the auth tokens — reconcile_folder_watching() recomputes it
on every folder poll (watching ⇔ some token lists the folder in
folder_ids), and new rows start muted (server default, migration 019).
Chat membership keeps living in chats.in_folders — no chat ids land in
this table.
"""

import uuid
from datetime import datetime, timedelta, timezone

import src.telegram.folders as folders_module
from sqlalchemy import select, text

from src.db import AuthToken, Chat, Folder, get_session_factory
from src.telegram.folders import is_chat_watched, reconcile_folder_watching, refresh_folders


async def _read_folder(folder_id: int) -> Folder:
    async with get_session_factory()() as session:
        folder = (
            await session.execute(select(Folder).where(Folder.folder_id == folder_id))
        ).scalar_one()
    return folder


async def _seed_folder(folder_id: int, watching: bool) -> None:
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=folder_id, title=f"Папка {folder_id}", watching=watching))
        await session.commit()


async def _seed_token(folder_ids: list[int]) -> AuthToken:
    async with get_session_factory()() as session:
        token = AuthToken(token=str(uuid.uuid4()), comment="scope", folder_ids=folder_ids)
        session.add(token)
        await session.commit()
        await session.refresh(token)
        return token


async def test_refresh_writes_folder_policy_from_overview(db, monkeypatch):
    async def fake_fetch():
        return [{"folder_id": 4, "title": "Политота", "chat_ids": [-1001686844692]}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    await refresh_folders()

    folder = await _read_folder(4)
    assert folder.title == "Политота"
    assert folder.watching is False  # new rows start muted; watching is token-derived
    assert folder.last_seen_at is not None  # stamped by the write


async def test_refresh_never_resets_watching_policy(db, monkeypatch):
    """watching is policy, not live state: the refresh updates what it
    observes (title, last_seen_at) but keeps the stored flag."""
    yesterday = datetime.now(timezone.utc) - timedelta(hours=24)
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=4, title="Old title", watching=False, last_seen_at=yesterday))
        await session.commit()

    async def fake_fetch():
        return [{"folder_id": 4, "title": "Политота", "chat_ids": []}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    await refresh_folders()

    folder = await _read_folder(4)
    assert folder.watching is False  # owner's override survived
    assert folder.title == "Политота"  # observed title follows the overview
    assert folder.last_seen_at > yesterday  # seen again now


def test_is_chat_watched_folder_flag():
    """is_chat_watched: one point of truth for "should this chat be
    ingested" — folder membership gated by the folder's watching flag,
    with the manual override (chats.watching) always winning."""
    watching_folder = {"folder_id": 4, "watching": True, "chat_ids": [-1001686844692]}
    muted_folder = {"folder_id": 5, "watching": False, "chat_ids": [-1001686844692]}

    # folder watching=True and the chat is a member → watched
    assert is_chat_watched(-1001686844692, manual_flag=False, folders=[watching_folder]) is True
    # folder watching=False: membership there never watches the chat
    assert is_chat_watched(-1001686844692, manual_flag=False, folders=[muted_folder]) is False
    # membership is per chat: another chat id is not in the watching folder
    assert is_chat_watched(-1009999999999, manual_flag=False, folders=[watching_folder]) is False
    # one watching membership among several folders is enough
    assert (
        is_chat_watched(-1001686844692, manual_flag=False, folders=[muted_folder, watching_folder])
        is True
    )
    # manual override True wins regardless of folders (even muted ones)
    assert is_chat_watched(-1001686844692, manual_flag=True, folders=[muted_folder]) is True
    assert is_chat_watched(-1001686844692, manual_flag=True, folders=[]) is True
    # manual False and no watching membership → not watched
    assert is_chat_watched(-1001686844692, manual_flag=False, folders=[]) is False
    assert is_chat_watched(-1001686844692, manual_flag=False, folders=None) is False


async def test_reconcile_folder_without_tokens_is_muted(db):
    """Reconcile semantics (binding): watching ⇔ some token lists the
    folder in folder_ids. A folder with no token anywhere in auth_tokens
    ends up muted — including one created by hand with watching=True."""
    await _seed_folder(4, watching=True)  # e.g. a legacy row from the True default
    await _seed_folder(5, watching=False)

    await reconcile_folder_watching()

    assert (await _read_folder(4)).watching is False, "no token -> folder must go muted"
    assert (await _read_folder(5)).watching is False


async def test_reconcile_folder_with_token_is_watched(db):
    """Any single token referencing a folder makes it watching: the flag
    is the union of all tokens' folder_ids."""
    await _seed_folder(4, watching=False)
    await _seed_folder(5, watching=False)
    await _seed_folder(6, watching=False)
    await _seed_folder(7, watching=False)
    await _seed_token(folder_ids=[4])
    await _seed_token(folder_ids=[5, 6])

    await reconcile_folder_watching()

    assert (await _read_folder(4)).watching is True
    assert (await _read_folder(5)).watching is True
    assert (await _read_folder(6)).watching is True
    assert (await _read_folder(7)).watching is False, "folder no token mentions stays muted"


async def test_reconcile_mutes_folder_after_token_deletion_but_keeps_chats(db):
    """Token deleted -> the folder goes muted on the next reconcile, while
    its chats stay watching (unwatching existing chats is explicitly out
    of scope: the flag and the data survive; access is revoked through
    token resolve, not through chats.*)."""
    await _seed_folder(4, watching=True)
    token = await _seed_token(folder_ids=[4])
    async with get_session_factory()() as session:
        session.add(Chat(chat_id=-1001686844692, title="t", watching=True, in_folders=[4]))
        await session.commit()

    await reconcile_folder_watching()
    assert (await _read_folder(4)).watching is True

    async with get_session_factory()() as session:
        await session.delete(await session.get(AuthToken, token.id))
        await session.commit()

    await reconcile_folder_watching()

    assert (await _read_folder(4)).watching is False, "token gone -> folder muted"
    async with get_session_factory()() as session:
        chat = (
            await session.execute(select(Chat).where(Chat.chat_id == -1001686844692))
        ).scalar_one()
    assert chat.watching is True, "muting a folder must not unload its chats"


async def test_reconcile_survives_corrupt_folder_ids_cell(db):
    """jsonb_typeof guard (precedent: the token-resolve SQL in
    src/mcp/auth.py): a scalar/corrupt folder_ids cell counts as no
    folders — a scalar 4 must NOT read as "folder 4" and the reconcile
    must not break."""
    await _seed_folder(4, watching=True)
    await _seed_token(folder_ids=[4])
    async with get_session_factory()() as session:
        # corrupt every token cell into a bare scalar
        await session.execute(text("UPDATE auth_tokens SET folder_ids = '4'::jsonb"))
        await session.commit()

    await reconcile_folder_watching()  # must not raise

    assert (await _read_folder(4)).watching is False, "corrupt cell degrades to no folders"


async def test_new_folder_row_defaults_to_muted(db):
    """Migration 019: the folders.watching server default is false — a raw
    SQL insert without the column (no ORM default involved) reads back
    muted; a folder without a token never starts watching."""
    async with get_session_factory()() as session:
        await session.execute(
            # watching is omitted on purpose; last_seen_at is spelled out
            # because create_all (test schema) carries no server default
            # for it — migration 018's DEFAULT now() is the deployed shape.
            text("INSERT INTO folders (folder_id, title, last_seen_at) VALUES (77, 'Fresh', now())")
        )
        await session.commit()

    assert (await _read_folder(77)).watching is False


async def test_orm_new_folder_defaults_to_muted(db):
    """The ORM default mirrors migration 019: Folder(...) without watching
    persists muted."""
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=78, title="ORM"))
        await session.commit()

    assert (await _read_folder(78)).watching is False


async def test_refresh_still_never_touches_watching(db, monkeypatch):
    """persist_folder_policy keeps its hands off the flag: without the
    poll's reconcile (refresh called alone) a watching=True row survives a
    refresh even with no token behind it — only reconcile mutates watching."""
    await _seed_folder(4, watching=True)

    async def fake_fetch():
        return [{"folder_id": 4, "title": "Политота", "chat_ids": []}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)
    await refresh_folders()

    assert (await _read_folder(4)).watching is True, "refresh alone must not reconcile"
