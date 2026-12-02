"""folders table: folder policy persisted from the live overview.

refresh_folders() writes which folder_id/title are visible right now
into the folders policy table: new folders start watching=True, and the
refresh never flips watching back (that flag is the owner's policy, the
background pass must not wipe it). Chat membership keeps living in
chats.in_folders — no chat ids land in this table.
"""

from datetime import datetime, timedelta, timezone

import src.telegram.folders as folders_module
from sqlalchemy import select

from src.db import Folder, get_session_factory
from src.telegram.folders import is_chat_watched, refresh_folders


async def _read_folder(folder_id: int) -> Folder:
    async with get_session_factory()() as session:
        folder = (
            await session.execute(select(Folder).where(Folder.folder_id == folder_id))
        ).scalar_one()
    return folder


async def test_refresh_writes_folder_policy_from_overview(db, monkeypatch):
    async def fake_fetch():
        return [{"folder_id": 4, "title": "Политота", "chat_ids": [-1001686844692]}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    await refresh_folders()

    folder = await _read_folder(4)
    assert folder.title == "Политота"
    assert folder.watching is True  # a folder is watched by default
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
