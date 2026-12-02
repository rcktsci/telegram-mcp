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
from src.telegram.folders import refresh_folders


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
