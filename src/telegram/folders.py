"""Telegram folder (dialog filter) helpers: live fetch + DB persistence.

refresh_folders() is the sweeper hook that persists folder membership
into chats.in_folders and the folder policy overview into the folders
table; token scope (auth tokens) resolves against the membership column
and never against the live RPC.
"""
import json
import logging
from typing import Iterable, Optional

from sqlalchemy import text

from src.db import get_session_factory

logger = logging.getLogger(__name__)


def is_chat_watched(chat_id: int, manual_flag: bool, folders: Optional[Iterable[dict]]) -> bool:
    """Single point of truth for "should this chat be ingested".

    folders is the policy slice of the folders table joined with live
    membership: dicts shaped like the overview entries plus the owner's
    flag ({"watching": bool, "chat_ids": [...]}); None means no folders
    known. The decision:

    - manual_flag (the chats.watching override set from the UI) always
      wins: True watches the chat no matter what the folders say;
    - otherwise the chat is watched when it is a member of at least one
      folder whose watching flag is True;
    - a folder with watching=False contributes nothing: membership there
      never watches the chat, it can only be outvoted by the override.
    """
    if manual_flag:
        return True
    for folder in folders or ():
        if folder.get("watching") and chat_id in (folder.get("chat_ids") or ()):
            return True
    return False


async def fetch_folders_connected() -> Optional[list[dict]]:
    """Папки только от уже подключённого воркера; клиентов не создаём.

    Путь рефрешера: fallback на status-checker здесь недостижим — тот
    создаёт второго живого клиента с тем же session_string и гоняет
    коннект с воркером №0 на каждом старте сервиса.
    """
    from src.runtime import get_worker_manager

    wm = get_worker_manager()
    listener = wm.get_connected_listener() if wm else None
    if listener is None:
        return None
    return await listener.get_folder_overview()


async def fetch_folders() -> Optional[list[dict]]:
    """Получить папки из живого клиента: сначала воркеры, потом status-checker.

    Живой маршрут UI (/api/folders): fallback может СОЗДАТЬ клиента по
    первой сессии — доковое поведение маршрута; рефрешеру сюда нельзя
    (fetch_folders_connected).
    """
    from src.runtime import get_worker_manager

    wm = get_worker_manager()
    listener = wm.get_connected_listener() if wm else None
    if listener is not None:
        try:
            return await listener.get_folder_overview()
        except ConnectionError as e:
            # Connection can drop between the state check and the RPC:
            # fall through to the status-checker instead of failing the UI.
            logger.warning(f"Worker listener disconnected during folder fetch: {e}")
    from src.telegram.status import get_status_checker
    listener = await get_status_checker().get_first_client()
    if listener is None:
        return None
    return await listener.get_folder_overview()


async def persist_folder_policy(overview: list[dict]) -> None:
    """Upsert the folders policy table with what the overview shows now.

    watching is deliberately absent from the write: the flag belongs to
    the owner (UI/API), new rows take the watched-by-default column
    default, and existing rows keep whatever the owner decided. Rows for
    folders no longer in the overview stay put — their last_seen_at goes
    stale; removal semantics are not this function's job.
    """
    if not overview:
        return
    async with get_session_factory()() as session:
        # text() SQL like the other repo updaters: ORM bulk INSERT cannot
        # executemany without PK values in the params (bupq error).
        await session.execute(
            text(
                "INSERT INTO folders (folder_id, title, last_seen_at) "
                "VALUES (:fid, :title, now()) "
                "ON CONFLICT (folder_id) DO UPDATE "
                "SET title = EXCLUDED.title, last_seen_at = now()"
            ),
            [{"fid": folder["folder_id"], "title": folder["title"]} for folder in overview],
        )
        await session.commit()


async def refresh_folders() -> Optional[list[dict]]:
    """Persist folder membership into chats.in_folders (best-effort).

    A member keeps its folder ids in overview order; every other chat gets
    []. None from the fetcher means "no connected client", not "no folders"
    — stored data stays. Fetch or DB failure logs and leaves data as is,
    so token scope never changes silently on a Telegram hiccup. The same
    overview also upserts the folders policy table (persist_folder_policy).

    Returns the overview snapshot this call persisted (policy + membership
    were written from exactly these rows), or None when there was no
    connected client or the write failed. The folder poll loop diffs
    membership against this very snapshot, so the diff and the stored
    state can never disagree.
    """
    try:
        overview = await fetch_folders_connected()
        if overview is None:
            logger.warning("refresh_folders: no connected worker for folder overview; keeping stored in_folders")
            return None

        membership: dict[int, list[int]] = {}
        for folder in overview:
            for chat_id in folder.get("chat_ids", []):
                membership.setdefault(chat_id, []).append(folder["folder_id"])

        async with get_session_factory()() as session:
            # text() SQL like the other repo updaters: ORM bulk UPDATE cannot
            # executemany without PK values in the params (bupq error).
            await session.execute(text("UPDATE chats SET in_folders = '[]'::jsonb"))
            if membership:
                await session.execute(
                    text("UPDATE chats SET in_folders = CAST(:fids AS jsonb) WHERE chat_id = :cid"),
                    [{"cid": cid, "fids": json.dumps(fids)} for cid, fids in membership.items()],
                )
            await session.commit()
        logger.info(f"refresh_folders: stored folder membership for {len(membership)} chats")
        await persist_folder_policy(overview)
        return overview
    except Exception as e:
        logger.warning(f"refresh_folders failed; keeping stored in_folders: {e}", exc_info=True)
        return None


# The merged policy slice the folder poll loop publishes after every pass:
# chat_ids from the live overview joined with Folder.watching from the DB.
# Consumers read it in-process (the realtime ingest gate) — nobody here
# re-fetches Telegram per message.
_folder_watch_slice: Optional[list[dict]] = None


def publish_folder_watch_slice(slice_: Optional[list[dict]]) -> None:
    """Publish the latest merged policy slice for in-process consumers.

    None clears it (used at test boundaries); a failed poll keeps the
    previous slice instead of publishing None, so ingest gating never
    regresses to manual-only because of one bad pass.
    """
    global _folder_watch_slice
    _folder_watch_slice = slice_


def get_folder_watch_slice() -> Optional[list[dict]]:
    """Latest merged slice ({watching: bool, chat_ids: [...]}) or None."""
    return _folder_watch_slice

# shortcut: состав in_folders обновляется через «первого подключённого»
# аккаунта (get_connected_listener); смена первого аккаунта в конфиге меняет
# смысл folder_ids у токенов — детерминизация отложена владельцем.
