"""Telegram folder (dialog filter) helpers: live fetch + DB persistence.

refresh_folders() is the sweeper hook that persists folder membership
into chats.in_folders and the folder policy overview into the folders
table; token scope (auth tokens) resolves against the membership column
and never against the live RPC.
"""
import asyncio
import json
import logging
from typing import Iterable, Optional

from sqlalchemy import bindparam, select, text

from src.db import Folder, get_session_factory

logger = logging.getLogger(__name__)

# I2 (final review): every refresher caller — sweep pass, folder poll,
# startup prime — shares this lock, acquired BEFORE the overview is
# fetched and held through both writes (membership + policy). Without it
# two concurrent passes could fetch overviews of different ages and the
# OLDER snapshot would land last, silently regressing membership (and
# with it token scope) until the next pass.
_refresh_lock = asyncio.Lock()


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

    watching is deliberately absent from the write: the flag is derived
    from the auth tokens (reconcile_folder_watching), new rows take the
    muted-by-default column default (migration 019), and existing rows
    keep whatever the last reconcile computed. Rows for folders no longer
    in the overview stay put — their last_seen_at goes stale; removal
    semantics are not this function's job.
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


async def reconcile_folder_watching() -> None:
    """Recompute folders.watching from the auth tokens' folder_ids.

    Binding semantics (design 2026-12-03): a folder is watching exactly
    when at least one auth token lists it in folder_ids — the flag is the
    union of all tokens' folder_ids, no defaults involved. One UPDATE
    rewrites the flag for every stored row: a folder whose token was
    deleted goes muted, a newly referenced folder goes watched.

    chats.* is NOT touched: muting a folder never unloads its chats
    (unwatching existing chats is explicitly out of scope) — access is
    revoked through token resolve, which reads in_folders. The jsonb_typeof
    guard is the resolve-SQL precedent (src/mcp/auth.py): a scalar/corrupt
    folder_ids cell counts as "no folders" instead of reading as that very
    folder id or breaking the pass. Called by the folder poll BEFORE prior
    state is read, so the same pass sees the fresh watching flags.
    """
    async with get_session_factory()() as session:
        await session.execute(
            text(
                "UPDATE folders "
                "SET watching = EXISTS ("
                "  SELECT 1 FROM auth_tokens t"
                "  WHERE jsonb_typeof(t.folder_ids) = 'array'"
                "    AND t.folder_ids @> to_jsonb(folders.folder_id)"
                ")"
            )
        )
        await session.commit()


async def _watching_folder_ids(overview: list[dict]) -> set[int]:
    """Folder ids of THIS overview whose policy says "watch".

    The policy lives in the folders table and is token-derived
    (reconcile_folder_watching runs at the head of every poll pass). A
    folder with no row yet counts as MUTED — no default-True: a brand-new
    folder starts materializing only after its row exists and a reconcile
    saw a token for it.
    """
    async with get_session_factory()() as session:
        rows = (await session.execute(select(Folder))).scalars().all()
    watching_by_id = {row.folder_id: bool(row.watching) for row in rows}
    return {
        folder["folder_id"]
        for folder in overview
        if watching_by_id.get(folder["folder_id"], False)
    }


async def refresh_folders() -> Optional[list[dict]]:
    """Persist folder membership into chats.in_folders (best-effort).

    A member keeps its folder ids in overview order; every other chat gets
    []. None from the fetcher means "no connected client", not "no folders"
    — stored data stays. Fetch or DB failure logs and leaves data as is,
    so token scope never changes silently on a Telegram hiccup. The same
    overview also upserts the folders policy table (persist_folder_policy).

    Materialization (binding ruling): every KNOWN member of a watching
    folder also gets chats.watching=True in the same transaction, not
    only members that joined between two passes — token resolve for
    chat-scoped tokens, the sweep, edit/delete handlers, webhooks and
    the UI all read the raw flag. The write is True-only: chats outside
    watching folders keep whatever the owner set (the manual toggle
    stays meaningful there), and leaving a folder never unwatches.

    Returns the overview snapshot this call persisted (policy +
    membership were written from exactly these rows), or None when there
    was no connected client or the write failed. Concurrent callers
    serialize on _refresh_lock: the whole fetch-to-commit span is one
    critical section, so snapshots cannot be applied out of order.
    """
    try:
        async with _refresh_lock:
            overview = await fetch_folders_connected()
            if overview is None:
                logger.warning("refresh_folders: no connected worker for folder overview; keeping stored in_folders")
                return None

            membership: dict[int, list[int]] = {}
            for folder in overview:
                for chat_id in folder.get("chat_ids", []):
                    membership.setdefault(chat_id, []).append(folder["folder_id"])

            watching_folder_ids = await _watching_folder_ids(overview)

            async with get_session_factory()() as session:
                # text() SQL like the other repo updaters: ORM bulk UPDATE cannot
                # executemany without PK values in the params (bupq error).
                await session.execute(text("UPDATE chats SET in_folders = '[]'::jsonb"))
                if membership:
                    await session.execute(
                        text("UPDATE chats SET in_folders = CAST(:fids AS jsonb) WHERE chat_id = :cid"),
                        [{"cid": cid, "fids": json.dumps(fids)} for cid, fids in membership.items()],
                    )
                # Materialize the derived watching state (True-only, see
                # docstring): one UPDATE over the members of watching folders.
                watching_members = sorted(
                    cid
                    for cid, fids in membership.items()
                    if watching_folder_ids.intersection(fids)
                )
                if watching_members:
                    await session.execute(
                        text("UPDATE chats SET watching = TRUE WHERE chat_id IN :ids").bindparams(
                            bindparam("ids", expanding=True)
                        ),
                        {"ids": watching_members},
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
