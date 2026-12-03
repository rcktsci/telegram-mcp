"""chats.in_folders: persist folder membership for token scoping.

refresh_folders() maps the fetched overview ({folder_id, chat_ids}) onto
chats rows: members keep their folder ids (overview order), every other
chat gets []. Any failure — fetcher raise or no connected client — keeps
the stored data and must not raise.

Since the materialization ruling (final review), refresh_folders also
derives chats.watching=True for EVERY known member of a watching folder:
token resolve for chat-scoped tokens, the sweep, edit/delete handlers,
webhooks and the UI all read the raw flag. The write is True-only —
chats outside watching folders keep whatever the owner set. All
refresher callers (sweep, poll, startup) serialize on one module lock so
two concurrent passes cannot apply snapshots out of order.
"""

import asyncio

import src.api.ui as ui_module
import src.telegram.folders as folders_module
from sqlalchemy import select

from src.db import AuthTokenRepository, Chat, Folder, get_session_factory
from src.mcp.auth import resolve_allowed_ids
from src.telegram.folders import refresh_folders


async def _seed_chat(
    chat_id: int, in_folders=None, watching: bool = True, with_id: bool = False
) -> int | None:
    """Insert a chats row; returns the surrogate id when with_id=True
    (resolve_allowed_ids answers in surrogate ids)."""
    async with get_session_factory()() as session:
        chat = Chat(chat_id=chat_id, title="t", watching=watching, in_folders=in_folders or [])
        session.add(chat)
        await session.flush()
        internal_id = chat.id
        await session.commit()
    return internal_id if with_id else None


async def _seed_folder(folder_id: int, watching: bool) -> None:
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=folder_id, title=f"Папка {folder_id}", watching=watching))
        await session.commit()


async def _read_chat(chat_id: int) -> Chat:
    async with get_session_factory()() as session:
        return (await session.execute(select(Chat).where(Chat.chat_id == chat_id))).scalar_one()


async def _read_in_folders(chat_id: int) -> list:
    async with get_session_factory()() as session:
        chat = (await session.execute(select(Chat).where(Chat.chat_id == chat_id))).scalar_one()
    return chat.in_folders


async def test_refresh_writes_folder_membership(db, monkeypatch):
    await _seed_chat(1200)  # member of two folders -> both ids
    await _seed_chat(1201)  # member of one folder
    await _seed_chat(1202)  # in no folder -> []

    overview = [
        {"folder_id": 7, "title": "Work", "chat_ids": [1200, 1201]},
        {"folder_id": 9, "title": "News", "chat_ids": [1200]},
    ]

    async def fake_fetch():
        return overview

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    await refresh_folders()

    assert await _read_in_folders(1200) == [7, 9]
    assert await _read_in_folders(1201) == [7]
    assert await _read_in_folders(1202) == []


async def test_refresh_keeps_data_when_fetcher_raises(db, monkeypatch):
    await _seed_chat(1210, in_folders=[5])

    async def broken_fetch():
        raise RuntimeError("rpc down")

    monkeypatch.setattr(folders_module, "fetch_folders_connected", broken_fetch)

    # No exception escapes; stored membership stays as is.
    await refresh_folders()
    assert await _read_in_folders(1210) == [5]


async def test_refresh_keeps_data_when_no_client(db, monkeypatch):
    # None means "no connected client", NOT "account has no folders":
    # wiping memberships here would silently cut every token's scope.
    await _seed_chat(1211, in_folders=[5])

    async def no_client():
        return None

    monkeypatch.setattr(folders_module, "fetch_folders_connected", no_client)

    await refresh_folders()
    assert await _read_in_folders(1211) == [5]


async def test_refresh_never_spawns_status_checker_client(db, monkeypatch):
    """F-1: the refresh path uses connected workers ONLY.

    The UI fetcher's status-checker fallback would START a second live
    client with the same session string (connect race with worker #0 on
    every service start); the refresher must be unable to reach it.
    """
    await _seed_chat(1212, in_folders=[5])

    import src.runtime as runtime_module
    import src.telegram.status as status_module

    fallback_calls = []

    class _WouldSpawn:
        async def get_first_client(self):
            fallback_calls.append(True)
            return None

    # both possible bindings: module-level (top import) and lazy (call-time)
    monkeypatch.setattr(folders_module, "get_status_checker", lambda: _WouldSpawn(), raising=False)
    monkeypatch.setattr(status_module, "get_status_checker", lambda: _WouldSpawn())
    monkeypatch.setattr(runtime_module, "get_worker_manager", lambda: None)

    await refresh_folders()

    assert fallback_calls == [], "refresh_folders must not create Telegram clients"
    assert await _read_in_folders(1212) == [5]


async def test_refresh_atomic_failure_keeps_previous_membership(db, monkeypatch):
    """F-3: the reset and the assignments are one transaction — a failure
    between statements rolls everything back and raises nothing.
    """
    await _seed_chat(1213, in_folders=[5])

    real_factory = folders_module.get_session_factory

    class _FailingOnSecondExecute:
        def __init__(self, session):
            self._session = session
            self.calls = 0

        async def __aenter__(self):
            # the body must talk to the PROXY; returning the inner session
            # lets every statement bypass the interceptor unnoticed
            await self._session.__aenter__()
            return self

        async def __aexit__(self, *exc):
            return await self._session.__aexit__(*exc)

        async def execute(self, *a, **kw):
            self.calls += 1
            if self.calls == 2:  # the membership UPDATE, after the reset
                raise RuntimeError("db died mid-refresh")
            return await self._session.execute(*a, **kw)

        def __getattr__(self, name):
            return getattr(self._session, name)

    def failing_factory():
        # the factory must return a CALLABLE that builds the session proxy:
        # refresh_folders does `async with get_session_factory()() as ...`
        return lambda: _FailingOnSecondExecute(real_factory()())

    monkeypatch.setattr(folders_module, "get_session_factory", failing_factory)

    async def fake_fetch():
        return [{"folder_id": 8, "title": "X", "chat_ids": [1213]}]

    # the refresh path's fetcher (not the UI one): otherwise no worker ->
    # early return and the DB failure is never modeled
    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    # no exception escapes
    await refresh_folders()

    # the reset itself rolled back with the failed assignment
    assert await _read_in_folders(1213) == [5]


async def test_folders_route_uses_moved_fetcher(monkeypatch):
    # The /api/folders route must serve through the moved fetcher;
    # the local _fetch_folders helper is gone from ui.py.
    assert not hasattr(ui_module, "_fetch_folders")
    assert hasattr(ui_module, "fetch_folders")

    async def fake_fetch():
        return [{"folder_id": 1, "title": "F", "chat_ids": []}]

    monkeypatch.setattr(ui_module, "fetch_folders", fake_fetch)
    monkeypatch.setattr(ui_module, "_folders_cache", {})

    assert await ui_module.get_folders() == [{"folder_id": 1, "title": "F", "chat_ids": []}]


class _FakeSweepListener:
    async def sweep_history(self, chat_id):
        return None


async def test_sweep_pass_refreshes_folders(db, monkeypatch):
    # The hourly refresh hooks into the sweep pass (one overview per pass).
    from src.worker.manager import WorkerManager

    calls = []

    async def fake_refresh():
        calls.append(True)

    monkeypatch.setattr("src.worker.manager.refresh_folders", fake_refresh)

    manager = WorkerManager()
    total, aborted = await manager._sweep_all_watching_chats(_FakeSweepListener())

    assert (total, aborted) == (0, 0)
    assert calls == [True]


async def test_sweep_pass_reconciles_watching_before_refresh(db, monkeypatch):
    """C (final review): the sweep pass reconciles folders.watching from the
    auth tokens BEFORE refresh_folders materializes members. A stale
    watching=True row with no token behind it (migration 019 leaves legacy
    rows untouched) must not have its members materialized by the sweep —
    that would resurrect the unrequested auto-watching this branch stops.
    Runs before the first poll is possible (startup prime) and after a
    token deletion, so the sweep cannot lean on the poll's reconcile."""
    await _seed_chat(1400, watching=False)
    await _seed_folder(4, watching=True)  # STALE row: no auth token below

    async def fake_fetch():
        return [{"folder_id": 4, "title": "Work", "chat_ids": [1400]}]

    # REAL refresh_folders (only the Telegram fetch is faked): the
    # materialization under test lives there.
    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)

    from src.worker.manager import WorkerManager

    manager = WorkerManager()
    total, aborted = await manager._sweep_all_watching_chats(_FakeSweepListener())

    assert (total, aborted) == (0, 0)
    assert (await _read_chat(1400)).watching is False, (
        "stale watching=True with no token: the sweep must reconcile first, "
        "so its member is NOT materialized"
    )


async def test_refresh_materializes_watching_for_folder_members(db, monkeypatch):
    """C1 (binding ruling): EVERY known member of a watching folder gets
    chats.watching=True — not only members added between two passes. The
    consumers that read the raw flag (chat-scoped token resolve, sweep,
    edit/delete handlers, webhooks, UI) must see folder members after a
    refresh, and token resolve must grant them."""
    internal_id = await _seed_chat(1300, watching=False, with_id=True)  # watching-folder member
    await _seed_chat(1301, watching=False)  # muted-folder member
    await _seed_folder(4, watching=True)
    await _seed_folder(5, watching=False)

    async def fake_fetch():
        return [
            {"folder_id": 4, "title": "Work", "chat_ids": [1300]},
            {"folder_id": 5, "title": "News", "chat_ids": [1301]},
        ]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)
    await refresh_folders()

    chat = await _read_chat(1300)
    assert chat.watching is True, "folder member without the flag must get watching=True"
    assert chat.in_folders == [4]

    # chat-scoped tokens resolve on chats.watching — the frozen contract's
    # `watching = TRUE AND chat_id IN chat_ids` now passes for the member.
    async with get_session_factory()() as session:
        token = await AuthTokenRepository(session).create(
            comment="chat-scoped", folder_ids=[], chat_ids=[1300],
        )
    assert await resolve_allowed_ids(token) == {internal_id}, (
        "token resolve must see the materialized member"
    )


async def test_refresh_keeps_flags_outside_watching_folders(db, monkeypatch):
    """The materialization is True-only and bounded to members of watching
    folders: a user's choice for chats outside them must survive every
    refresh (muted-folder members and folder-less chats keep their flag)."""
    await _seed_chat(1310, watching=True)   # manual ON, in a muted folder
    await _seed_chat(1311, watching=False)  # manual OFF, in a muted folder
    await _seed_chat(1312, watching=True)   # manual ON, in no folder at all
    await _seed_chat(1313, watching=False)  # manual OFF, in no folder at all
    await _seed_folder(5, watching=False)

    async def fake_fetch():
        return [{"folder_id": 5, "title": "News", "chat_ids": [1310, 1311]}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)
    await refresh_folders()

    assert (await _read_chat(1310)).watching is True, "muted-folder member: owner's ON stays"
    assert (await _read_chat(1311)).watching is False, "muted-folder member: OFF stays"
    assert (await _read_chat(1312)).watching is True, "folder-less chat: owner's ON stays"
    assert (await _read_chat(1313)).watching is False, "folder-less chat: OFF stays"


async def test_refresh_missing_folder_row_defaults_to_muted(db, monkeypatch):
    """A folder seen in the overview with no policy row yet counts as
    MUTED for this pass — watching is derived from tokens by the poll's
    reconcile, and the row created here starts muted (server default, no
    default-True anywhere; that default is what let the SDLC folder
    auto-watch 26 chats with no token at all)."""
    await _seed_chat(1320, watching=False)

    async def fake_fetch():
        return [{"folder_id": 44, "title": "Brand new", "chat_ids": [1320]}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fake_fetch)
    await refresh_folders()

    assert (await _read_chat(1320)).watching is False


async def test_concurrent_refreshes_serialize_on_lock(db, monkeypatch):
    """I2: all refresher callers share one module lock acquired BEFORE the
    overview fetch — the second pass must not even start fetching (let
    alone apply its snapshot) until the first one has fully committed."""
    order: list[str] = []
    release_first = asyncio.Event()

    async def fetch_two_phases():
        # First call blocks mid-fetch; the second call returns at once.
        # The recorded order proves no interleave: fetch #2 may only run
        # after refresh #1 released the lock (its writes committed).
        if not release_first.is_set():
            order.append("fetch1-start")
            await release_first.wait()
            order.append("fetch1-end")
            return [{"folder_id": 4, "title": "A", "chat_ids": [1330]}]
        order.append("fetch2-start")
        return [{"folder_id": 4, "title": "A", "chat_ids": [1330, 1331]}]

    monkeypatch.setattr(folders_module, "fetch_folders_connected", fetch_two_phases)

    await _seed_chat(1330)
    await _seed_chat(1331)

    first = asyncio.create_task(refresh_folders())
    await asyncio.sleep(0.05)
    assert order == ["fetch1-start"], "second refresher must be blocked before fetching"

    second = asyncio.create_task(refresh_folders())
    await asyncio.sleep(0.05)
    assert order == ["fetch1-start"], "second refresher must wait for the first to finish"

    release_first.set()
    await asyncio.gather(first, second)

    assert order == ["fetch1-start", "fetch1-end", "fetch2-start"], (
        "refreshes must run strictly one after another (no snapshot interleave)"
    )
    # The LAST snapshot won: both chats are members now (an out-of-order
    # apply would have left the older single-member snapshot in place).
    assert (await _read_chat(1330)).in_folders == [4]
    assert (await _read_chat(1331)).in_folders == [4]
