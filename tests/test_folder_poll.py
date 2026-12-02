"""Folder poll loop: auto-watch new members of watching folders.

Rulings (controller, binding):
- the poll loop is independent from the history sweep; every
  folder_poll.interval_seconds with a connected listener it refreshes the
  folder overview through the same source as the refresher
  (fetch_folders_connected(), never the status-checker fallback);
- membership is diffed against an in-memory baseline; the FIRST pass after a
  restart records the baseline only — no auto-watch;
- every new member of a watching folder gets chats.watching=True (that
  downstream manual override is what later passes and the ingest gate see)
  plus the existing full-history load path
  (listener.load_history_for_chat(chat_id, user_id, full_history=True));
- chats missing from the chats table are skipped with a warning (discovery
  stays with the dialogs sync);
- leaving a watching folder does nothing (watching and data stay; access is
  revoked through in_folders -> token resolve);
- a failed poll logs and keeps the previous baseline; ingest is never broken.
"""

import asyncio
import contextlib
import logging
import types
from datetime import datetime, timezone

from sqlalchemy import select

from src.db import Chat, Folder, Message, get_session_factory
from src.telegram.client import TelegramMessage
from src.telegram.folders import get_folder_watch_slice, publish_folder_watch_slice
from src.telegram.worker import TelegramWorker
from src.worker.manager import WorkerManager


async def _seed_chat(chat_id: int, watching: bool = False, user_id: int | None = None) -> None:
    async with get_session_factory()() as session:
        session.add(Chat(chat_id=chat_id, title="t", watching=watching, user_id=user_id))
        await session.commit()


async def _seed_folder(folder_id: int, watching: bool) -> None:
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=folder_id, title=f"Папка {folder_id}", watching=watching))
        await session.commit()


async def _chat(chat_id: int) -> Chat | None:
    async with get_session_factory()() as session:
        result = await session.execute(select(Chat).where(Chat.chat_id == chat_id))
        return result.scalar_one_or_none()


async def _message_count(chat_id: int) -> int:
    async with get_session_factory()() as session:
        result = await session.execute(select(Message).where(Message.chat_id == chat_id))
        return len(result.all())


def _msg(chat_id: int, message_id: int) -> TelegramMessage:
    return TelegramMessage(
        chat_id=chat_id,
        message_id=message_id,
        sender_id=1,
        sender_username="u",
        sender_name="User",
        text=f"m{message_id}",
        date=datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc),
        raw={"message_id": message_id},
    )


class _FakeWorker:
    """Enough of a worker for pick_user_id + the load_history routing."""

    def __init__(self, user_id: int):
        self.user_id = user_id
        self.load_calls: list[tuple[int, bool]] = []

    def is_connected(self) -> bool:
        return True

    async def load_history_for_chat(self, chat_id: int, full_history: bool = False):
        self.load_calls.append((chat_id, full_history))


class _FakeReadyListener:
    """Enough of a listener for loop scheduling (no network, no DB)."""

    async def wait_ready(self, timeout: float = 120.0) -> bool:
        return True


def _manager(baseline=None, worker: _FakeWorker | None = None) -> WorkerManager:
    manager = WorkerManager()
    manager._running = True
    manager._folder_membership_baseline = baseline
    if worker is not None:
        manager._workers = [worker]
    manager.get_connected_listener = lambda: _FakeReadyListener()
    return manager


def _patch_refresh(monkeypatch, overview):
    """refresh_folders() returns the overview it persisted (None = no client)."""

    async def fake_refresh():
        return overview

    monkeypatch.setattr("src.worker.manager.refresh_folders", fake_refresh)


async def test_poll_loop_marks_new_members_watched(db, monkeypatch):
    """The brief's test: overview shows a new chat_id in a watching folder ->
    chats.watching=True (owner bound like the UI toggle) -> the existing
    full-history load path starts."""
    await _seed_chat(-100111)
    await _seed_folder(4, watching=True)

    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "Политота", "chat_ids": [-100111]}])

    worker = _FakeWorker(user_id=777)
    manager = _manager(baseline=set(), worker=worker)  # previous pass: nothing was a member
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id: int, user_id: int, full_history: bool = False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    chat = await _chat(-100111)
    assert chat.watching is True, "new member of a watching folder must be marked watched"
    assert chat.user_id == 777, "ownerless chat must be bound like the UI PATCH path does"
    assert loads == [(-100111, 777, True)], "full history load must start for the new member"
    assert manager._folder_membership_baseline == {(4, -100111)}, "baseline must absorb the pass"
    assert get_folder_watch_slice() == [
        {"folder_id": 4, "watching": True, "chat_ids": [-100111]}
    ], "the merged slice (overview chat_ids x Folder.watching) must be published"


async def test_first_pass_after_restart_is_baseline_only(db, monkeypatch):
    await _seed_chat(-100121)
    await _seed_folder(4, watching=True)
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100121]}])

    manager = _manager(baseline=None, worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    assert (await _chat(-100121)).watching is False, "first pass must not auto-watch"
    assert loads == [], "first pass must not load history"
    assert manager._folder_membership_baseline == {(4, -100121)}, "first pass records the baseline"

    # Second pass with an unchanged overview: still no diff, no auto-watch.
    await manager._poll_folders_once()
    assert (await _chat(-100121)).watching is False
    assert loads == []


async def test_new_member_of_muted_folder_not_watched(db, monkeypatch):
    await _seed_chat(-100131)
    await _seed_folder(4, watching=False)
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "muted", "chat_ids": [-100131]}])

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    assert (await _chat(-100131)).watching is False, "muted folder membership never watches"
    assert loads == []
    assert manager._folder_membership_baseline == {(4, -100131)}


async def test_unknown_chat_kept_pending_with_warning(db, monkeypatch, caplog):
    """A chat that is not in the chats table cannot be upserted (no title):
    it is skipped with a warning AND kept out of the baseline (pending), so
    the pass after the dialogs sync creates the row can still auto-watch it."""
    await _seed_chat(-100141)
    await _seed_folder(4, watching=True)
    _patch_refresh(
        monkeypatch,
        [{"folder_id": 4, "title": "f", "chat_ids": [-100141, -100999888]}],
    )

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    with caplog.at_level(logging.WARNING, logger="src.worker.manager"):
        await manager._poll_folders_once()

    assert (await _chat(-100141)).watching is True, "the known chat is still auto-watched"
    assert await _chat(-100999888) is None, "no chat row may be invented from the overview"
    assert loads == [(-100141, 777, True)], "only the known chat gets a history load"
    assert "-100999888" in caplog.text, "the skipped chat id must be logged as a warning"
    assert manager._folder_membership_baseline == {(4, -100141)}, (
        "unknown ids must NOT enter the baseline: discovery via the dialogs sync "
        "must still end in auto-watch on a later pass"
    )
    assert manager._folder_pending_ids == {-100999888}, "unknown ids stay pending"


async def test_pending_chat_auto_watched_after_dialog_sync_creates_row(db, monkeypatch):
    """Pass 1: the chat is unknown -> pending, not watched. The dialogs sync
    then inserts the row; the next pass sees its pair as new -> watching=True
    + full history."""
    await _seed_folder(4, watching=True)
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100181]}])

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()
    assert (await _chat(-100181)) is None
    assert loads == []
    assert manager._folder_membership_baseline == set(), "unknown pair must not be baselined"
    assert manager._folder_pending_ids == {-100181}

    # The dialogs sync discovers the chat; the next poll pass must watch it.
    await _seed_chat(-100181)
    await manager._poll_folders_once()

    chat = await _chat(-100181)
    assert chat.watching is True, "discovery via the dialogs sync must end in auto-watch"
    assert chat.user_id == 777
    assert loads == [(-100181, 777, True)]
    assert manager._folder_membership_baseline == {(4, -100181)}
    assert manager._folder_pending_ids == set(), "discharged from pending once known"


async def test_leaving_watching_folder_changes_nothing(db, monkeypatch):
    await _seed_chat(-100151, watching=True, user_id=42)
    await _seed_folder(4, watching=True)
    # The chat left the folder: overview no longer lists it.
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": []}])

    manager = _manager(baseline={(4, -100151)}, worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    chat = await _chat(-100151)
    assert chat.watching is True, "leaving a watching folder must not flip watching off"
    assert chat.user_id == 42
    assert loads == []
    assert manager._folder_membership_baseline == set(), "membership diff follows the overview"


async def test_failed_poll_keeps_previous_baseline_and_slice(db, monkeypatch):
    """RPC/DB failure: log, keep the previous baseline AND the published slice,
    never break ingest."""
    await _seed_chat(-100161)
    await _seed_folder(4, watching=True)

    previous_slice = [{"folder_id": 4, "watching": True, "chat_ids": [-100161]}]
    publish_folder_watch_slice(previous_slice)
    try:
        async def no_client():
            return None  # fetch_folders_connected() path: no connected worker

        monkeypatch.setattr("src.worker.manager.refresh_folders", no_client)

        manager = _manager(baseline={(4, -100161)}, worker=_FakeWorker(user_id=777))
        loads: list[tuple[int, int, bool]] = []

        async def fake_load(chat_id, user_id, full_history=False):
            loads.append((chat_id, user_id, full_history))

        manager.load_history = fake_load

        await manager._poll_folders_once()

        assert manager._folder_membership_baseline == {(4, -100161)}, "baseline must survive"
        assert get_folder_watch_slice() == previous_slice, "the ingest gate slice must survive"
        assert loads == []

        async def boom():
            raise RuntimeError("rpc down")

        monkeypatch.setattr("src.worker.manager.refresh_folders", boom)
        await manager._poll_folders_once()  # must not raise out of the pass
        assert manager._folder_membership_baseline == {(4, -100161)}
        assert get_folder_watch_slice() == previous_slice
        assert loads == []
    finally:
        publish_folder_watch_slice(None)


async def test_folder_poll_loop_runs_on_interval(monkeypatch):
    """The poll loop is its own task: passes repeat on folder_poll.interval_seconds."""
    cfg = types.SimpleNamespace(
        history_sweep=types.SimpleNamespace(interval_hours=1.0),
        folder_poll=types.SimpleNamespace(interval_seconds=0.05),
    )
    monkeypatch.setattr("src.worker.manager.get_settings", lambda: cfg)
    # Startup grace is not this test's subject; shrink it to see the passes.
    monkeypatch.setattr("src.worker.manager.FOLDER_POLL_FIRST_PASS_DELAY_SECONDS", 0.02)

    manager = WorkerManager()
    manager._running = True
    manager.get_connected_listener = lambda: _FakeReadyListener()

    passes: list[int] = []

    async def fake_pass():
        passes.append(1)
        manager._folder_membership_baseline = set()  # a real pass records the baseline

    manager._poll_folders_once = fake_pass

    task = asyncio.create_task(manager._folder_poll_loop())
    try:
        await asyncio.sleep(0.3)
        assert len(passes) >= 2, "poll loop must keep running passes on its own interval"
    finally:
        manager._running = False
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_first_pass_runs_promptly_after_listener_ready(monkeypatch):
    """The FIRST pass fires after a short startup grace, not a full interval:
    baseline and slice land promptly (small restart blind spot). Afterwards
    passes wait the full interval."""
    cfg = types.SimpleNamespace(
        history_sweep=types.SimpleNamespace(interval_hours=1.0),
        folder_poll=types.SimpleNamespace(interval_seconds=600),
    )
    monkeypatch.setattr("src.worker.manager.get_settings", lambda: cfg)
    monkeypatch.setattr("src.worker.manager.FOLDER_POLL_FIRST_PASS_DELAY_SECONDS", 0.05)

    manager = WorkerManager()
    manager._running = True
    manager.get_connected_listener = lambda: _FakeReadyListener()

    loop_time = asyncio.get_running_loop().time
    passes: list[float] = []

    async def fake_pass():
        passes.append(loop_time())
        manager._folder_membership_baseline = set()  # a real pass records the baseline

    manager._poll_folders_once = fake_pass

    started = loop_time()
    task = asyncio.create_task(manager._folder_poll_loop())
    try:
        await asyncio.sleep(0.4)
        assert passes, "first pass must run without waiting the 600s interval"
        assert passes[0] - started < 1.0, "first pass must be prompt (startup grace, not interval)"
        assert len(passes) == 1, "after the baseline exists, waits are the full interval"
    finally:
        manager._running = False
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_realtime_gate_ingests_folder_watched_chat(db):
    """The published merged slice feeds is_chat_watched in the realtime path:
    a folder-watched chat ingests live even before chats.watching flips True;
    with no slice published (startup, or failed polls) the gate stays manual-only."""
    await _seed_chat(-100171, watching=False)

    worker = TelegramWorker(session_string="test", api_id=1, api_hash="h")
    worker.user_id = 42

    publish_folder_watch_slice([{"folder_id": 4, "watching": True, "chat_ids": [-100171]}])
    try:
        await worker._process_message(_msg(-100171, 7))
    finally:
        publish_folder_watch_slice(None)

    assert await _message_count(-100171) == 1, "folder-watched chat must ingest live"

    # Slice gone (restart before the first pass): manual flag is False -> skip.
    await worker._process_message(_msg(-100171, 8))
    assert await _message_count(-100171) == 1, "without a published slice the gate is manual-only"


def test_folder_poll_interval_default():
    """Produces: folder_poll.interval_seconds, default 300 (2-5 min window)."""
    from src.config.settings import FolderPollSettings, Settings

    assert FolderPollSettings().interval_seconds == 300
    assert Settings().folder_poll.interval_seconds == 300
