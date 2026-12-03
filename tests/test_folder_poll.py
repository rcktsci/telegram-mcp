"""Folder poll loop: watch members of watching folders (durable diff).

Rulings (final review, binding):
- the poll loop is independent from the history sweep; every
  folder_poll.interval_seconds with a connected listener it refreshes the
  folder overview through the same source as the refresher
  (fetch_folders_connected(), never the status-checker fallback);
- the diff basis is DURABLE: chats.in_folders as stored BEFORE refresh
  overwrites it — a chat that is a watching-folder member now but was
  NOT a member of any watching folder before (including across a
  restart) is a genuine addition -> chats.watching=True (owner bound)
  plus the existing full-history load path
  (listener.load_history_for_chat(chat_id, user_id, full_history=True));
- long-standing members (already in a watching folder's stored
  membership) are never re-onboarded: refresh_folders materializes their
  flag, the poll queues no reload — the first pass after a restart must
  not mass-auto-watch;
- consecutive full-history loads take the sweep-style pause;
- chats missing from the chats table are discovered through the listener
  (resolve_entity) when they sit in a WATCHING folder, and are skipped
  with a warning otherwise (discovery stays with the dialogs sync);
- leaving a watching folder does nothing (watching and data stay; access
  is revoked through in_folders -> token resolve);
- a failed poll logs and keeps the previous state; ingest is never broken.
"""

import asyncio
import contextlib
import logging
import types
import uuid
from datetime import datetime, timezone

from sqlalchemy import select, text

from src.db import AuthToken, Chat, Folder, Message, get_session_factory
from src.telegram.client import TelegramMessage
from src.telegram.folders import get_folder_watch_slice, publish_folder_watch_slice
from src.telegram.worker import TelegramWorker
from src.worker.manager import WorkerManager


async def _seed_chat(
    chat_id: int, watching: bool = False, user_id: int | None = None, in_folders: list | None = None
) -> None:
    async with get_session_factory()() as session:
        session.add(
            Chat(
                chat_id=chat_id,
                title="t",
                watching=watching,
                user_id=user_id,
                in_folders=in_folders or [],
            )
        )
        await session.commit()


async def _seed_folder(folder_id: int, watching: bool) -> None:
    async with get_session_factory()() as session:
        session.add(Folder(folder_id=folder_id, title=f"Папка {folder_id}", watching=watching))
        await session.commit()


async def _seed_token(folder_ids: list[int]) -> None:
    """A token referencing the given folders: watching is token-derived,
    so a poll pass keeps a folder watching only while such a token exists
    (reconcile_folder_watching runs at the head of every pass)."""
    async with get_session_factory()() as session:
        session.add(
            AuthToken(token=str(uuid.uuid4()), comment="scope", folder_ids=folder_ids)
        )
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


class _FakeDiscoveringListener(_FakeReadyListener):
    """Listener with resolve_entity for the targeted-discovery path.

    entities maps marked chat ids to the row to return, an Exception to
    raise, or None (Telegram has no such peer)."""

    def __init__(self, entities: dict[int, object]):
        self.entities = entities
        self.calls: list[int] = []

    async def resolve_entity(self, chat_id: int):
        self.calls.append(chat_id)
        info = self.entities.get(chat_id)
        if isinstance(info, Exception):
            raise info
        return info


def _manager(baseline=None, worker: _FakeWorker | None = None, listener=None) -> WorkerManager:
    manager = WorkerManager()
    manager._running = True
    manager._folder_membership_baseline = baseline
    if worker is not None:
        manager._workers = [worker]
    manager.get_connected_listener = lambda: listener if listener is not None else _FakeReadyListener()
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
    await _seed_token([4])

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


async def test_first_pass_after_restart_leaves_longstanding_members_alone(db, monkeypatch):
    """First pass after a restart: a chat ALREADY in a watching folder's
    stored membership (in_folders survived the restart) is a long-standing
    member, not an addition — no mass auto-watch, no full-history reload.
    Its flag is materialized by refresh_folders (faked out here); the poll
    itself must not touch it."""
    await _seed_chat(-100121, in_folders=[4])
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100121]}])

    manager = _manager(baseline=None, worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    chat = await _chat(-100121)
    assert chat.watching is False, "long-standing member: the poll must not flip the flag"
    assert chat.user_id is None, "long-standing member: the poll must not rebind the owner"
    assert loads == [], "first pass must not reload history for a long-standing member"
    assert manager._folder_membership_baseline == {(4, -100121)}, "the pass still records what it saw"

    # Second pass with an unchanged overview: still no diff, no auto-watch.
    await manager._poll_folders_once()
    assert (await _chat(-100121)).watching is False
    assert loads == []


async def test_corrupt_in_folders_cell_does_not_break_the_pass(db, monkeypatch):
    """A scalar (corrupt) in_folders cell degrades to "no prior membership" —
    jsonb_array_length on it raises, and without the guard that would kill
    EVERY poll pass (slice publication, materialization, discovery, durable
    diff) until manual DB repair. Same jsonb_typeof guard the token-resolve
    SQL carries (src/mcp/auth.py)."""
    await _seed_chat(-100991)  # healthy chat: empty in_folders
    await _seed_chat(-100992)  # corrupted below to a scalar cell
    async with get_session_factory()() as session:
        await session.execute(
            text("UPDATE chats SET in_folders = '5'::jsonb WHERE chat_id = :cid"),
            {"cid": -100992},
        )
        await session.commit()

    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100991]}])

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    prior_membership, watching_ids = await manager._read_prior_folder_state()
    assert -100992 not in prior_membership, "corrupt cell must degrade to no prior membership"
    assert watching_ids == {4}

    await manager._poll_folders_once()

    chat = await _chat(-100991)
    assert chat.watching is True, "the pass must complete for healthy chats despite the corrupt cell"
    assert loads == [(-100991, 777, True)]
    assert manager._folder_membership_baseline == {(4, -100991)}, (
        "a corrupt in_folders cell must not abort the pass (an abort leaves the baseline untouched)"
    )


async def test_downtime_addition_auto_watched_on_first_poll_after_restart(db, monkeypatch):
    """I4 (binding ruling): the chat joined a watching folder while the
    service was DOWN. Its durable in_folders=[7] (muted folder only) is
    still stored; the FIRST poll pass after the restart must diff against
    that state and auto-watch it — waiting for a second pass (the old
    in-memory baseline behavior) would never fire for a stable overview."""
    await _seed_chat(-100211, in_folders=[7])
    await _seed_folder(7, watching=False)
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100211]}])

    manager = _manager(baseline=None, worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    chat = await _chat(-100211)
    assert chat.watching is True, "downtime addition must be auto-watched by the first pass"
    assert chat.user_id == 777, "ownerless addition binds to an available account"
    assert loads == [(-100211, 777, True)], "full history load must start for the addition"
    assert get_folder_watch_slice() == [
        {"folder_id": 4, "watching": True, "chat_ids": [-100211]}
    ], "the merged slice must be published by the same pass"


async def test_already_watching_member_never_reloads_full_history(db, monkeypatch):
    """I3: a chat that was already watching and already a watching-folder
    member is not an addition — pass after pass queues no full-history
    reload, and the owner is never reassigned."""
    await _seed_chat(-100231, watching=True, user_id=42, in_folders=[4])
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100231]}])

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()
    await manager._poll_folders_once()

    chat = await _chat(-100231)
    assert chat.watching is True
    assert chat.user_id == 42, "existing owner must not be reassigned"
    assert loads == [], "no full-history reload for an already-watching member"


async def test_full_history_loads_pause_between_chats(db, monkeypatch):
    """I3: consecutive full-history loads within one pass take the
    sweep-style pause — a batch onboarding (folder reshuffle, downtime
    catch-up) must not burst the RPC budget."""
    monkeypatch.setattr("src.worker.manager.SWEEP_CHAT_PAUSE_SECONDS", 0.05)
    await _seed_chat(-100241)
    await _seed_chat(-100242)
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(
        monkeypatch,
        [{"folder_id": 4, "title": "f", "chat_ids": [-100241, -100242]}],
    )

    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loop_time = asyncio.get_running_loop().time
    load_times: list[float] = []

    async def fake_load(chat_id, user_id, full_history=False):
        load_times.append(loop_time())

    manager.load_history = fake_load

    await manager._poll_folders_once()

    assert len(load_times) == 2
    gap = load_times[1] - load_times[0]
    assert gap >= 0.04, f"loads must be separated by the sweep pause, got {gap:.4f}s"


async def test_unknown_watching_member_discovered_in_same_pass(db, monkeypatch):
    """I1 (binding ruling): a watching-folder member the dialogs sync has
    not inserted yet is resolved through the listener (get_entity),
    upserted, and auto-watched on the SAME pass — it must not wait up to a
    full dialogs-sync cycle (~4h) before being watched."""
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100999777]}])

    listener = _FakeDiscoveringListener(
        {
            -100999777: {
                "chat_id": -100999777,
                "title": "Resolved",
                "is_group": True,
                "is_private": False,
            }
        }
    )
    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777), listener=listener)
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    await manager._poll_folders_once()

    chat = await _chat(-100999777)
    assert chat is not None, "the listener's entity must land as a chats row"
    assert chat.title == "Resolved"
    assert chat.is_group is True
    assert chat.watching is True, "discovery must flow into auto-watch in the same pass"
    assert chat.user_id == 777, "the discovered row is bound like the dialogs sync stamps"
    assert loads == [(-100999777, 777, True)]
    assert listener.calls == [-100999777]
    assert manager._folder_pending_ids == set(), "discharged from pending once discovered"
    assert manager._folder_membership_baseline == {(4, -100999777)}


async def test_discovery_failure_keeps_pending_and_retries(db, monkeypatch, caplog):
    """I1 failure path: an unresolvable id invents no row, stays pending
    (warned once), and is retried on a later pass — where a successful
    resolution ends in the normal auto-watch."""
    await _seed_folder(4, watching=True)
    await _seed_token([4])
    _patch_refresh(monkeypatch, [{"folder_id": 4, "title": "f", "chat_ids": [-100999666]}])

    listener = _FakeDiscoveringListener({-100999666: RuntimeError("peer not found")})
    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777), listener=listener)
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    with caplog.at_level(logging.WARNING, logger="src.worker.manager"):
        await manager._poll_folders_once()

    assert await _chat(-100999666) is None, "no chat row may be invented from a failed resolve"
    assert loads == []
    assert "-100999666" in caplog.text, "the skipped chat id must be logged as a warning"
    assert manager._folder_pending_ids == {-100999666}, "unresolved ids stay pending"

    # Next pass: the peer resolves now -> discovery -> auto-watch.
    listener.entities[-100999666] = {
        "chat_id": -100999666,
        "title": "Late",
        "is_group": False,
        "is_private": True,
    }
    caplog.clear()
    await manager._poll_folders_once()

    chat = await _chat(-100999666)
    assert chat is not None
    assert chat.watching is True
    assert chat.user_id == 777
    assert loads == [(-100999666, 777, True)]
    assert manager._folder_pending_ids == set()


async def test_discovery_not_attempted_for_muted_folder_members(db, monkeypatch):
    """Only WATCHING-folder members consume discovery RPC: a muted folder's
    unknown member keeps the dialogs sync as its discovery path."""
    await _seed_folder(5, watching=False)
    _patch_refresh(monkeypatch, [{"folder_id": 5, "title": "muted", "chat_ids": [-100999555]}])

    listener = _FakeDiscoveringListener({})
    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777), listener=listener)

    await manager._poll_folders_once()

    assert listener.calls == [], "muted-folder members must not be resolved via the listener"
    assert await _chat(-100999555) is None
    assert manager._folder_pending_ids == {-100999555}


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


async def test_poll_pass_reconciles_watching_from_tokens(db, monkeypatch):
    """The pass derives watching from auth_tokens BEFORE reading prior state
    and building the slice — through the REAL refresh_folders (only the
    Telegram overview fetch is faked). Activating a token for a folder
    materializes its KNOWN members (chats.watching=True) with NO history
    reload and NO owner rebind, while a chat that JOINS the folder in a
    later pass is a genuine addition (full-history load + owner bind). A
    deleted token mutes the folder on a later pass; the chats keep their
    flags (unwatching is out of scope)."""
    await _seed_chat(-100391, user_id=42, in_folders=[4])  # known member, owner-set
    await _seed_chat(-100392)  # joins the folder in the activating pass
    await _seed_folder(4, watching=False)  # row exists, muted: no token yet

    overview: list[dict] = [{"folder_id": 4, "title": "f", "chat_ids": [-100391]}]

    async def fake_fetch():
        return [dict(folder, chat_ids=list(folder["chat_ids"])) for folder in overview]

    monkeypatch.setattr("src.telegram.folders.fetch_folders_connected", fake_fetch)
    manager = _manager(baseline=set(), worker=_FakeWorker(user_id=777))
    loads: list[tuple[int, int, bool]] = []

    async def fake_load(chat_id, user_id, full_history=False):
        loads.append((chat_id, user_id, full_history))

    manager.load_history = fake_load

    try:
        await manager._poll_folders_once()
        assert (await _chat(-100391)).watching is False, "no token -> folder stays muted"
        assert get_folder_watch_slice() == [
            {"folder_id": 4, "watching": False, "chat_ids": [-100391]}
        ]

        # The token appears (UI/API) and a second chat joins the folder:
        # the NEXT pass reconciles watching, the real refresh materializes
        # the known member, and the joiner is a genuine addition.
        await _seed_token([4])
        overview[0]["chat_ids"].append(-100392)
        await manager._poll_folders_once()

        member = await _chat(-100391)
        assert member.watching is True, (
            "token appeared -> folder watched, known member materialized"
        )
        assert member.user_id == 42, "materialization must not rebind the owner"
        joiner = await _chat(-100392)
        assert joiner.watching is True, "chat new to the watching folder is auto-watched"
        assert joiner.user_id == 777, "ownerless joiner binds like the UI toggle does"
        assert loads == [(-100392, 777, True)], (
            "joiner loads history in full; the known member must NOT reload"
        )
        assert get_folder_watch_slice() == [
            {"folder_id": 4, "watching": True, "chat_ids": [-100391, -100392]}
        ]
        assert manager._folder_membership_baseline == {(4, -100391), (4, -100392)}

        # The token is deleted -> the next pass mutes the folder; the chats
        # are NOT unloaded (unwatching existing chats is out of scope).
        async with get_session_factory()() as session:
            await session.execute(text("DELETE FROM auth_tokens"))
            await session.commit()
        await manager._poll_folders_once()
        assert get_folder_watch_slice() == [
            {"folder_id": 4, "watching": False, "chat_ids": [-100391, -100392]}
        ]
        assert (await _chat(-100391)).watching is True, "muting never unloads chats"
        assert (await _chat(-100392)).watching is True, "muting never unloads chats"
        assert loads == [(-100392, 777, True)], "no history reload after the mute"
    finally:
        publish_folder_watch_slice(None)


async def test_unknown_chat_kept_pending_with_warning(db, monkeypatch, caplog):
    """A chat that is not in the chats table cannot be upserted (no title):
    it is skipped with a warning AND kept out of the baseline (pending), so
    the pass after the dialogs sync creates the row can still auto-watch it."""
    await _seed_chat(-100141)
    await _seed_folder(4, watching=True)
    await _seed_token([4])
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
    await _seed_token([4])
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
    await _seed_token([4])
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
    await _seed_token([4])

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
