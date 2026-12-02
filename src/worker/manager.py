import asyncio
import logging
from typing import Optional

from sqlalchemy import select

from src.config import get_settings
from src.db import Chat, ChatRepository, Folder, get_session_factory
from src.telegram.folders import publish_folder_watch_slice, refresh_folders
from src.telegram.worker import TelegramWorker

logger = logging.getLogger(__name__)

# Pause between chats within one sweep pass: keeps the RPC rate low enough
# that Telegram's FloodWait rarely triggers even on large backlogs.
SWEEP_CHAT_PAUSE_SECONDS = 2

# Short backoff when a whole pass aborted (link down, FloodWait storm):
# retry soon instead of silently idling for the full interval. The delay
# doubles on every consecutive all-aborted pass up to the cap, so a persistent
# outage does not hammer the API (anti-FloodWait spirit of plan §8).
SWEEP_RETRY_DELAY_SECONDS = 5 * 60
SWEEP_RETRY_DELAY_MAX_SECONDS = 60 * 60

# Short grace before the FIRST folder poll pass: enough for the startup
# dialogs upsert to land, without waiting a full interval. The sooner the
# baseline is recorded and the slice published, the smaller the restart
# blind spot (chats that joined watching folders while the service was
# down). The first pass stays baseline-only (ruling) — only its timing is
# prompt. While no baseline exists (first pass not yet successful) the loop
# keeps retrying on this grace.
FOLDER_POLL_FIRST_PASS_DELAY_SECONDS = 5


class WorkerManager:
    def __init__(self):
        self.settings = get_settings()
        self._workers: list[TelegramWorker] = []
        self._running = False
        self._sweep_task: Optional[asyncio.Task] = None
        self._sweep_now_event = asyncio.Event()
        # Folder poll: its own task and its own in-memory baseline. The
        # baseline holds every (folder_id, chat_id) pair of KNOWN chats the
        # previous pass saw; None means "no pass yet" — the first pass after
        # a restart records the baseline only (ruling: no auto-watch on
        # first pass). Pending ids are folder members the dialogs sync has
        # not created rows for yet: excluded from the baseline so a later
        # pass auto-watches them once the rows appear.
        self._folder_poll_task: Optional[asyncio.Task] = None
        self._folder_membership_baseline: Optional[set[tuple[int, int]]] = None
        self._folder_pending_ids: set[int] = set()

    async def start(self):
        settings = get_settings()
        
        if not settings.telegram.api_id or not settings.telegram.api_hash:
            logger.warning("Telegram API credentials not configured")
            return
        
        for session in settings.telegram.sessions:
            if not session.session_string:
                logger.warning("Skipping empty session")
                continue
            
            worker = TelegramWorker(
                session_string=session.session_string,
                api_id=settings.telegram.api_id,
                api_hash=settings.telegram.api_hash,
                poll_interval=settings.worker.poll_interval_seconds,
                mtproxy_host=settings.telegram.mtproxy_host,
                mtproxy_port=settings.telegram.mtproxy_port,
                mtproxy_secret=settings.telegram.mtproxy_secret,
            )
            self._workers.append(worker)
            
            asyncio.create_task(worker.run())
            logger.info(f"Started worker for session")
        
        self._running = True
        self._sweep_task = asyncio.create_task(self._history_sweep_loop())
        self._folder_poll_task = asyncio.create_task(self._folder_poll_loop())

    async def stop(self):
        self._running = False
        if self._sweep_task is not None:
            self._sweep_task.cancel()
            try:
                await self._sweep_task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                # A broken sweep task must not prevent workers from stopping.
                logger.warning(f"History sweep task failed during stop: {e}")
            self._sweep_task = None
        if self._folder_poll_task is not None:
            self._folder_poll_task.cancel()
            try:
                await self._folder_poll_task
            except asyncio.CancelledError:
                pass
            except Exception as e:
                logger.warning(f"Folder poll task failed during stop: {e}")
            self._folder_poll_task = None
        for worker in self._workers:
            await worker.stop()
        logger.info("All workers stopped")

    def request_sweep_now(self) -> None:
        """Ask for an immediate sweep pass (idempotent, no side effects).

        If a pass is already running, the next one starts right after it; the
        event is consumed by the loop, so repeated clicks never pile up passes.
        """
        self._sweep_now_event.set()

    async def _history_sweep_loop(self):
        """Sweep all watching chats bottom-up, one chat at a time.

        A pass fires on schedule, every history_sweep.interval_hours, or
        immediately on a manual request (request_sweep_now). The schedule wait
        also keeps the first pass clear of the startup catch-up's RPC budget.
        A fully aborted pass retries sooner with a growing backoff (capped);
        any partial or clean pass resets it.
        """
        interval = max(0.01, float(get_settings().history_sweep.interval_hours)) * 3600
        retry_delay = SWEEP_RETRY_DELAY_SECONDS
        wait = interval
        while self._running:
            # Leading wait: a pass fires on schedule (N hours after deploy)
            # or at once when woken manually. After a fully aborted pass
            # `wait` holds the retry backoff instead.
            try:
                await asyncio.wait_for(self._sweep_now_event.wait(), timeout=wait)
                self._sweep_now_event.clear()
                logger.info("History sweep triggered manually")
            except asyncio.TimeoutError:
                pass

            listener = self.get_connected_listener()
            if listener is None:
                await asyncio.sleep(5)
                continue
            if not await listener.wait_ready(timeout=60):
                # Client object exists but is still handshaking; retry shortly.
                await asyncio.sleep(5)
                continue

            try:
                total, aborted = await self._sweep_all_watching_chats(listener)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"History sweep pass failed: {e}")
                total, aborted = 0, 0

            if total > 0 and aborted == total:
                logger.warning(
                    f"History sweep pass aborted for all {total} chats; "
                    f"retrying in {retry_delay}s"
                )
                wait = retry_delay
                retry_delay = min(retry_delay * 2, SWEEP_RETRY_DELAY_MAX_SECONDS)
            else:
                # Partial or clean pass: reset the backoff, next pass on schedule.
                retry_delay = SWEEP_RETRY_DELAY_SECONDS
                wait = interval

    async def _sweep_all_watching_chats(self, listener) -> tuple[int, int]:
        """Sweep every watching chat once. Returns (total, aborted) chats."""
        # Folder membership feeds token scoping: one overview refresh per
        # pass, best-effort (refresh_folders logs failures, keeps old data).
        await refresh_folders()
        user_id = next((w.user_id for w in self._workers if w.get_listener() is listener), None)
        async with get_session_factory()() as session:
            chats = await ChatRepository(session).get_watching_chats(user_id)
        logger.info(f"History sweep pass over {len(chats)} watching chats")

        aborted = 0
        for index, chat in enumerate(chats):
            if not self._running:
                return len(chats), aborted
            try:
                await listener.sweep_history(chat.chat_id)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                # ABORT for this chat only; its checkpoint stays for the next pass.
                logger.warning(f"History sweep aborted for chat {chat.chat_id}: {e}")
                aborted += 1
            if index < len(chats) - 1:
                await asyncio.sleep(SWEEP_CHAT_PAUSE_SECONDS)
        return len(chats), aborted

    async def _folder_poll_loop(self):
        """Folder membership poll: a cycle SEPARATE from the history sweep.

        The FIRST pass fires after a short startup grace (not a full
        interval): it records the baseline and publishes the slice promptly,
        which keeps the restart blind spot small; it never auto-watches
        (ruling). While no baseline exists yet (the first pass has not
        succeeded) the loop retries on the short grace; afterwards passes
        wait folder_poll.interval_seconds. The RPC source is the refresher's
        own (fetch_folders_connected): never the status-checker fallback,
        so the poll cannot spin up a second live client.
        """
        interval = max(0.01, float(get_settings().folder_poll.interval_seconds))
        wait = FOLDER_POLL_FIRST_PASS_DELAY_SECONDS
        while self._running:
            # Leading wait: passes fire on schedule only, unlike the sweep
            # there is no manual wake for the poll.
            try:
                await asyncio.sleep(wait)
            except asyncio.CancelledError:
                raise
            listener = self.get_connected_listener()
            if listener is None:
                await asyncio.sleep(5)
                continue
            if not await listener.wait_ready(timeout=60):
                # Client object exists but is still handshaking; retry shortly.
                await asyncio.sleep(5)
                continue
            await self._poll_folders_once()
            # A pass that recorded the baseline switches to the full
            # interval; a failed first pass (overview/DB error) retries on
            # the short grace instead of idling an interval without a
            # baseline and without a published slice.
            wait = (
                interval
                if self._folder_membership_baseline is not None
                else FOLDER_POLL_FIRST_PASS_DELAY_SECONDS
            )

    async def _poll_folders_once(self) -> None:
        """One folder poll pass: refresh, diff membership, auto-watch new members.

        Failure policy (ruling): any error is logged and the previous
        baseline AND the previously published slice stay in place — one bad
        pass must never break ingest or wipe the ingest gate. The baseline
        advances only after a pass got through the auto-watch write: a
        failed conversion is retried next interval, which is self-limiting
        (a DB down fails the refresh too, before any diffing).
        """
        try:
            overview = await refresh_folders()
            if overview is None:
                logger.warning("Folder poll: no folder overview; keeping previous membership baseline")
                return

            slice_ = await self._build_folder_watch_slice(overview)
            # Publish before diffing: the realtime gate must see the current
            # folders even when this pass auto-watches nothing.
            publish_folder_watch_slice(slice_)

            all_ids = {cid for folder in slice_ for cid in folder["chat_ids"]}
            known_ids = await self._known_chat_ids(all_ids)
            # Chats the dialogs sync has not created rows for yet stay OUT
            # of the baseline (kept pending, warned once per new appearance):
            # when the sync later inserts the row, their pair is still new
            # and the very next pass auto-watches them — discovery via the
            # sync must not swallow the auto-watch.
            unknown_ids = all_ids - known_ids
            fresh_unknown = unknown_ids - self._folder_pending_ids
            if fresh_unknown:
                logger.warning(
                    f"Folder poll: {len(fresh_unknown)} chat(s) not in chats yet (dialogs sync "
                    f"has not seen them); kept pending for a later pass: {sorted(fresh_unknown)}"
                )
            self._folder_pending_ids = unknown_ids

            # Only known chats enter the baseline (see pending above).
            current = {
                (folder["folder_id"], chat_id)
                for folder in slice_
                for chat_id in folder["chat_ids"]
                if chat_id in known_ids
            }
            baseline = self._folder_membership_baseline
            new_pairs = set() if baseline is None else current - baseline

            if baseline is None:
                logger.info(
                    f"Folder poll: baseline recorded ({len(current)} memberships); "
                    "first pass after restart does not auto-watch"
                )
            else:
                watching_folder_ids = {f["folder_id"] for f in slice_ if f["watching"]}
                new_members = {cid for fid, cid in new_pairs if fid in watching_folder_ids}
                if new_members:
                    logger.info(
                        f"Folder poll: {len(new_members)} new member(s) of watching folders: "
                        f"{sorted(new_members)}"
                    )
                    await self._auto_watch_new_members(new_members)

            self._folder_membership_baseline = current
        except Exception as e:
            logger.warning(f"Folder poll pass failed; keeping previous membership baseline: {e}")

    async def _build_folder_watch_slice(self, overview: list[dict]) -> list[dict]:
        """Merge live membership with the stored folder policy.

        chat_ids come from the live overview, watching from the Folder row
        (the refresh upserted rows for every folder in this overview first,
        so a missing row is pathological; it defaults to watched, the same
        "new folders start watched" default the table carries).
        """
        async with get_session_factory()() as session:
            rows = (await session.execute(select(Folder))).scalars().all()
        watching_by_id = {row.folder_id: bool(row.watching) for row in rows}
        return [
            {
                "folder_id": folder["folder_id"],
                "watching": watching_by_id.get(folder["folder_id"], True),
                "chat_ids": list(folder.get("chat_ids") or ()),
            }
            for folder in overview
        ]

    async def _known_chat_ids(self, chat_ids: set[int]) -> set[int]:
        """Subset of chat_ids that already has a chats row (dialogs sync seen it)."""
        if not chat_ids:
            return set()
        async with get_session_factory()() as session:
            rows = await session.execute(select(Chat.chat_id).where(Chat.chat_id.in_(chat_ids)))
        return {row[0] for row in rows.all()}

    async def _auto_watch_new_members(self, chat_ids: set[int]) -> None:
        """chats.watching=True for each new member + the full-history load.

        Same path as the UI watching toggle: an ownerless chat binds to an
        available account (COALESCE — an existing owner is never reassigned),
        then load_history runs with full_history=True (no separate backfill
        strategy). The pass passes only ids that already have a row (unknown
        ones are kept pending and warned there); discovery stays with the
        dialogs sync.
        """
        default_user = self.pick_user_id()
        loads: list[tuple[int, int]] = []
        async with get_session_factory()() as session:
            rows = (
                await session.execute(select(Chat).where(Chat.chat_id.in_(chat_ids)))
            ).scalars().all()
            for chat in sorted(rows, key=lambda c: c.chat_id):
                chat.watching = True
                user_id = chat.user_id if chat.user_id is not None else default_user
                if chat.user_id is None and user_id is not None:
                    chat.user_id = user_id
                if user_id is None:
                    logger.warning(
                        f"Folder poll: watching enabled for chat {chat.chat_id} "
                        "but no account available to own it"
                    )
                    continue
                loads.append((chat.chat_id, user_id))
            await session.commit()

        for chat_id, user_id in loads:
            if not self._running:
                return
            try:
                await self.load_history(chat_id, user_id, full_history=True)
            except Exception as e:
                # One broken load must not stop the others; the sweep covers
                # the chat later anyway (it is watching now).
                logger.warning(f"Folder poll: history load failed for chat {chat_id}: {e}")

    @property
    def is_running(self) -> bool:
        return self._running

    def get_sessions_status(self) -> list[dict]:
        return [
            {
                "session": w.session_string[-4:] if w.session_string else "none",
                "connected": w.is_connected(),
                "user_id": w.user_id
            }
            for w in self._workers
        ]

    def pick_user_id(self) -> Optional[int]:
        """Pick an owning account: any connected worker with known user_id first."""
        for worker in self._workers:
            if worker.is_connected() and worker.user_id:
                return worker.user_id
        for worker in self._workers:
            if worker.user_id:
                return worker.user_id
        return None

    def get_connected_listener(self):
        """Listener of the first connected worker, for on-demand RPC (folders)."""
        for worker in self._workers:
            listener = worker.get_listener()
            if worker.is_connected() and listener is not None:
                return listener
        return None

    async def load_history(self, chat_id: int, user_id: int, full_history: bool = False):
        """Trigger history load for a specific chat.

        full_history=True is the folder poll's auto-watch path (complete
        backfill through the existing loader); the UI toggle keeps the
        default (new messages since the last sync).
        """
        for worker in self._workers:
            if worker.is_connected() and worker.user_id == user_id:
                logger.info(f"Loading history for chat {chat_id} on worker {worker.session_string[-4:]}")
                await worker.load_history_for_chat(chat_id, full_history=full_history)
                return
        logger.warning(f"No connected worker found to load history for chat {chat_id}")
