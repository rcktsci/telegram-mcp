import asyncio
import logging
from typing import Optional

from sqlalchemy import case, func, select

from src.config import get_settings
from src.db import Chat, ChatRepository, Folder, get_session_factory
from src.telegram.folders import (
    publish_folder_watch_slice,
    reconcile_folder_watching,
    refresh_folders,
)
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
# first pass runs, the smaller the restart blind spot: the durable diff
# (prior chats.in_folders membership) auto-watches chats that joined
# watching folders while the service was down. While no pass has run yet
# the loop keeps retrying on this grace.
FOLDER_POLL_FIRST_PASS_DELAY_SECONDS = 5


class WorkerManager:
    def __init__(self):
        self.settings = get_settings()
        self._workers: list[TelegramWorker] = []
        self._running = False
        self._sweep_task: Optional[asyncio.Task] = None
        self._sweep_now_event = asyncio.Event()
        # Folder poll: its own task plus bookkeeping for the pass. The diff
        # basis is DURABLE (chats.in_folders read before refresh overwrites
        # it), so resetting this in-memory baseline on a restart is
        # harmless — it only mirrors what the last pass saw. Pending ids
        # are folder members the dialogs sync has not created rows for
        # yet: they are warned about once per appearance and retried (or
        # discovered through the listener) on a later pass.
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
        # Watching derives from tokens: reconcile BEFORE the refresh, so a
        # stale watching=True row of a token-less folder (migration 019
        # leaves legacy rows untouched) cannot have its members materialized
        # through this pass — same head-of-pass order as the folder poll and
        # the startup prime. Folder membership then feeds token scoping: one
        # overview refresh per pass, best-effort (refresh_folders logs
        # failures, keeps old data).
        await reconcile_folder_watching()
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
        interval): it publishes the slice promptly and runs the durable
        diff against the stored chats.in_folders state, so chats that
        joined watching folders while the service was down are watched by
        the first pass (restart blind spot stays small). While no pass has
        succeeded yet the loop retries on the short grace; afterwards
        passes wait folder_poll.interval_seconds. The RPC source is the
        refresher's own (fetch_folders_connected): never the
        status-checker fallback, so the poll cannot spin up a second live
        client.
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
            # A succeeded pass switches to the full interval; a failed one
            # (overview/DB error) retries on the short grace instead of
            # idling an interval without a published slice.
            wait = (
                interval
                if self._folder_membership_baseline is not None
                else FOLDER_POLL_FIRST_PASS_DELAY_SECONDS
            )

    async def _read_prior_folder_state(self) -> tuple[dict[int, set[int]], set[int]]:
        """Durable prior membership, read BEFORE refresh_folders overwrites it.

        chats.in_folders is the persisted "who was in which folder" state
        of the previous pass — it survives restarts, an in-memory baseline
        does not. Returns chat_id -> folder ids for every chat with a
        non-empty list, plus the watching folder ids from the policy table
        (a folder id is watching only when its stored row says so).
        Together they decide whether a watching-folder member is a genuine
        addition (never was a member of a watching folder) or a
        long-standing member the first poll after a restart must leave
        alone (no mass auto-watch).
        """
        async with get_session_factory()() as session:
            # jsonb_typeof guard (precedent: the token-resolve SQL in
            # src/mcp/auth.py): a scalar/corrupt in_folders cell would make
            # jsonb_array_length raise and kill EVERY poll pass (slice,
            # materialization, discovery, durable diff) until manual repair.
            # Non-array (incl. NULL) degrades to length 0 = no membership.
            array_length = case(
                (func.jsonb_typeof(Chat.in_folders) == "array", func.jsonb_array_length(Chat.in_folders)),
                else_=0,
            )
            rows = (
                await session.execute(
                    select(Chat.chat_id, Chat.in_folders).where(array_length > 0)
                )
            ).all()
            folder_rows = (await session.execute(select(Folder))).scalars().all()
        prior_membership = {chat_id: set(fids) for chat_id, fids in rows}
        watching_ids = {row.folder_id for row in folder_rows if row.watching}
        return prior_membership, watching_ids

    async def _poll_folders_once(self) -> None:
        """One folder poll pass: durable diff, targeted discovery, auto-watch.

        Failure policy (ruling): any error is logged and the previously
        published slice stays in place — one bad pass must never break
        ingest. The diff basis is DURABLE: chats.in_folders as stored
        before this pass's refresh, not an in-memory baseline. A chat that
        is a member of a watching folder now but was NOT a member of any
        watching folder before (including across a restart) is a genuine
        addition -> owner-bound auto-watch + full-history load. Everything
        else about the pass's writes belongs to refresh_folders, which
        materializes chats.watching for every watching-folder member.
        """
        try:
            # Watching derives from tokens (design 2026-12-03): reconcile
            # the flags BEFORE prior state is read and the slice is built,
            # so this pass diffs and publishes the fresh watching state.
            await reconcile_folder_watching()
            prior_membership, prior_watching_ids = await self._read_prior_folder_state()

            overview = await refresh_folders()
            if overview is None:
                logger.warning("Folder poll: no folder overview; keeping previous state")
                return

            slice_ = await self._build_folder_watch_slice(overview)
            # Publish before diffing: the realtime gate must see the current
            # folders even when this pass auto-watches nothing.
            publish_folder_watch_slice(slice_)

            all_ids = {cid for folder in slice_ for cid in folder["chat_ids"]}
            known_ids = await self._known_chat_ids(all_ids)
            unknown_ids = all_ids - known_ids
            fresh_unknown = unknown_ids - self._folder_pending_ids
            if fresh_unknown:
                logger.warning(
                    f"Folder poll: {len(fresh_unknown)} chat(s) not in chats yet (dialogs sync "
                    f"has not seen them); kept pending for a later pass: {sorted(fresh_unknown)}"
                )
            # Targeted discovery (ruling): members of WATCHING folders are
            # resolved through the listener right here — waiting for the
            # dialogs sync would stall their watching for up to a full sync
            # cycle (~4h). Every still-unknown id is retried each pass; the
            # WARNING above stays throttled to first appearances. Muted-
            # folder members keep waiting for the sync.
            discovery_ids = {
                cid
                for folder in slice_
                if folder["watching"]
                for cid in folder["chat_ids"]
                if cid in unknown_ids
            }
            discovered_ids = await self._discover_unknown_chats(discovery_ids)
            known_ids |= discovered_ids

            # Genuine additions: watching-folder members that are known and
            # were NOT members of a watching folder before this pass. A chat
            # already living in a watching folder's stored membership (its
            # in_folders survived the restart) is a long-standing member:
            # refresh_folders materialized its flag, no reload is queued.
            additions = {
                cid
                for folder in slice_
                if folder["watching"]
                for cid in folder["chat_ids"]
                if cid in known_ids
                and not (prior_membership.get(cid, set()) & prior_watching_ids)
            }
            if additions:
                logger.info(
                    f"Folder poll: {len(additions)} new watcher(s) (genuinely new to watching "
                    f"folders): {sorted(additions)}"
                )
                await self._auto_watch_new_members(additions)

            # Observability baseline of the pairs this pass saw (decisions
            # above use the durable DB state, so losing it on a restart is
            # harmless).
            self._folder_membership_baseline = {
                (folder["folder_id"], chat_id)
                for folder in slice_
                for chat_id in folder["chat_ids"]
                if chat_id in known_ids
            }
            # Discovered ids have rows now; only unresolved unknowns stay
            # pending (their fresh-unknown warning fired once).
            self._folder_pending_ids = unknown_ids - discovered_ids
        except Exception as e:
            logger.warning(f"Folder poll pass failed; keeping previous state: {e}")

    async def _build_folder_watch_slice(self, overview: list[dict]) -> list[dict]:
        """Merge live membership with the stored folder policy.

        chat_ids come from the live overview, watching from the Folder row
        (the refresh upserted rows for every folder in this overview first,
        so a missing row is pathological; it counts as muted — watching is
        token-derived, and a folder without a reconciled row behind it
        never gates ingest).
        """
        async with get_session_factory()() as session:
            rows = (await session.execute(select(Folder))).scalars().all()
        watching_by_id = {row.folder_id: bool(row.watching) for row in rows}
        return [
            {
                "folder_id": folder["folder_id"],
                "watching": watching_by_id.get(folder["folder_id"], False),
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

    async def _discover_unknown_chats(self, chat_ids: set[int]) -> set[int]:
        """Resolve unknown watching-folder members via the listener (get_entity).

        Targeted discovery (ruling): upserts a chats row per resolved id —
        title/is_group/is_private best-effort, owner bound like the
        dialogs sync stamps its rows (INSERT only, never reassigned) — and
        returns the ids that now have a row, so the pass treats them as
        known and runs the normal auto-watch logic on them in the same
        pass. Unresolved ids return nothing: they stay pending and are
        retried next pass.
        """
        if not chat_ids:
            return set()
        listener = self.get_connected_listener()
        resolver = getattr(listener, "resolve_entity", None) if listener else None
        if resolver is None:
            return set()
        discovered: dict[int, dict] = {}
        for chat_id in sorted(chat_ids):
            try:
                info = await resolver(chat_id)
            except Exception as e:
                logger.warning(f"Folder poll: resolve_entity({chat_id}) failed: {e}")
                continue
            if info and info.get("chat_id") is not None:
                discovered[chat_id] = info
        if not discovered:
            return set()
        async with get_session_factory()() as session:
            await ChatRepository(session).upsert_chats(
                list(discovered.values()),
                watching=False,
                user_id=self.pick_user_id(),
            )
        logger.info(
            f"Folder poll: discovered {len(discovered)} chat(s) via listener: {sorted(discovered)}"
        )
        return set(discovered)

    async def _auto_watch_new_members(self, chat_ids: set[int]) -> None:
        """chats.watching=True for each addition + the full-history load.

        Same path as the UI watching toggle: an ownerless chat binds to an
        available account (COALESCE — an existing owner is never reassigned),
        then load_history runs with full_history=True (no separate backfill
        strategy). The pass passes only ids that have a row at this point —
        unknown ones were either discovered through the listener or are
        kept pending and warned; discovery through the dialogs sync ends
        here on a later pass too. Consecutive loads take the sweep-style
        pause (ruling): a batch onboarding (folder reshuffle, downtime
        catch-up) must not spend the RPC budget in one burst.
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

        for index, (chat_id, user_id) in enumerate(loads):
            if not self._running:
                return
            if index > 0:
                await asyncio.sleep(SWEEP_CHAT_PAUSE_SECONDS)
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
