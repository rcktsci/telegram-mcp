"""H: reconnect() must disconnect the previous TelegramClient.

The old reconnect() just dropped the reference (self._client = None): the old
connection stayed open (leak) and its background task kept running.
"""

import asyncio

import pytest

from src.telegram.client import TelegramListener


class OldClient:
    def __init__(self):
        self.disconnect_calls = 0

    async def disconnect(self):
        self.disconnect_calls += 1


async def test_reconnect_disconnects_previous_client():
    listener = TelegramListener("test-session", 1, "h")
    old_client = OldClient()
    listener._client = old_client
    listener._running = True

    async def fake_start():
        listener._ready = asyncio.Event()
        listener._ready.set()
        listener._history_loaded = asyncio.Event()
        listener._topic_names = {}
        listener._client = OldClient()  # "new" client

    listener.start = fake_start

    await listener.reconnect()

    assert old_client.disconnect_calls == 1, "old client must be disconnected, not just dropped"
    assert listener._client is not old_client


# ---- Reconnect supervisor and honest connection state --------------------
#
# Telethon gives up after 5 failed connection attempts and leaves the client
# object disconnected forever. A dead listener must not pose as connected
# (otherwise the folder fallback never runs and the UI answers 503), and the
# listener must reconnect on its own with exponential backoff instead of
# dying until a container restart.

import src.telegram.client as client_module
import src.telegram.folders as folders_module
import src.runtime as runtime_module
import src.telegram.status as status_module
from src.telegram.worker import TelegramWorker


class _FakeClient:
    def __init__(self, connected: bool):
        self._connected = connected

    def is_connected(self) -> bool:
        return self._connected

    async def disconnect(self):
        pass


def _listener_with(client) -> TelegramListener:
    listener = TelegramListener(
        session_string="session",
        api_id=1,
        api_hash="hash",
        mtproxy_host="proxy",
        mtproxy_port=443,
        mtproxy_secret="secret",
    )
    listener._client = client
    return listener


def test_listener_is_connected_uses_real_state():
    assert _listener_with(_FakeClient(connected=True)).is_connected() is True
    assert _listener_with(_FakeClient(connected=False)).is_connected() is False


def test_listener_without_client_is_not_connected():
    assert _listener_with(None).is_connected() is False


def test_worker_delegates_connection_state_to_listener():
    """A disconnected listener must not block the status-checker fallback."""
    worker = TelegramWorker(session_string="session", api_id=1, api_hash="hash")

    worker._listener = _listener_with(_FakeClient(connected=False))
    assert worker.is_connected() is False

    worker._listener = _listener_with(_FakeClient(connected=True))
    assert worker.is_connected() is True


class _DisconnectedListener:
    """Worker listener that dies between the state check and the RPC."""

    async def get_folder_overview(self):
        raise ConnectionError("Cannot send requests while disconnected")


class _FallbackClient:
    async def get_folder_overview(self):
        return [{"folder_id": 1, "title": "Work", "chat_ids": [10]}]


class _FallbackChecker:
    def __init__(self):
        self.calls = 0

    async def get_first_client(self):
        self.calls += 1
        return _FallbackClient()


async def test_fetch_folders_falls_back_when_worker_listener_drops(monkeypatch):
    checker = _FallbackChecker()

    class _Manager:
        def get_connected_listener(self):
            return _DisconnectedListener()

    monkeypatch.setattr(runtime_module, "get_worker_manager", lambda: _Manager())
    monkeypatch.setattr(status_module, "get_status_checker", lambda: checker)

    folders = await folders_module.fetch_folders()

    assert checker.calls == 1
    assert folders == [{"folder_id": 1, "title": "Work", "chat_ids": [10]}]


async def test_supervisor_backs_off_exponentially():
    listener = _listener_with(_FakeClient(connected=False))
    listener._running = True
    listener._ready = asyncio.Event()
    listener._history_loaded = asyncio.Event()

    sleeps = []

    async def broken_connect():
        pass  # every attempt fails immediately

    async def fake_sleep(delay):
        sleeps.append(delay)
        if len(sleeps) >= 4:
            listener._running = False

    await listener._reconnect_loop(broken_connect, sleep=fake_sleep)

    assert sleeps == [5.0, 10.0, 20.0, 40.0]


async def test_supervisor_resets_backoff_after_long_healthy_connection(monkeypatch):
    """A connection that lived past the max delay restarts the backoff."""
    listener = _listener_with(_FakeClient(connected=False))
    listener._running = True
    listener._ready = asyncio.Event()
    listener._history_loaded = asyncio.Event()

    sleeps = []
    clock = {"now": 0.0}

    def fake_monotonic():
        return clock["now"]

    async def connect_once():
        if not sleeps:
            clock["now"] += client_module.TELEGRAM_RECONNECT_MAX_DELAY_SECONDS
        # else: immediate failure, no time passed

    async def fake_sleep(delay):
        sleeps.append(delay)
        if len(sleeps) >= 2:
            listener._running = False

    monkeypatch.setattr(client_module.time, "monotonic", fake_monotonic)

    await listener._reconnect_loop(connect_once, sleep=fake_sleep)

    # First disconnect after a long-lived connection: 5s again, then 10s.
    assert sleeps == [5.0, 10.0]
