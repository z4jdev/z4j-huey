"""Huey event capture via signal handlers."""

from __future__ import annotations

import asyncio

import pytest

pytest.importorskip("huey")

from huey import MemoryHuey
from z4j_core.models.event import EventKind
from z4j_huey import HueyEngineAdapter
from z4j_huey.events import install as install_capture


@pytest.fixture
def huey_with_task():
    """Returns ``(huey_instance, add_wrapped_callable)`` - the
    decorator-returned callable is what fires huey signals on
    invocation. Looking up the entry from ``_registry`` gives the
    underlying Task class which doesn't trigger signals when called.
    """
    inst = MemoryHuey("evt-test", immediate=True)

    @inst.task()
    def add(x, y):
        return x + y

    return inst, add


@pytest.fixture
def huey(huey_with_task):
    return huey_with_task[0]


@pytest.fixture
def add_task(huey_with_task):
    return huey_with_task[1]


@pytest.mark.asyncio
async def test_signal_handler_emits_complete_event(huey, add_task):
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    loop = asyncio.get_running_loop()
    capture = install_capture(huey=huey, queue=queue, loop=loop)
    try:
        # Trigger via the decorator-wrapped callable so signals fire.
        add_task(1, 2)
        # Allow the signal handler thread → loop hop to drain.
        await asyncio.sleep(0.05)
        kinds: list[EventKind] = []
        while not queue.empty():
            evt = queue.get_nowait()
            kinds.append(evt.kind)
        assert kinds, "no events captured"
        assert EventKind.TASK_SUCCEEDED in kinds
        assert EventKind.TASK_RECEIVED in kinds
    finally:
        capture.uninstall()


@pytest.mark.asyncio
async def test_uninstall_is_idempotent(huey):
    queue: asyncio.Queue = asyncio.Queue(maxsize=10)
    loop = asyncio.get_running_loop()
    capture = install_capture(huey=huey, queue=queue, loop=loop)
    capture.uninstall()
    # Second call must not raise.
    capture.uninstall()


@pytest.mark.asyncio
async def test_uninstall_actually_removes_handlers(huey, add_task):
    # REGRESSION (fleet-sweep B3): uninstall poked a nonexistent
    # ``_signal._signals`` dict and removed NOTHING, so signal handlers
    # leaked -- events kept firing after teardown and a reconnect
    # accumulated duplicates. Assert teardown truly disconnects.
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    loop = asyncio.get_running_loop()
    capture = install_capture(huey=huey, queue=queue, loop=loop)
    add_task(1, 2)
    await asyncio.sleep(0.05)
    assert not queue.empty(), "install should have captured events"
    while not queue.empty():
        queue.get_nowait()

    capture.uninstall()
    add_task(3, 4)
    await asyncio.sleep(0.05)
    assert queue.empty(), "uninstall left handlers connected (signal leak)"


@pytest.mark.asyncio
async def test_engine_connect_signals_round_trip(huey, add_task):
    adapter = HueyEngineAdapter(huey=huey)
    adapter.connect_signals(asyncio.get_running_loop())
    add_task(3, 4)
    await asyncio.sleep(0.05)

    async def _take_one():
        async for evt in adapter.subscribe_events():
            return evt
        return None

    evt = await asyncio.wait_for(_take_one(), timeout=1.0)
    assert evt.engine == "huey"
    adapter.disconnect_signals()


def test_locked_event_kind_retries_vs_terminal_rm1() -> None:
    """RM1 + huey:44: SIGNAL_LOCKED emits NOTHING (None) when the task will retry
    -- huey re-enqueues and fires SIGNAL_RETRYING (TASK_RETRIED) itself, so
    emitting TASK_RETRIED here too would double-count the retry. With no retries
    left it is the terminal TASK_REVOKED (closing the STARTED ghost). A static
    SIGNAL_LOCKED -> TASK_REVOKED mapping would instead emit a post-terminal
    revoked before the retry."""
    from types import SimpleNamespace

    from z4j_huey.events.capture import _locked_event_kind

    # Retries remain -> emit nothing (SIGNAL_RETRYING owns the single retry).
    assert _locked_event_kind(SimpleNamespace(retries=2)) is None
    assert _locked_event_kind(SimpleNamespace(retries=1)) is None
    # No retries -> terminal revoked.
    assert _locked_event_kind(SimpleNamespace(retries=0)) == EventKind.TASK_REVOKED
    # A missing / None retries attribute is treated as terminal.
    assert _locked_event_kind(SimpleNamespace(retries=None)) == EventKind.TASK_REVOKED
    assert _locked_event_kind(SimpleNamespace()) == EventKind.TASK_REVOKED
