"""Huey event capture via signal handlers."""

from __future__ import annotations

import asyncio
import logging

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


@pytest.mark.asyncio
async def test_full_queue_drop_is_handled_on_consumer_loop(
    huey,
    add_task,
    caplog,
):
    """QueueFull must not escape from the callback scheduled on the loop."""
    queue: asyncio.Queue = asyncio.Queue(maxsize=1)
    queue.put_nowait(object())
    loop = asyncio.get_running_loop()
    unhandled: list[dict] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: unhandled.append(context))
    caplog.set_level(logging.WARNING, logger="z4j.adapter.huey.events")
    capture = install_capture(huey=huey, queue=queue, loop=loop)
    try:
        add_task(1, 2)
        await asyncio.sleep(0.05)
    finally:
        capture.uninstall()
        loop.set_exception_handler(previous_handler)

    assert unhandled == []
    assert "event queue full; dropping" in caplog.text


@pytest.mark.asyncio
async def test_transient_failure_emits_retry_not_terminal_failure():
    huey = MemoryHuey("retry-events", immediate=True)
    attempts = 0

    @huey.task(retries=1)
    def flaky():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient")
        return "ok"

    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    capture = install_capture(
        huey=huey,
        queue=queue,
        loop=asyncio.get_running_loop(),
    )
    try:
        flaky()
        await asyncio.sleep(0.01)
        events = []
        while not queue.empty():
            events.append(queue.get_nowait())
    finally:
        capture.uninstall()

    task_ids = {event.task_id for event in events}
    kinds = [event.kind for event in events]
    assert len(task_ids) == 1
    assert attempts == 2
    assert kinds.count(EventKind.TASK_RETRIED) == 1
    assert EventKind.TASK_FAILED not in kinds
    assert kinds[-1] == EventKind.TASK_SUCCEEDED


@pytest.mark.asyncio
async def test_retrying_cancel_emits_retry_not_terminal_revoke():
    from huey.exceptions import CancelExecution

    huey = MemoryHuey("cancel-retry-events", immediate=True)
    attempts = 0

    @huey.task(retries=0)
    def retrying_cancel():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise CancelExecution(retry=True)
        return "ok"

    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    capture = install_capture(
        huey=huey,
        queue=queue,
        loop=asyncio.get_running_loop(),
    )
    try:
        retrying_cancel()
        await asyncio.sleep(0.01)
        kinds = []
        while not queue.empty():
            kinds.append(queue.get_nowait().kind)
    finally:
        capture.uninstall()

    assert attempts == 2
    assert kinds.count(EventKind.TASK_RETRIED) == 1
    assert EventKind.TASK_REVOKED not in kinds
    assert kinds[-1] == EventKind.TASK_SUCCEEDED


@pytest.mark.asyncio
async def test_exhausted_failure_emits_terminal_failure():
    huey = MemoryHuey("failed-events", immediate=True)

    @huey.task(retries=0)
    def broken():
        raise RuntimeError("terminal")

    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    capture = install_capture(
        huey=huey,
        queue=queue,
        loop=asyncio.get_running_loop(),
    )
    try:
        broken()
        await asyncio.sleep(0.01)
        kinds = []
        while not queue.empty():
            kinds.append(queue.get_nowait().kind)
    finally:
        capture.uninstall()

    assert EventKind.TASK_RETRIED not in kinds
    assert kinds.count(EventKind.TASK_FAILED) == 1


@pytest.mark.asyncio
async def test_received_event_scrubs_secret_without_dropping_benign_args():
    from z4j_core.redaction import RedactionConfig, RedactionEngine

    huey = MemoryHuey("redaction-events", immediate=True)

    @huey.task()
    def payload(value, **kwargs):
        return value, kwargs

    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    capture = install_capture(
        huey=huey,
        queue=queue,
        loop=asyncio.get_running_loop(),
        redaction=RedactionEngine(RedactionConfig()),
    )
    try:
        payload(42, note="keep", password="hunter2")
        await asyncio.sleep(0.01)
        received = None
        while not queue.empty():
            event = queue.get_nowait()
            if event.kind == EventKind.TASK_RECEIVED:
                received = event
                break
    finally:
        capture.uninstall()

    assert received is not None
    assert received.data["args"] == [42]
    assert received.data["kwargs"]["note"] == "keep"
    assert received.data["kwargs"]["password"] != "hunter2"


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
