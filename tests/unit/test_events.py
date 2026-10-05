"""Huey event capture via signal handlers."""

from __future__ import annotations

import asyncio
import logging

import pytest

pytest.importorskip("huey")

import inspect

from huey import MemoryHuey
from huey import signals as huey_signals
from huey.exceptions import CancelExecution
from z4j_core.models.event import EventKind
from z4j_huey import HueyEngineAdapter
from z4j_huey.events import install as install_capture

#: Huey 2.5.3 added SIGNAL_ENQUEUED. Before it an immediately enqueued task has
#: no "received" event; a task parked in the schedule has one on every Huey.
HAS_ENQUEUE_SIGNAL = hasattr(huey_signals, "SIGNAL_ENQUEUED")
#: Huey 2.4.4 let a task raise ``CancelExecution(retry=...)`` itself.
HAS_IN_TASK_CANCEL = "retry" in inspect.signature(CancelExecution.__init__).parameters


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
        assert (EventKind.TASK_RECEIVED in kinds) == HAS_ENQUEUE_SIGNAL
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


if HAS_IN_TASK_CANCEL:

    @pytest.mark.asyncio
    async def test_retrying_cancel_emits_retry_not_terminal_revoke():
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
        # Scheduled an hour out, so the task is parked rather than run and the
        # "received" event exists on every Huey, including the releases that
        # have no enqueue signal.
        payload.schedule(
            args=(42,),
            kwargs={"note": "keep", "password": "hunter2"},
            delay=3600,
        )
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


def _capture_for(huey):
    from z4j_huey.events.capture import HueyEventCapture

    loop = asyncio.new_event_loop()
    loop.close()
    return HueyEventCapture(queue=asyncio.Queue(), loop=loop, huey=huey)


def test_the_signal_table_is_the_reviewed_mapping() -> None:
    """Changing what a Huey signal means to the brain is a deliberate edit here."""
    from z4j_huey.events.capture import SIGNAL_RULES

    assert {name: (rule.kind, rule.ends_attempt) for name, rule in SIGNAL_RULES.items()} == {
        "SIGNAL_ENQUEUED": (EventKind.TASK_RECEIVED, False),
        "SIGNAL_SCHEDULED": (EventKind.TASK_RECEIVED, False),
        "SIGNAL_EXECUTING": (EventKind.TASK_STARTED, False),
        "SIGNAL_COMPLETE": (EventKind.TASK_SUCCEEDED, False),
        "SIGNAL_ERROR": (EventKind.TASK_FAILED, True),
        "SIGNAL_RETRYING": (EventKind.TASK_RETRIED, False),
        "SIGNAL_REVOKED": (EventKind.TASK_REVOKED, False),
        "SIGNAL_CANCELED": (EventKind.TASK_REVOKED, True),
        "SIGNAL_INTERRUPTED": (EventKind.TASK_FAILED, False),
        "SIGNAL_EXPIRED": (EventKind.TASK_FAILED, False),
        "SIGNAL_LOCKED": (EventKind.TASK_REVOKED, True),
        "SIGNAL_TIMEOUT": (EventKind.TASK_FAILED, True),
        "SIGNAL_RATE_LIMITED": (EventKind.TASK_REVOKED, True),
    }
    assert {name: rule.reason for name, rule in SIGNAL_RULES.items() if rule.reason} == {
        "SIGNAL_TIMEOUT": "timeout",
        "SIGNAL_RATE_LIMITED": "rate_limited",
    }


def test_an_attempt_ending_signal_is_terminal_only_when_no_retry_follows() -> None:
    """RM1 + huey:44: an attempt-ending signal emits NOTHING (None) when the task
    will retry -- huey re-enqueues and fires SIGNAL_RETRYING (TASK_RETRIED)
    itself, so a terminal event here would close the lifecycle before the retry
    and a TASK_RETRIED here would double-count it. With no retries left it is
    the terminal event that closes the STARTED task. The same rule serves the
    Huey 2 signals and the two Huey 3 added."""
    from types import SimpleNamespace

    from z4j_huey.events.capture import SIGNAL_RULES

    capture = _capture_for(MemoryHuey("rule-test"))
    ending = {name: rule for name, rule in SIGNAL_RULES.items() if rule.ends_attempt}
    assert set(ending) == {
        "SIGNAL_ERROR",
        "SIGNAL_CANCELED",
        "SIGNAL_LOCKED",
        "SIGNAL_TIMEOUT",
        "SIGNAL_RATE_LIMITED",
    }
    for name, rule in ending.items():
        # Retries remain -> emit nothing (SIGNAL_RETRYING owns the single retry).
        assert capture._event_kind(name, rule, SimpleNamespace(retries=2)) is None, name
        assert capture._event_kind(name, rule, SimpleNamespace(retries=1)) is None, name
        # No retries -> the terminal kind.
        assert capture._event_kind(name, rule, SimpleNamespace(retries=0)) == rule.kind, name
        # A missing / None retries attribute is treated as terminal.
        assert capture._event_kind(name, rule, SimpleNamespace(retries=None)) == rule.kind, name
        assert capture._event_kind(name, rule, SimpleNamespace()) == rule.kind, name

    # Every other signal maps unconditionally, whatever the retry counter says.
    for name, rule in SIGNAL_RULES.items():
        if not rule.ends_attempt:
            assert capture._event_kind(name, rule, SimpleNamespace(retries=5)) == rule.kind, name


def test_a_cancel_raised_by_a_pre_execute_hook_is_recognised_by_its_traceback() -> None:
    from huey.exceptions import CancelExecution
    from z4j_huey.events.capture import _canceled_by_pre_execute_hook

    huey = MemoryHuey("hook-test")

    @huey.pre_execute()
    def veto(task):
        raise CancelExecution

    try:
        huey._run_pre_execute(object())
    except CancelExecution:
        assert _canceled_by_pre_execute_hook(huey) is True

    # The same exception raised by the task body did not pass the hook runner.
    def task_body():
        raise CancelExecution

    try:
        task_body()
    except CancelExecution:
        assert _canceled_by_pre_execute_hook(huey) is False

    # No exception being handled, or a Huey without the hook runner: False,
    # which leaves the retry counter in charge.
    assert _canceled_by_pre_execute_hook(huey) is False
    assert _canceled_by_pre_execute_hook(object()) is False


@pytest.mark.asyncio
async def test_handlers_accept_arguments_a_future_signal_might_pass(huey):
    """Huey 2 lets a receiver's TypeError escape into its execute path."""
    from huey import signals

    queue: asyncio.Queue = asyncio.Queue(maxsize=10)
    capture = install_capture(huey=huey, queue=queue, loop=asyncio.get_running_loop())
    try:
        task = type("probe", (), {"id": "t1", "name": "probe", "retries": 0})()
        huey._emit(signals.SIGNAL_ERROR, task, ValueError("boom"), "extra", detail=1)
        huey._emit(signals.SIGNAL_COMPLETE, task, "extra")
        await asyncio.sleep(0.01)
        events = [queue.get_nowait() for _ in range(queue.qsize())]
    finally:
        capture.uninstall()

    assert [event.kind for event in events] == [
        EventKind.TASK_FAILED,
        EventKind.TASK_SUCCEEDED,
    ]
    assert events[0].data["exception"] == "ValueError: boom"
    assert "reason" not in events[0].data
