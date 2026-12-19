"""Real-consumer lifecycle gate for z4j-huey, valid on every supported Huey major.

Every test here runs a real ``huey.consumer.Consumer`` (one worker thread and
the scheduler thread) against a real storage, with the adapter's signal capture
installed exactly as the agent installs it, and asserts the EXACT sequence of
z4j events each task produced. The module is the executable form of two claims:

- one task attempt yields at most one of {TASK_RETRIED, terminal event}, and a
  task that stops running yields exactly one terminal event;
- that holds on Huey 2 and on Huey 3, including for the two signals only
  Huey 3 emits (``SIGNAL_TIMEOUT`` and ``SIGNAL_RATE_LIMITED``).

Storage follows the suite's convention: ``Z4J_HUEY_TEST_REDIS_URL`` selects a
real Redis (the gate's integration lane sets it); without it the consumer
drains Huey's in-memory storage, which still pickles every message through the
registry and serializer.

Nothing here skips. A case that needs something only some Huey releases have
(the Huey 3 signals, ``CancelExecution`` raised inside a task, the enqueue
signal) is defined or asserted by detecting that feature, and
``test_the_conditional_cases_track_the_installed_huey`` fails if the detection
ever stops matching the installed release. The gate runs this module on the
declared Huey floor and on Huey 3 (``scripts/ci-local.sh``, the Huey block of
the ``adapterfloors`` lane) as well as on the locked release.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import signal
import time
import uuid
from collections.abc import Callable
from datetime import datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

pytest.importorskip("huey")

pytestmark = pytest.mark.integration

from huey import CancelExecution, MemoryHuey, RedisHuey, RetryTask  # noqa: E402
from huey import signals as huey_signals  # noqa: E402
from z4j_bare.buffer import BufferStore  # noqa: E402
from z4j_bare.dispatcher import CommandDispatcher  # noqa: E402
from z4j_core.models import Event  # noqa: E402
from z4j_core.models.event import EventKind  # noqa: E402
from z4j_core.transport.frames import CommandFrame, CommandPayload  # noqa: E402
from z4j_huey import HueyEngineAdapter  # noqa: E402

HUEY_VERSION = tuple(int(part) for part in version("huey").split(".")[:3])
HAS_TIMEOUT_SIGNAL = hasattr(huey_signals, "SIGNAL_TIMEOUT")
HAS_RATE_LIMIT_SIGNAL = hasattr(huey_signals, "SIGNAL_RATE_LIMITED")
HAS_ENQUEUE_SIGNAL = hasattr(huey_signals, "SIGNAL_ENQUEUED")
#: Huey 2.4.4 let a task raise ``CancelExecution(retry=...)`` itself. Before it
#: only a pre-execute hook could cancel, and the exception took no argument.
HAS_IN_TASK_CANCEL = "retry" in inspect.signature(CancelExecution.__init__).parameters

RECEIVED = EventKind.TASK_RECEIVED
STARTED = EventKind.TASK_STARTED
SUCCEEDED = EventKind.TASK_SUCCEEDED
FAILED = EventKind.TASK_FAILED
RETRIED = EventKind.TASK_RETRIED
REVOKED = EventKind.TASK_REVOKED
TERMINAL = frozenset({SUCCEEDED, FAILED, REVOKED})

#: What an enqueue contributes to a lifecycle. Huey gained SIGNAL_ENQUEUED in
#: 2.5.3. Before it an immediately enqueued task has no "received" event: its
#: first event is "started", and its arguments (carried by "received") are not
#: captured. A task parked in the schedule is still "received" on every Huey.
ON_ENQUEUE = [RECEIVED] if HAS_ENQUEUE_SIGNAL else []


class Rig:
    """One Huey instance, its adapter, a real consumer and the captured events."""

    def __init__(self, huey: Any) -> None:
        self.huey = huey
        self.adapter = HueyEngineAdapter(huey=huey)
        self.adapter.connect_signals(asyncio.get_running_loop())
        self.events: list[Event] = []
        self._consumer: Any = None
        self._pump = asyncio.ensure_future(self._drain())

        @huey.task(name="z4j_gate_marker")
        def _marker() -> str:
            return "drained"

        self._marker = _marker

    async def _drain(self) -> None:
        async for event in self.adapter.subscribe_events():
            self.events.append(event)

    def start(self, *, periodic: bool = False) -> None:
        """Start the real consumer: one worker thread and the scheduler thread."""
        consumer = self.huey.create_consumer(
            workers=1,
            periodic=periodic,
            initial_delay=0.01,
            backoff=1.0,
            max_delay=0.02,
            scheduler_interval=1,
            check_worker_health=False,
        )
        # Consumer.start() installs the process signal handlers a standalone
        # consumer wants. The test process keeps its own.
        names = ("SIGINT", "SIGTERM", "SIGHUP")
        saved = {
            number: signal.getsignal(number)
            for number in (getattr(signal, name, None) for name in names)
            if number is not None
        }
        try:
            consumer.start()
        finally:
            for number, handler in saved.items():
                signal.signal(number, handler)
        self._consumer = consumer

    async def aclose(self) -> None:
        consumer, self._consumer = self._consumer, None
        if consumer is not None:
            consumer.stop_flag.set()
            threads = [thread for _, thread in consumer.worker_threads] + [consumer.scheduler]
            for thread in threads:
                await asyncio.to_thread(thread.join, 10)
            alive = [thread.name for thread in threads if thread.is_alive()]
            assert not alive, f"consumer threads did not stop: {alive}"
        self._pump.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._pump
        self.adapter.disconnect_signals()
        with contextlib.suppress(Exception):
            self.huey.flush()
        # A Redis-backed instance owns a connection pool; release its sockets.
        pool = getattr(self.huey.storage, "pool", None)
        if pool is not None:
            pool.disconnect()

    async def until(self, condition: Callable[[], bool], what: str, within: float = 20.0) -> None:
        deadline = time.monotonic() + within
        while not condition():
            if time.monotonic() > deadline:
                seen = [(event.task_id[:8], event.kind.value) for event in self.events]
                raise AssertionError(f"timed out waiting for {what}; events so far: {seen}")
            await asyncio.sleep(0.01)

    async def drained(self) -> None:
        """Return once every signal the worker emitted before now is captured.

        A marker task is enqueued behind whatever the single worker is doing.
        The worker emits a task's signals synchronously and in order, so the
        marker's success proves nothing for an earlier task is still to come.
        """
        marker = self._marker()
        await self.until(
            lambda: any(
                event.task_id == marker.id and event.kind == SUCCEEDED for event in self.events
            ),
            "the drain marker",
        )

    async def finished(self, task_id: str) -> None:
        """Wait for a terminal event for ``task_id``, then for the worker to drain."""
        await self.until(
            lambda: any(
                event.task_id == task_id and event.kind in TERMINAL for event in self.events
            ),
            f"a terminal event for {task_id}",
        )
        await self.drained()

    def lifecycle(self, task_id: str) -> list[EventKind]:
        return [event.kind for event in self.events if event.task_id == task_id]

    def only(self, task_id: str, kind: EventKind) -> Event:
        matches = [
            event for event in self.events if event.task_id == task_id and event.kind == kind
        ]
        assert len(matches) == 1, f"expected one {kind.value} for {task_id}, saw {len(matches)}"
        return matches[0]


def _make_huey() -> Any:
    name = f"z4jgate{uuid.uuid4().hex[:16]}"
    url = os.environ.get("Z4J_HUEY_TEST_REDIS_URL")
    if url:
        return RedisHuey(name, url=url)
    return MemoryHuey(name)


@pytest_asyncio.fixture
async def rig():
    instance = Rig(_make_huey())
    try:
        yield instance
    finally:
        await instance.aclose()


def _assert_one_terminal(rig: Rig, task_id: str) -> None:
    kinds = rig.lifecycle(task_id)
    terminals = [kind for kind in kinds if kind in TERMINAL]
    assert len(terminals) == 1, f"{task_id} has {len(terminals)} terminal events: {kinds}"
    assert kinds[-1] in TERMINAL, f"events followed the terminal one: {kinds}"


# ---------------------------------------------------------------------------
# The lifecycle every Huey major shares
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_task_that_succeeds(rig: Rig) -> None:
    @rig.huey.task()
    def add(left: int, right: int) -> int:
        return left + right

    rig.start()
    result = add(2, 3)
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, STARTED, SUCCEEDED]
    _assert_one_terminal(rig, result.id)
    started = rig.only(result.id, STARTED)
    assert started.data["task_name"] == "add"
    assert started.engine == "huey"
    if HAS_ENQUEUE_SIGNAL:
        received = rig.only(result.id, RECEIVED)
        assert received.data["task_name"] == "add"
        assert received.data["args"] == [2, 3]
        assert received.data["kwargs"] == {}


@pytest.mark.asyncio
async def test_a_task_that_fails_retries_then_succeeds(rig: Rig) -> None:
    attempts: list[int] = []

    @rig.huey.task(retries=1)
    def flaky() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("first attempt fails")
        return "recovered"

    rig.start()
    result = flaky()
    await rig.finished(result.id)

    # Attempt 1 ends in the retry alone (no failure event); attempt 2 succeeds.
    assert rig.lifecycle(result.id) == [
        *ON_ENQUEUE,
        STARTED,
        RETRIED,
        *ON_ENQUEUE,
        STARTED,
        SUCCEEDED,
    ]
    assert len(attempts) == 2
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_task_that_exhausts_its_retries(rig: Rig) -> None:
    attempts: list[int] = []

    @rig.huey.task(retries=2)
    def doomed() -> None:
        attempts.append(1)
        raise RuntimeError(f"attempt {len(attempts)} fails")

    rig.start()
    result = doomed()
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [
        *ON_ENQUEUE,
        STARTED,
        RETRIED,
        *ON_ENQUEUE,
        STARTED,
        RETRIED,
        *ON_ENQUEUE,
        STARTED,
        FAILED,
    ]
    assert len(attempts) == 3
    _assert_one_terminal(rig, result.id)
    assert rig.only(result.id, FAILED).data["exception"] == "RuntimeError: attempt 3 fails"

    # The agent does not decode stored results; state comes from events.
    reconciled = await rig.adapter.reconcile_task(result.id)
    assert reconciled.result["engine_state"] == "unknown"


@pytest.mark.asyncio
async def test_a_task_revoked_before_it_runs_never_starts(rig: Rig) -> None:
    ran: list[int] = []

    @rig.huey.task()
    def never() -> None:
        ran.append(1)

    result = never()  # queued: no consumer is running yet
    canceled = await rig.adapter.cancel_task(result.id)
    assert canceled.status == "success"
    assert canceled.result == {"task_id": result.id, "revoked": True, "pending_only": True}

    rig.start()
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, REVOKED]
    assert ran == []
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_task_that_raises_retry_task(rig: Rig) -> None:
    attempts: list[int] = []

    @rig.huey.task()
    def asks_again() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise RetryTask("not yet")
        return "now"

    rig.start()
    result = asks_again()
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [
        *ON_ENQUEUE,
        STARTED,
        RETRIED,
        *ON_ENQUEUE,
        STARTED,
        SUCCEEDED,
    ]
    _assert_one_terminal(rig, result.id)


if HAS_IN_TASK_CANCEL:

    @pytest.mark.asyncio
    async def test_a_task_that_cancels_itself_for_good(rig: Rig) -> None:
        @rig.huey.task(retries=3)
        def gives_up() -> None:
            raise CancelExecution(retry=False)

        rig.start()
        result = gives_up()
        await rig.finished(result.id)

        assert rig.lifecycle(result.id) == [*ON_ENQUEUE, STARTED, REVOKED]
        _assert_one_terminal(rig, result.id)

    @pytest.mark.asyncio
    async def test_a_task_that_cancels_itself_and_asks_for_a_retry(rig: Rig) -> None:
        attempts: list[int] = []

        @rig.huey.task()
        def tries_later() -> str:
            attempts.append(1)
            if len(attempts) == 1:
                raise CancelExecution(retry=True)
            return "done"

        rig.start()
        result = tries_later()
        await rig.finished(result.id)

        assert rig.lifecycle(result.id) == [
            *ON_ENQUEUE,
            STARTED,
            RETRIED,
            *ON_ENQUEUE,
            STARTED,
            SUCCEEDED,
        ]
        _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_pre_execute_hook_cancel_is_final_even_with_retries_left(rig: Rig) -> None:
    """Huey drops a task its pre-execute hook cancels, whatever its retries say.

    No SIGNAL_RETRYING follows, so reading the retry counter alone would leave
    this task started and never finished.
    """
    ran: list[int] = []

    @rig.huey.task(retries=3)
    def vetoed() -> None:
        ran.append(1)

    @rig.huey.pre_execute()
    def veto(task: Any) -> None:
        if task.name == "vetoed":
            raise CancelExecution

    rig.start()
    result = vetoed()
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, STARTED, REVOKED]
    assert ran == []
    assert rig.huey.pending_count() == 0
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_contended_lock_without_retries_is_revoked(rig: Rig) -> None:
    ran: list[int] = []
    lock = rig.huey.lock_task("z4j-gate-lock")

    @rig.huey.task()
    @lock
    def guarded() -> None:
        ran.append(1)

    rig.start()
    with lock:
        result = guarded()
        await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, STARTED, REVOKED]
    assert ran == []
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_contended_lock_with_a_retry_left_is_retried_first(rig: Rig) -> None:
    lock = rig.huey.lock_task("z4j-gate-lock-retry")

    @rig.huey.task(retries=1)
    @lock
    def guarded() -> None:
        return None

    rig.start()
    with lock:
        result = guarded()
        await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [
        *ON_ENQUEUE,
        STARTED,
        RETRIED,
        *ON_ENQUEUE,
        STARTED,
        REVOKED,
    ]
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_task_that_expired_before_a_worker_reached_it(rig: Rig) -> None:
    ran: list[int] = []

    @rig.huey.task()
    def stale() -> None:
        ran.append(1)

    rig.start()
    result = rig.huey.enqueue(stale.s(expires=datetime(2001, 1, 1)))
    await rig.finished(result.id)

    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, FAILED]
    assert ran == []
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_delayed_task_is_received_scheduled_then_runs(rig: Rig) -> None:
    @rig.huey.task()
    def later(value: int) -> int:
        return value

    rig.start()
    result = later.schedule((7,), delay=1)
    await rig.finished(result.id)

    # Enqueued by the caller, parked in the schedule by the worker, enqueued
    # again by the scheduler when due: three receipts, one run, one terminal.
    assert rig.lifecycle(result.id) == [
        *ON_ENQUEUE,
        RECEIVED,
        *ON_ENQUEUE,
        STARTED,
        SUCCEEDED,
    ]
    _assert_one_terminal(rig, result.id)


@pytest.mark.asyncio
async def test_a_periodic_task_run_by_the_scheduler(rig: Rig) -> None:
    from huey import crontab

    @rig.huey.periodic_task(crontab())
    def heartbeat() -> str:
        return "beat"

    rig.start(periodic=True)
    await rig.until(
        lambda: any(
            event.data.get("task_name") == "heartbeat" and event.kind == SUCCEEDED
            for event in rig.events
        ),
        "the periodic task's first run",
    )
    await rig.drained()

    runs = {event.task_id for event in rig.events if event.data.get("task_name") == "heartbeat"}
    assert len(runs) == 1
    (task_id,) = runs
    assert rig.lifecycle(task_id) == [*ON_ENQUEUE, STARTED, SUCCEEDED]
    _assert_one_terminal(rig, task_id)

    discovered = {definition.name for definition in await rig.adapter.discover_tasks()}
    assert any(name.endswith(".heartbeat") for name in discovered)


# ---------------------------------------------------------------------------
# The signal table itself
# ---------------------------------------------------------------------------


def test_every_signal_the_installed_huey_defines_has_a_decision() -> None:
    """A Huey release that adds a signal must get a mapping decision first."""
    from z4j_huey.events.capture import SIGNAL_RULES

    defined = {name for name in vars(huey_signals) if name.startswith("SIGNAL_")}
    assert defined - set(SIGNAL_RULES) == set()
    assert ("SIGNAL_TIMEOUT" in defined) == HAS_TIMEOUT_SIGNAL


def test_the_capture_registers_exactly_the_signals_this_huey_defines() -> None:
    from z4j_huey.events.capture import SIGNAL_RULES

    huey = MemoryHuey(f"z4jgate{uuid.uuid4().hex[:16]}")
    before = {name: len(receivers) for name, receivers in huey._signal.receivers.items()}
    loop = asyncio.new_event_loop()
    try:
        adapter = HueyEngineAdapter(huey=huey)
        adapter.connect_signals(loop)
        registered = {
            name
            for name, receivers in huey._signal.receivers.items()
            if len(receivers) > before.get(name, 0)
        }
        expected = {
            getattr(huey_signals, name) for name in SIGNAL_RULES if hasattr(huey_signals, name)
        }
        assert registered == expected
        adapter.disconnect_signals()
        after = {name: len(receivers) for name, receivers in huey._signal.receivers.items()}
        assert all(count == before.get(name, 0) for name, count in after.items())
    finally:
        loop.close()


def test_the_conditional_cases_track_the_installed_huey() -> None:
    """Feature detection must agree with the release that is installed.

    The thresholds are the measured ones: the enqueue signal arrived in 2.5.3,
    a task could cancel itself from 2.4.4, and timeouts and rate limits are
    Huey 3. A detection that drifts would quietly stop defining cases.
    """
    huey3_cases = {
        "test_a_timeout_without_retries_is_one_failure",
        "test_a_timeout_with_a_retry_left_is_retried_then_succeeds",
        "test_a_rate_limit_that_sheds_work_is_revoked",
        "test_a_rate_limit_that_spends_a_retry_is_retried_not_closed",
        "test_a_rate_limit_that_reschedules_is_retried_then_runs",
        "test_chord_members_and_callback_each_end_once",
    }
    cancel_cases = {
        "test_a_task_that_cancels_itself_for_good",
        "test_a_task_that_cancels_itself_and_asks_for_a_retry",
    }
    on_huey3 = HUEY_VERSION >= (3,)
    assert (huey3_cases & set(globals())) == (huey3_cases if on_huey3 else set())
    assert on_huey3 == HAS_TIMEOUT_SIGNAL == HAS_RATE_LIMIT_SIGNAL
    assert (cancel_cases & set(globals())) == (cancel_cases if HUEY_VERSION >= (2, 4, 4) else set())
    assert (HUEY_VERSION >= (2, 4, 4)) == HAS_IN_TASK_CANCEL
    assert (HUEY_VERSION >= (2, 5, 3)) == HAS_ENQUEUE_SIGNAL


# ---------------------------------------------------------------------------
# Huey 3: timeouts, rate limits, chords
# ---------------------------------------------------------------------------

if HAS_TIMEOUT_SIGNAL:

    @pytest.mark.asyncio
    async def test_a_timeout_without_retries_is_one_failure(rig: Rig) -> None:
        # Thread workers time out cooperatively: the task checks its deadline.
        @rig.huey.task(timeout=0.05, context=True)
        def overruns(task: Any = None) -> None:
            while True:
                task.check_timeout()
                time.sleep(0.005)

        rig.start()
        result = overruns()
        await rig.finished(result.id)

        assert rig.lifecycle(result.id) == [*ON_ENQUEUE, STARTED, FAILED]
        _assert_one_terminal(rig, result.id)
        failed = rig.only(result.id, FAILED)
        assert failed.data["exception"] == "TaskTimeout: timeout 0.05s"
        assert failed.data["reason"] == "timeout"

        # The agent does not decode stored results; state comes from events.
        reconciled = await rig.adapter.reconcile_task(result.id)
        assert reconciled.result["engine_state"] == "unknown"

    @pytest.mark.asyncio
    async def test_a_timeout_with_a_retry_left_is_retried_then_succeeds(rig: Rig) -> None:
        attempts: list[int] = []

        @rig.huey.task(timeout=0.05, retries=1, context=True)
        def overruns_once(task: Any = None) -> str:
            attempts.append(1)
            while len(attempts) == 1:
                task.check_timeout()
                time.sleep(0.005)
            return "in time"

        rig.start()
        result = overruns_once()
        await rig.finished(result.id)

        assert rig.lifecycle(result.id) == [
            *ON_ENQUEUE,
            STARTED,
            RETRIED,
            *ON_ENQUEUE,
            STARTED,
            SUCCEEDED,
        ]
        _assert_one_terminal(rig, result.id)

    if hasattr(signal, "SIGALRM"):

        @pytest.mark.asyncio
        async def test_a_preemptive_timeout_is_one_failure() -> None:
            """Process workers interrupt the task with SIGALRM instead.

            Their timeout handler only works on a process's main thread, which
            is where this test runs the worker's own execute path.
            """
            from huey.utils import process_timeout

            huey = MemoryHuey(f"z4jgate{uuid.uuid4().hex[:16]}")
            huey.set_timeout_handler(process_timeout)
            adapter = HueyEngineAdapter(huey=huey)
            adapter.connect_signals(asyncio.get_running_loop())

            @huey.task(timeout=0.1)
            def sleeps() -> None:
                time.sleep(30)

            try:
                result = sleeps()
                started = time.monotonic()
                huey.execute(huey.dequeue())
                assert time.monotonic() - started < 5
                await asyncio.sleep(0.05)
                events = []
                while not adapter._event_queue.empty():
                    events.append(adapter._event_queue.get_nowait())
            finally:
                adapter.disconnect_signals()

            assert [event.kind for event in events] == [*ON_ENQUEUE, STARTED, FAILED]
            assert {event.task_id for event in events} == {result.id}
            assert events[-1].data["exception"] == "TaskTimeout: timeout (0.1s)"
            assert events[-1].data["reason"] == "timeout"


if HAS_RATE_LIMIT_SIGNAL:
    #: One window for the whole test: Huey's limiter is a fixed window keyed on
    #: ``int(now) // per``, so a window this long cannot roll over mid-test.
    ONE_WINDOW = 10**9

    @pytest.mark.asyncio
    async def test_a_rate_limit_that_sheds_work_is_revoked(rig: Rig) -> None:
        ran: list[int] = []
        limiter = rig.huey.rate_limit("z4j-gate-shed", limit=1, per=ONE_WINDOW, retry=False)

        @rig.huey.task()
        @limiter
        def limited(value: int) -> int:
            ran.append(value)
            return value

        rig.start()
        first = limited(1)
        await rig.finished(first.id)
        second = limited(2)
        await rig.finished(second.id)

        assert rig.lifecycle(first.id) == [*ON_ENQUEUE, STARTED, SUCCEEDED]
        assert rig.lifecycle(second.id) == [*ON_ENQUEUE, STARTED, REVOKED]
        assert ran == [1]
        _assert_one_terminal(rig, second.id)
        assert rig.only(second.id, REVOKED).data["reason"] == "rate_limited"

    @pytest.mark.asyncio
    async def test_a_rate_limit_that_spends_a_retry_is_retried_not_closed(rig: Rig) -> None:
        limiter = rig.huey.rate_limit("z4j-gate-spend", limit=1, per=ONE_WINDOW, retry=False)

        @rig.huey.task(retries=1)
        @limiter
        def limited(value: int) -> int:
            return value

        rig.start()
        first = limited(1)
        await rig.finished(first.id)
        second = limited(2)
        # Huey parks the retry in the schedule until the window resets.
        await rig.until(
            lambda: rig.lifecycle(second.id).count(RECEIVED) == len(ON_ENQUEUE) + 1,
            "the rate-limited retry to be scheduled",
        )
        await rig.drained()

        assert rig.lifecycle(second.id) == [*ON_ENQUEUE, STARTED, RETRIED, RECEIVED]
        assert not TERMINAL & set(rig.lifecycle(second.id))
        assert rig.huey.scheduled_count() == 1

    @pytest.mark.asyncio
    async def test_a_rate_limit_that_reschedules_is_retried_then_runs(rig: Rig) -> None:
        """The limiter's default: reschedule past the window, at no retry cost."""
        from huey.exceptions import RateLimitExceeded

        attempts: list[int] = []

        @rig.huey.task()
        def limited() -> str:
            attempts.append(1)
            if len(attempts) == 1:
                # What ``RateLimit.acquire`` raises, with a window that has
                # 0.2s left, so the retry is due on the scheduler's next pass.
                raise RateLimitExceeded("z4j-gate-reschedule", 0.2, retry=True)
            return "within the limit"

        rig.start()
        result = limited()
        await rig.finished(result.id)

        assert rig.lifecycle(result.id) == [
            *ON_ENQUEUE,
            STARTED,
            RETRIED,
            RECEIVED,  # parked in the schedule
            *ON_ENQUEUE,  # enqueued again by the scheduler
            STARTED,
            SUCCEEDED,
        ]
        _assert_one_terminal(rig, result.id)

    @pytest.mark.asyncio
    async def test_chord_members_and_callback_each_end_once(rig: Rig) -> None:
        from huey import chord

        @rig.huey.task()
        def square(value: int) -> int:
            return value * value

        @rig.huey.task()
        def total(values: list[int]) -> int:
            return sum(values)

        rig.start()
        callback = total.s()
        rig.huey.enqueue(chord([square.s(2), square.s(3)], callback))
        await rig.finished(callback.id)

        by_task: dict[str, list[EventKind]] = {}
        for event in rig.events:
            if event.data.get("task_name") in {"square", "total"}:
                by_task.setdefault(event.task_id, []).append(event.kind)
        assert len(by_task) == 3
        assert all(kinds == [*ON_ENQUEUE, STARTED, SUCCEEDED] for kinds in by_task.values())
        assert rig.huey.result(callback.id) == 13


# ---------------------------------------------------------------------------
# The adapter's actions, driven through the agent's command dispatcher
# ---------------------------------------------------------------------------


class _Commands:
    def __init__(self, adapter: HueyEngineAdapter, path: Path) -> None:
        self._buffer = BufferStore(path=path)
        self._dispatcher = CommandDispatcher(
            engines={"huey": adapter},
            schedulers={},
            buffer=self._buffer,
        )
        self._sent = 0

    def close(self) -> None:
        self._buffer.close()

    async def send(self, action: str, parameters: dict[str, Any]) -> dict[str, Any]:
        self._sent += 1
        frame = CommandFrame(
            id=f"cmd_gate_{self._sent:02d}",
            payload=CommandPayload(
                action=action,
                target={"engine": "huey"},
                parameters=parameters,
            ),
            hmac="deadbeef" * 8,
        )
        await self._dispatcher.handle(frame)
        entries = self._buffer.drain(10)
        self._buffer.confirm([entry.id for entry in entries])
        results = [entry for entry in entries if entry.kind == "command_result"]
        assert len(results) == 1
        return json.loads(results[0].payload.decode("utf-8"))["payload"]


@pytest.fixture
def commands(rig: Rig, tmp_path: Path):
    instance = _Commands(rig.adapter, tmp_path / "buffer.sqlite")
    try:
        yield instance
    finally:
        instance.close()


@pytest.mark.asyncio
async def test_retry_command_reruns_a_failed_task_by_its_event_name(
    rig: Rig,
    commands: _Commands,
) -> None:
    """The brain retries by the name the task's own events carried."""

    @rig.huey.task()
    def divide(left: int, right: int) -> float:
        return left / right

    rig.start()
    original = divide(1, 0)
    await rig.finished(original.id)
    assert rig.lifecycle(original.id) == [*ON_ENQUEUE, STARTED, FAILED]

    outcome = await commands.send(
        "retry_task",
        {
            "task_id": original.id,
            "task_name": rig.only(original.id, FAILED).data["task_name"],
            "override_args": [6, 3],
            "override_kwargs": {},
        },
    )
    assert outcome["status"] == "success", outcome.get("error")
    assert outcome["result"]["original_task_id"] == original.id
    retried_id = outcome["result"]["new_task_id"]
    assert retried_id and retried_id != original.id

    await rig.finished(retried_id)
    assert rig.lifecycle(retried_id) == [*ON_ENQUEUE, STARTED, SUCCEEDED]
    if HAS_ENQUEUE_SIGNAL:
        assert rig.only(retried_id, RECEIVED).data["args"] == [6, 3]
    # The original stays closed: the retry is a new task, not a second ending.
    assert rig.lifecycle(original.id) == [*ON_ENQUEUE, STARTED, FAILED]
    assert rig.huey.result(retried_id) == 2.0


@pytest.mark.asyncio
async def test_retry_command_without_arguments_enqueues_nothing(
    rig: Rig,
    commands: _Commands,
) -> None:
    @rig.huey.task()
    def charge(order_id: int) -> int:
        return order_id

    outcome = await commands.send(
        "retry_task",
        {"task_id": "gone", "task_name": "charge"},
    )
    assert outcome["status"] == "failed"
    assert "override" in outcome["error"]
    assert rig.huey.pending_count() == 0


@pytest.mark.asyncio
async def test_cancel_command_revokes_a_pending_task(rig: Rig, commands: _Commands) -> None:
    ran: list[int] = []

    @rig.huey.task()
    def pending() -> None:
        ran.append(1)

    result = pending()
    outcome = await commands.send("cancel_task", {"task_id": result.id})
    assert outcome["status"] == "success", outcome.get("error")
    assert outcome["result"]["pending_only"] is True

    rig.start()
    await rig.finished(result.id)
    assert rig.lifecycle(result.id) == [*ON_ENQUEUE, REVOKED]
    assert ran == []


@pytest.mark.asyncio
async def test_bulk_retry_is_not_advertised_and_is_refused(
    rig: Rig,
    commands: _Commands,
) -> None:
    assert rig.adapter.capabilities() == {"submit_task", "retry_task", "cancel_task"}

    outcome = await commands.send(
        "bulk_retry",
        {"filter": {"engine": "huey", "task_ids": ["a", "b"]}, "max": 10},
    )
    assert outcome["status"] == "failed"
    assert "does not support action 'bulk_retry'" in outcome["error"]
    assert rig.huey.pending_count() == 0


@pytest.mark.asyncio
async def test_schedule_fire_enqueues_by_the_discovered_name(
    rig: Rig,
    commands: _Commands,
) -> None:
    @rig.huey.task()
    def report(day: str, *, fmt: str) -> str:
        return f"{day}.{fmt}"

    (name,) = [
        definition.name
        for definition in await rig.adapter.discover_tasks()
        if definition.name.endswith(".report")
    ]
    rig.start()
    outcome = await commands.send(
        "schedule.fire",
        {
            "schedule_id": "s1",
            "schedule_name": "nightly",
            "task_name": name,
            "engine": "huey",
            "args": ["monday"],
            "kwargs": {"fmt": "csv"},
            "fire_id": "f1",
        },
    )
    assert outcome["status"] == "success", outcome.get("error")
    task_id = outcome["result"]["task_id"]

    await rig.finished(task_id)
    assert rig.lifecycle(task_id) == [*ON_ENQUEUE, STARTED, SUCCEEDED]
    assert rig.huey.result(task_id, preserve=True) == "monday.csv"

    # The agent does not decode stored results; state comes from events.
    reconciled = await commands.send("reconcile_task", {"task_id": task_id})
    assert reconciled["result"]["engine_state"] == "unknown"
