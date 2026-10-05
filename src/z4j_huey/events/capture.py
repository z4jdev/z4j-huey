"""Huey signal-handler installer + event mapper.

Huey exposes a ``@huey.signal()`` lifecycle hook. z4j registers the mapped
signals listed below and marshals their events from the consumer thread to the
agent's asyncio loop via ``loop.call_soon_threadsafe``. Some retry-related
signals are intentionally skipped, and the bounded destination queue can drop
events under pressure.

Mapping (huey.signals.SIGNAL_X → z4j EventKind). A signal the installed Huey
does not define is simply not registered, so one table serves Huey 2 and 3:

| Huey signal         | EventKind                                          |
|---------------------|----------------------------------------------------|
| SIGNAL_ENQUEUED     | TASK_RECEIVED (Huey 2.5.3 and later emit it)       |
| SIGNAL_SCHEDULED    | TASK_RECEIVED                                      |
| SIGNAL_EXECUTING    | TASK_STARTED                                       |
| SIGNAL_COMPLETE     | TASK_SUCCEEDED                                     |
| SIGNAL_ERROR        | TASK_FAILED when the attempt is final              |
| SIGNAL_RETRYING     | TASK_RETRIED                                       |
| SIGNAL_REVOKED      | TASK_REVOKED                                       |
| SIGNAL_CANCELED     | TASK_REVOKED when the attempt is final             |
| SIGNAL_INTERRUPTED  | TASK_FAILED                                        |
| SIGNAL_EXPIRED      | TASK_FAILED                                        |
| SIGNAL_LOCKED       | TASK_REVOKED when the attempt is final             |
| SIGNAL_TIMEOUT      | TASK_FAILED when the attempt is final (Huey 3)     |
| SIGNAL_RATE_LIMITED | TASK_REVOKED when the attempt is final (Huey 3)    |

"When the attempt is final": Huey emits ERROR, CANCELED, LOCKED, TIMEOUT and
RATE_LIMITED when an attempt ends, and then, if the task has retries left,
emits SIGNAL_RETRYING for the same task id and re-enqueues it. The retry is the
only fact the brain needs about such an attempt, so the attempt-ending signal
emits nothing and SIGNAL_RETRYING emits the single TASK_RETRIED. Only an
attempt nothing follows becomes a terminal event, which keeps every attempt to
at most one of {TASK_RETRIED, terminal} and every task to exactly one terminal.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from z4j_core.models import Event
from z4j_core.models.event import EventKind

logger = logging.getLogger("z4j.adapter.huey.events")

ENGINE_NAME = "huey"


@dataclass(frozen=True, slots=True)
class SignalRule:
    """How one Huey signal becomes a z4j event.

    Attributes:
        kind: The event the signal maps to.
        ends_attempt: The signal reports that one attempt ended without
            success. Huey follows it with ``SIGNAL_RETRYING`` when the task is
            going to run again, so the terminal ``kind`` is emitted only for an
            attempt nothing follows.
        reason: Recorded in the event data as ``reason`` so two signals that
            share a terminal kind stay distinguishable in the event log.
        handled_exception: Name of the ``huey.exceptions`` class Huey is
            handling when it emits the signal. Huey passes no exception with
            the signal, so the adapter describes that one and a ``TASK_FAILED``
            never arrives without its cause.
    """

    kind: EventKind
    ends_attempt: bool = False
    reason: str | None = None
    handled_exception: str | None = None


#: Every signal the adapter has a decision for, keyed by the constant's name in
#: ``huey.signals``. Resolved with ``getattr`` at install time, so a constant
#: the installed Huey lacks (ENQUEUED before 2.5.3, TIMEOUT and RATE_LIMITED
#: before 3.0) is skipped rather than guessed at from a version string.
#:
#: The package's tests fail when the installed Huey defines a ``SIGNAL_*``
#: constant missing from this table: a new signal needs a decision here, not a
#: silent drop that could leave a started task without a terminal event.
SIGNAL_RULES: dict[str, SignalRule] = {
    "SIGNAL_ENQUEUED": SignalRule(EventKind.TASK_RECEIVED),
    "SIGNAL_SCHEDULED": SignalRule(EventKind.TASK_RECEIVED),
    "SIGNAL_EXECUTING": SignalRule(EventKind.TASK_STARTED),
    "SIGNAL_COMPLETE": SignalRule(EventKind.TASK_SUCCEEDED),
    "SIGNAL_ERROR": SignalRule(EventKind.TASK_FAILED, ends_attempt=True),
    "SIGNAL_RETRYING": SignalRule(EventKind.TASK_RETRIED),
    "SIGNAL_REVOKED": SignalRule(EventKind.TASK_REVOKED),
    "SIGNAL_CANCELED": SignalRule(EventKind.TASK_REVOKED, ends_attempt=True),
    "SIGNAL_INTERRUPTED": SignalRule(EventKind.TASK_FAILED),
    "SIGNAL_EXPIRED": SignalRule(EventKind.TASK_FAILED),
    # M5: SIGNAL_LOCKED (a ``@huey.lock_task`` guard is contended) maps to
    # TASK_REVOKED, a TERMINAL non-failure state. Huey fires it AFTER
    # SIGNAL_EXECUTING (TASK_STARTED), and if the task does not retry there is
    # no further signal -- dropping it (as B14 did) left the task STARTED
    # forever, an invisible ghost. REVOKED closes the lifecycle WITHOUT
    # inflating the failure rate (mapping it to TASK_FAILED, as a pre-B14
    # version did, tripped failure-threshold alerts on routine lock contention;
    # TASK_REVOKED is the only mapped non-failure terminal state, so it is what
    # the brain's event ingestor transitions STARTED -> terminal on).
    "SIGNAL_LOCKED": SignalRule(EventKind.TASK_REVOKED, ends_attempt=True),
    # Huey 3. The task ran and overran its ``timeout``: a failure of the work
    # itself, so it counts as one and carries the TaskTimeout text.
    "SIGNAL_TIMEOUT": SignalRule(
        EventKind.TASK_FAILED,
        ends_attempt=True,
        reason="timeout",
        handled_exception="TaskTimeout",
    ),
    # Huey 3. ``huey.rate_limit`` refused the attempt. With the limiter's
    # default ``retry=True`` Huey always re-schedules, so this is terminal only
    # for a limiter declared ``retry=False`` on a task with no retries left:
    # work the application chose to shed. Like a contended lock it is closed as
    # TASK_REVOKED, which ends the lifecycle without counting as a failure.
    "SIGNAL_RATE_LIMITED": SignalRule(
        EventKind.TASK_REVOKED,
        ends_attempt=True,
        reason="rate_limited",
    ),
}


def _retries_left(task: Any) -> int:
    """Huey's remaining-retry counter, read when the signal fires.

    Huey has already adjusted it by then: ``CancelExecution(retry=...)`` forces
    it to at least 1 or to 0, and a rate limit that reschedules adds the retry
    it is about to spend. A missing or ``None`` counter is 0, Huey's default.
    """
    return getattr(task, "retries", 0) or 0


def _handled_exception(type_name: str | None = None) -> BaseException | None:
    """The exception Huey is handling while it emits the current signal.

    Huey emits its attempt-ending signals from inside the ``except`` block that
    caught the task's exception, so the interpreter still reports it to code
    called from there. Only ``SIGNAL_ERROR`` also passes it as an argument.

    With ``type_name`` the exception is returned only when it is an instance of
    that ``huey.exceptions`` class, so an unrelated exception some caller
    further up happens to be handling is never reported as the task's.
    """
    exc = sys.exc_info()[1]
    if type_name is None or exc is None:
        return exc
    from huey import exceptions

    expected = getattr(exceptions, type_name, None)
    return exc if isinstance(expected, type) and isinstance(exc, expected) else None


def _canceled_by_pre_execute_hook(huey: Any) -> bool:
    """Whether the ``CancelExecution`` being handled came from a pre-execute hook.

    Huey emits ``SIGNAL_CANCELED`` from two places. Raised inside the task, the
    task's retry counter says whether it runs again. Raised by a
    ``@huey.pre_execute`` hook, the task is dropped whatever the counter says
    and no ``SIGNAL_RETRYING`` follows, so a task declared with retries would
    otherwise be left started and never finished. The two are told apart by
    where the exception was raised: only the hook's traceback passes through
    Huey's hook runner. An unrecognisable Huey answers False, which is the
    retry-counter reading the adapter has always used.
    """
    runner = getattr(type(huey), "_run_pre_execute", None)
    code = getattr(runner, "__code__", None)
    if code is None:
        return False
    exc = _handled_exception("CancelExecution")
    traceback = getattr(exc, "__traceback__", None)
    while traceback is not None:
        if traceback.tb_frame.f_code is code:
            return True
        traceback = traceback.tb_next
    return False


class HueyEventCapture:
    """Holds the queue + the loop ref so signal handlers (which run
    on the consumer thread) can hop back to the agent's asyncio
    loop via ``call_soon_threadsafe``.
    """

    __slots__ = ("_handlers", "_huey", "_loop", "_redaction", "queue")

    def __init__(
        self,
        *,
        queue: asyncio.Queue[Event],
        loop: asyncio.AbstractEventLoop,
        huey: Any,
        redaction: Any | None = None,
    ) -> None:
        self.queue = queue
        self._loop = loop
        self._huey = huey
        self._redaction = redaction
        self._handlers: list[Any] = []

    def install(self) -> None:
        """Register handlers on the Huey instance for every relevant signal."""
        from huey import signals

        for name, rule in SIGNAL_RULES.items():
            signal_kind = getattr(signals, name, None)
            if signal_kind is None:
                continue
            handler = self._make_handler(name, signal_kind, rule)
            # Huey's signal decorator returns the handler unchanged
            # but registers it on the instance.
            self._huey.signal(signal_kind)(handler)
            self._handlers.append((signal_kind, handler))

    def uninstall(self) -> None:
        """Remove every handler we registered via Huey's PUBLIC
        ``Signal.disconnect(receiver, *signals)`` API.

        The pre-fix code poked a nonexistent ``_signal._signals`` dict
        (Huey's Signal has no such attribute) and silently removed nothing,
        so handlers leaked: a connect -> disconnect -> reconnect cycle (which
        ``install`` triggers via ``connect_signals`` calling this first for
        idempotency) ACCUMULATED duplicate handlers -> duplicate events and
        unbounded growth.
        """
        sig = getattr(self._huey, "_signal", None)
        disconnect = getattr(sig, "disconnect", None)
        if disconnect is not None:
            for signal_kind, handler in self._handlers:
                with contextlib.suppress(Exception):
                    disconnect(handler, signal_kind)
        self._handlers.clear()

    def _event_kind(self, name: str, rule: SignalRule, task: Any) -> EventKind | None:
        """The event this signal emits now, or None when a retry owns the attempt."""
        if not rule.ends_attempt or _retries_left(task) <= 0:
            return rule.kind
        if name == "SIGNAL_CANCELED" and _canceled_by_pre_execute_hook(self._huey):
            return rule.kind
        # huey:44: SIGNAL_RETRYING follows for this task id and is the single
        # TASK_RETRIED; a terminal event here would close the lifecycle before
        # the retry and a second TASK_RETRIED would double-count it.
        return None

    def _make_handler(self, name: str, signal_kind: str, rule: SignalRule):
        capture = self

        # ``*args`` because Huey passes the exception only with SIGNAL_ERROR,
        # and a signature a future signal's extra argument does not fit would
        # raise inside Huey's own execute path on Huey 2.
        def _handler(_signal: str, task: Any, *args: Any, **_kwargs: Any) -> None:
            try:
                ek = capture._event_kind(name, rule, task)
                if ek is None:
                    return
                exc = next((arg for arg in args if isinstance(arg, BaseException)), None)
                if exc is None and rule.handled_exception is not None:
                    exc = _handled_exception(rule.handled_exception)
                evt = capture._build_event(ek, task, exc, rule)
            except Exception:
                logger.exception("z4j-huey: failed to build event")
                return
            try:
                capture._loop.call_soon_threadsafe(
                    capture._enqueue,
                    evt,
                    signal_kind,
                    getattr(task, "id", "?"),
                )
            except RuntimeError:
                # Loop already closed - drop silently. The host
                # process is shutting down.
                logger.debug(
                    "z4j-huey: event loop closed; dropping %s",
                    signal_kind,
                )

        return _handler

    def _enqueue(self, evt: Event, signal_kind: str, task_id: Any) -> None:
        """Enqueue on the consumer loop, where ``QueueFull`` is raised."""
        try:
            self.queue.put_nowait(evt)
        except asyncio.QueueFull:
            logger.warning(
                "z4j-huey: event queue full; dropping %s for %s",
                signal_kind,
                task_id,
            )

    def _build_event(
        self,
        kind: EventKind,
        task: Any,
        exc: BaseException | None,
        rule: SignalRule | None = None,
    ) -> Event:
        now = datetime.now(UTC)
        task_id = str(getattr(task, "id", "") or "")
        task_name = getattr(task, "name", None) or type(task).__name__
        data: dict[str, Any] = {
            "task_name": task_name,
        }
        if exc is not None:
            data["exception"] = f"{type(exc).__name__}: {exc}"
        elif rule is not None and rule.handled_exception is not None:
            # Reached only if Huey stops emitting the signal from inside its
            # ``except`` block: still name the cause rather than fail silently.
            data["exception"] = f"{rule.handled_exception}: {rule.reason}"
        if rule is not None and rule.reason is not None:
            data["reason"] = rule.reason
        if kind == EventKind.TASK_RECEIVED:
            # Huey passes the task instance with .args + .kwargs here.
            # RedactionEngine exposes one recursive scrub() operation.
            args = getattr(task, "args", ()) or ()
            kwargs = getattr(task, "kwargs", {}) or {}
            if self._redaction is not None:
                try:
                    args = self._redaction.scrub(list(args))
                    kwargs = self._redaction.scrub(dict(kwargs))
                except Exception:
                    args, kwargs = [], {}
            data["args"] = list(args)
            data["kwargs"] = kwargs
        return Event(
            id=uuid4(),
            project_id=uuid4(),  # placeholder; brain re-stamps from agent
            agent_id=uuid4(),  # placeholder; brain re-stamps from session
            engine=ENGINE_NAME,
            task_id=task_id,
            kind=kind,
            occurred_at=now,
            data=data,
        )


def install(
    *,
    huey: Any,
    queue: asyncio.Queue[Event],
    loop: asyncio.AbstractEventLoop,
    redaction: Any | None = None,
) -> HueyEventCapture:
    """One-shot install. Returns the :class:`HueyEventCapture` so
    the caller can ``uninstall()`` on agent shutdown.
    """
    capture = HueyEventCapture(
        queue=queue,
        loop=loop,
        huey=huey,
        redaction=redaction,
    )
    capture.install()
    return capture


def uninstall(capture: HueyEventCapture) -> None:
    capture.uninstall()


__all__ = ["SIGNAL_RULES", "HueyEventCapture", "SignalRule", "install", "uninstall"]
