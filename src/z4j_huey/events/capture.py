"""Huey signal-handler installer + event mapper.

Huey exposes a ``@huey.signal()`` lifecycle hook. z4j registers the mapped
signals listed below and marshals their events from the consumer thread to the
agent's asyncio loop via ``loop.call_soon_threadsafe``. Some retry-related
signals are intentionally skipped, and the bounded destination queue can drop
events under pressure.

Mapping (huey.signals.SIGNAL_X → z4j EventKind):

| Huey signal       | EventKind        |
|-------------------|------------------|
| SIGNAL_ENQUEUED   | TASK_RECEIVED    |
| SIGNAL_SCHEDULED  | TASK_RECEIVED    |
| SIGNAL_EXECUTING  | TASK_STARTED     |
| SIGNAL_COMPLETE   | TASK_SUCCEEDED   |
| SIGNAL_ERROR      | TASK_FAILED when no retry remains; otherwise skipped |
| SIGNAL_RETRYING   | TASK_RETRIED     |
| SIGNAL_REVOKED    | TASK_REVOKED     |
| SIGNAL_CANCELED   | TASK_REVOKED when no retry remains; otherwise skipped |
| SIGNAL_INTERRUPTED| TASK_FAILED      |
| SIGNAL_EXPIRED    | TASK_FAILED      |
| SIGNAL_LOCKED     | TASK_REVOKED when no retry remains; otherwise skipped |
| SIGNAL_TIMEOUT / SIGNAL_RATE_LIMITED | Huey 3 only; unsupported under `<3` cap |
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from z4j_core.models import Event
from z4j_core.models.event import EventKind

logger = logging.getLogger("z4j.adapter.huey.events")

ENGINE_NAME = "huey"


def _locked_event_kind(task: Any) -> EventKind | None:
    """RM1 + huey:44: map a contended ``@huey.lock_task`` (SIGNAL_LOCKED).

    Terminal TASK_REVOKED ("did not run") ONLY when the task will NOT retry. When
    retries remain, huey re-enqueues the task and fires SIGNAL_RETRYING itself
    (-> TASK_RETRIED), so SIGNAL_LOCKED must emit NOTHING (return None): emitting
    TASK_RETRIED here as well would DOUBLE-count the single retry (the brain
    would see two retried transitions for one re-enqueue). Decided at fire time
    from the live task's remaining ``retries``; a missing/None ``retries`` is
    treated as 0 (terminal), matching huey's default.
    """
    retries = getattr(task, "retries", 0) or 0
    return None if retries > 0 else EventKind.TASK_REVOKED


def _retry_aware_terminal_kind(
    task: Any,
    terminal_kind: EventKind,
) -> EventKind | None:
    """Let ``SIGNAL_RETRYING`` own a non-terminal failed attempt.

    Huey emits ``SIGNAL_ERROR`` or ``SIGNAL_CANCELED`` first and then emits
    ``SIGNAL_RETRYING`` with the same task id when retries remain. Emitting the
    terminal event too makes the brain close the lifecycle before the retry.
    """
    retries = getattr(task, "retries", 0) or 0
    return None if retries > 0 else terminal_kind


def _failure_event_kind(task: Any) -> EventKind | None:
    return _retry_aware_terminal_kind(task, EventKind.TASK_FAILED)


def _canceled_event_kind(task: Any) -> EventKind | None:
    return _retry_aware_terminal_kind(task, EventKind.TASK_REVOKED)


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

        # Each key is a huey signal-constant NAME; we resolve via getattr
        # so the code stays compatible across huey versions that add or
        # drop signal kinds. Unknown names are skipped silently.
        wanted = {
            "SIGNAL_ENQUEUED": EventKind.TASK_RECEIVED,
            "SIGNAL_SCHEDULED": EventKind.TASK_RECEIVED,
            "SIGNAL_EXECUTING": EventKind.TASK_STARTED,
            "SIGNAL_COMPLETE": EventKind.TASK_SUCCEEDED,
            "SIGNAL_ERROR": EventKind.TASK_FAILED,
            "SIGNAL_RETRYING": EventKind.TASK_RETRIED,
            "SIGNAL_REVOKED": EventKind.TASK_REVOKED,
            "SIGNAL_CANCELED": EventKind.TASK_REVOKED,
            "SIGNAL_INTERRUPTED": EventKind.TASK_FAILED,
            "SIGNAL_EXPIRED": EventKind.TASK_FAILED,
            # M5: SIGNAL_LOCKED (a ``@huey.lock_task`` guard is contended)
            # maps to TASK_REVOKED, a TERMINAL non-failure state. Huey fires
            # it AFTER SIGNAL_EXECUTING (TASK_STARTED), and if the task does
            # not retry there is no further signal -- dropping it (as B14 did)
            # left the task STARTED forever, an invisible ghost. REVOKED
            # closes the lifecycle WITHOUT inflating the failure rate (mapping
            # it to TASK_FAILED, as a pre-B14 version did, tripped
            # failure-threshold alerts on routine lock contention; TASK_REVOKED
            # is the only mapped non-failure terminal state, so it is what the
            # brain's event ingestor transitions STARTED -> terminal on).
            # Huey 3 emits SIGNAL_TIMEOUT / SIGNAL_RATE_LIMITED after
            # SIGNAL_EXECUTING. They remain unreachable only because the engine
            # dependency is capped below 3; lifting that cap requires tested,
            # retry-aware terminal mappings as well as safe queue rollback.
            "SIGNAL_LOCKED": EventKind.TASK_REVOKED,
        }
        mapping = {
            sig: ek
            for name, ek in wanted.items()
            if (sig := getattr(signals, name, None)) is not None
        }

        # RM1: SIGNAL_LOCKED is terminal (TASK_REVOKED, "did not run") ONLY when
        # the task will NOT retry (see _locked_event_kind). Decided at fire time
        # from the live task's remaining retries.
        locked_sig = getattr(signals, "SIGNAL_LOCKED", None)
        error_sig = getattr(signals, "SIGNAL_ERROR", None)
        canceled_sig = getattr(signals, "SIGNAL_CANCELED", None)
        for signal_kind, event_kind in mapping.items():
            if locked_sig is not None and signal_kind == locked_sig:
                kind: Any = _locked_event_kind
            elif error_sig is not None and signal_kind == error_sig:
                kind = _failure_event_kind
            elif canceled_sig is not None and signal_kind == canceled_sig:
                kind = _canceled_event_kind
            else:
                kind = event_kind
            handler = self._make_handler(signal_kind, kind)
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

    def _make_handler(self, signal_kind: str, event_kind: EventKind):
        capture = self

        def _handler(_signal: str, task: Any, exc: Exception | None = None) -> None:
            try:
                # RM1: event_kind may be a callable(task) -> EventKind | None for
                # signals whose terminal-ness depends on the live task.
                ek = event_kind(task) if callable(event_kind) else event_kind
                if ek is None:
                    # huey:44: SIGNAL_LOCKED with retries-left emits nothing here;
                    # the following SIGNAL_RETRYING is the single TASK_RETRIED.
                    return
                evt = capture._build_event(ek, task, exc)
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
        exc: Exception | None,
    ) -> Event:
        now = datetime.now(UTC)
        task_id = str(getattr(task, "id", "") or "")
        task_name = getattr(task, "name", None) or type(task).__name__
        data: dict[str, Any] = {
            "task_name": task_name,
        }
        if exc is not None:
            data["exception"] = f"{type(exc).__name__}: {exc}"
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


__all__ = ["HueyEventCapture", "install", "uninstall"]
