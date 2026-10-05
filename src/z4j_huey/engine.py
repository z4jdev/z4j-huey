"""The :class:`HueyEngineAdapter` - z4j's Huey queue engine adapter.

Implements :class:`z4j_core.protocols.QueueEngineAdapter` on top of
any ``huey.api.Huey`` instance. Wires up:

- Discovery via ``huey._registry`` (the in-process task registry).
- ``reconcile_task`` via Huey's result store (``get_task`` defers
  to the brain's authoritative row, as in the Celery/RQ adapters).
- ``retry_task`` via re-enqueue with operator-supplied arguments and the
  registered task name. The original redacted signature is not recoverable.
- ``cancel_task`` via Huey's revoke API. This prevents pending work from
  starting but cannot interrupt a task that is already running.

Scope: lifecycle events + discovery + per-task actions +
reconciliation. Bulk operations and restart/rate-limit are not
supported by Huey's storage/consumer model (see ``capabilities.py``
for honest non-support).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any

from z4j_core.errors import AdapterError
from z4j_core.models import (
    CommandResult,
    DeadLetterPage,
    DiscoveryHints,
    Event,
    Queue,
    Task,
    TaskDefinition,
    TaskRegistryDelta,
    Worker,
)
from z4j_core.redaction.engine import RedactionEngine
from z4j_core.version import PROTOCOL_VERSION

from z4j_huey.capabilities import DEFAULT_CAPABILITIES

logger = logging.getLogger("z4j.adapter.huey.engine")

ENGINE_NAME = "huey"


class HueyEngineAdapter:
    """Queue-engine adapter for Huey.

    Args:
        huey: A live ``huey.api.Huey`` instance - RedisHuey,
              SqliteHuey, MemoryHuey all satisfy the duck contract
              (``_registry``, ``result_store``, ``pending``,
              ``revoke_by_id``, ``enqueue``).
        redaction: Shared :class:`RedactionEngine`. The agent runtime
                   passes its resolved process-level redaction config.
    """

    name: str = ENGINE_NAME
    protocol_version: str = PROTOCOL_VERSION

    #: P1-1: attests this adapter implements the 1.7.1 safe-retry contract --
    #: retry_task STRIPS the smuggled ``__z4j_task_name__`` control key from
    #: override_kwargs and fails closed on an empty/absent override rather than
    #: re-running with empty arguments (see retry_task below). The z4j-bare
    #: dispatcher reads this flag to refuse a retry when paired with a pre-1.7.1
    #: adapter that lacks it (and would mis-run the task).
    safe_retry_by_reference: bool = True

    def __init__(
        self,
        *,
        huey: Any,
        redaction: RedactionEngine | None = None,
    ) -> None:
        self.huey = huey
        self.redaction = redaction or RedactionEngine()
        self._event_queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=10_000)
        self._capture = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def connect_signals(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        """Install ``huey.signals`` capture handlers.

        Called by the agent runtime once the asyncio loop is up.
        Idempotent: re-installing replaces the previous handlers.
        """
        from z4j_huey.events import install as install_events

        target_loop = loop
        if target_loop is None:
            try:
                target_loop = asyncio.get_running_loop()
            except RuntimeError:
                target_loop = None
        self._loop = target_loop
        if target_loop is None:
            logger.warning("z4j-huey: no running loop; events disabled")
            return
        self.disconnect_signals()
        self._capture = install_events(
            huey=self.huey,
            queue=self._event_queue,
            loop=target_loop,
            redaction=self.redaction,
        )

    def disconnect_signals(self) -> None:
        """Uninstall every signal handler we own. Safe to call twice."""
        if self._capture is None:
            return
        try:
            self._capture.uninstall()
        except Exception:
            logger.exception("z4j-huey: signal uninstall failed")
        self._capture = None

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    async def discover_tasks(
        self,
        hints: DiscoveryHints | None = None,
    ) -> list[TaskDefinition]:
        """Return every task registered with this Huey instance.

        Reads ``huey._registry._registry`` - the in-process dict of
        decorator-registered task names → callables. Periodic-task
        decorators register here too.
        """
        out: list[TaskDefinition] = []
        registry = getattr(self.huey, "_registry", None)
        names = getattr(registry, "_registry", {}) if registry else {}
        for name in names:
            out.append(
                TaskDefinition(
                    engine=self.name,
                    name=name,
                    queue=getattr(self.huey, "name", None) or "huey",
                ),
            )
        return out

    async def subscribe_registry_changes(
        self,
    ) -> AsyncIterator[TaskRegistryDelta]:
        """Huey's in-process registry has no change signal.

        Decorators run at import time; the brain re-discovers via
        the periodic ``discover_tasks`` sweep.
        """
        if False:  # pragma: no cover
            yield  # type: ignore[unreachable]
        return

    # ------------------------------------------------------------------
    # Observation
    # ------------------------------------------------------------------

    async def subscribe_events(self) -> AsyncIterator[Event]:
        """Drain the internal event queue populated by
        ``huey.signals`` handlers (installed via
        :meth:`connect_signals`). Yields one Event at a time;
        cancels cleanly on agent shutdown.
        """
        while True:
            evt = await self._event_queue.get()
            yield evt

    async def list_queues(self) -> list[Queue]:
        """v1: queue listing is synthesized on the brain from
        ``task.received`` events. Huey is conceptually single-queue
        per instance but the ``Queue`` model wants brain-side ids
        (project_id, created_at) the agent can't mint, so we return
        empty here and let the brain fill in from observed events.
        """
        return []

    async def list_workers(self) -> list[Worker]:
        """Huey consumers don't expose remote-introspection.

        Empty list is honest - no in-process worker registry to
        consult. The agent's own process metadata serves as the
        worker identity from the brain's POV.
        """
        return []

    async def get_task(self, task_id: str) -> Task | None:
        """v1: the brain's own Postgres is the authoritative view of
        task state - same convention as the Celery and RQ adapters.

        The ``Task`` model wants brain-side fields (id, project_id,
        created_at/updated_at) the agent can't mint, and ``Z4JModel``
        is strict, so ANY agent-side construction fails validation:
        the pre-fix code here raised ``ValidationError`` whenever a
        result existed and, worse, treated a stored None (from
        ``Huey(store_none=True)``) as "no result" via the ambiguous
        ``huey.get(id, peek=True)`` probe. State probes
        belong to :meth:`reconcile_task`, which resolves that
        ambiguity at the storage layer.
        """
        return None

    async def reconcile_task(self, task_id: str) -> CommandResult:
        """Probe Huey's result store for the authoritative state.

        Returns a CommandResult whose ``result`` carries
        ``engine_state`` ∈ {success, failure, unknown}. Key PRESENCE
        maps to ``"success"`` / ``"failure"`` based on whether the
        stored value is an exception; key ABSENCE proves nothing (the
        task may be pending, started, its result already consumed by
        the app, TTL-evicted, or a ``store_none=False`` success that
        returned None) so absence maps to ``"unknown"`` and the brain
        leaves its own snapshot alone.
        """
        # Probe the STORAGE layer, not ``huey.get(id, peek=True)``: get()
        # collapses key-absence and a stored None into the same ``None``
        # return, so with ``Huey(store_none=True)`` a task that SUCCEEDED
        # returning None reconciled as non-terminal forever (audit;
        # the earlier get(peek=True) form was itself the fleet-sweep B3
        # fix for the phantom ``self.huey.peek_data`` AttributeError).
        # ``huey.get_raw(id, peek=True)`` is ``storage.peek_data(id)`` -
        # stable across 2.x/3.x - and returns the ``EmptyData`` sentinel
        # on key absence vs serialized bytes for ANY stored value
        # (including None), without consuming the result.
        from huey.api import Error
        from huey.constants import EmptyData

        try:
            raw = self.huey.get_raw(task_id, peek=True)
            value = None if raw is EmptyData else self.huey.serializer.deserialize(raw)
        except Exception:
            # Storage unreachable or payload undeserializable - either way
            # the backend cannot prove state.
            raw, value = EmptyData, None

        if raw is EmptyData:
            # Absence != pending: reporting "pending" here would make the
            # brain rewrite a possibly-terminal task row, while "unknown"
            # is the protocol's leave-state-alone answer (see
            # ``z4j_core.protocols.queue_engine.QueueEngineAdapter``).
            engine_state, exception = "unknown", None
        elif isinstance(value, Error):
            engine_state = "failure"
            meta = getattr(value, "metadata", None) or {}
            exception = str(meta.get("error")) if meta.get("error") else "task failed"
        else:
            engine_state, exception = "success", None

        return CommandResult(
            status="success",
            result={
                "task_id": task_id,
                "engine_state": engine_state,
                "finished_at": None,
                "exception": exception,
            },
        )

    # ------------------------------------------------------------------
    # Actions
    # ------------------------------------------------------------------

    async def submit_task(
        self,
        name: str,
        *,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        queue: str | None = None,
        eta: float | None = None,
        priority: int | None = None,
    ) -> CommandResult:
        """Universal enqueue path - resolve the registry entry for
        ``name`` and enqueue an instance through Huey's broker.

        v1.1.0 fix: pre-1.1 this called ``callable_obj(*args, **kwargs)``
        which works only if the registry stores the ``TaskWrapper``
        decorator. Huey 2.x and 3.x both store the underlying ``Task``
        **subclass** in ``_registry._registry``, and instantiating the
        class with task args directly trips ``Task.__init__`` (which
        accepts ``args``/``kwargs`` as keyword tuples, not splatted
        task arguments). The brain-side z4j-scheduler 1.1.0 ``schedule.fire``
        dispatcher relies on this method, so the bug surfaced as
        ``Task.__init__() got an unexpected keyword argument 'X'`` for
        every Huey-backed scheduled task. New flow:
          1. Instantiate the Task class with ``(args=..., kwargs=...,
             eta=..., priority=...)``, Huey's documented constructor
             shape across 2.x and 3.x.
          2. ``huey.enqueue(task_instance)``, pushes onto the broker
             and returns a ``Result`` wrapper.
          3. Use ``task_instance.id`` as the engine-native id.
        """
        callable_obj, refusal = _resolve_task_entry(self.huey, name)
        if callable_obj is None:
            return CommandResult(status="failed", error=refusal)
        try:
            init_kwargs: dict[str, Any] = {
                "args": tuple(args),
                "kwargs": dict(kwargs or {}),
            }
            # ``eta`` arrives as epoch seconds (Protocol contract); Huey
            # accepts a ``datetime`` for ``eta``. Defer the import so
            # this path stays cheap when eta isn't supplied.
            if eta is not None:
                from datetime import UTC, datetime

                init_kwargs["eta"] = datetime.fromtimestamp(eta, tz=UTC)
            if priority is not None:
                init_kwargs["priority"] = priority
            task_instance = callable_obj(**init_kwargs)
            self.huey.enqueue(task_instance)
            new_id = getattr(task_instance, "id", None)
        except Exception as exc:
            return CommandResult(status="failed", error=str(exc))
        return CommandResult(
            status="success",
            result={"task_id": new_id, "engine": self.name},
        )

    async def retry_task(
        self,
        task_id: str,
        *,
        override_args: tuple[Any, ...] | None = None,
        override_kwargs: dict[str, Any] | None = None,
        eta: float | None = None,
        priority: int | None = None,
    ) -> CommandResult:
        """Re-enqueue a task by id.

        Huey's API doesn't natively support "re-enqueue an existing
        completed task by id with the same args" - the args are not
        retained after completion. The brain stores redacted task inputs, so
        both complete operator replacement collections are required.
        """
        # The bare dispatcher smuggles the brain-supplied task_name through
        # override_kwargs["__z4j_task_name__"]. Extract it on a COPY BEFORE
        # the no-override guard, then collapse an emptied dict back to None.
        # Otherwise the control key alone reads as an operator override and
        # bypasses the fail-closed guard, enqueueing with EMPTY args instead
        # of refusing (1.7.1 H1) -- the brain stores the original args
        # redacted and cannot replay them.
        task_name = None
        if override_kwargs is not None:
            override_kwargs = dict(override_kwargs)
            task_name = override_kwargs.pop("__z4j_task_name__", None)
            if not override_kwargs:
                # A control-key-only dict paired with explicit args represents
                # the complete empty-kwargs half. Without explicit args it is
                # only routing metadata and must still fail closed.
                override_kwargs = {} if override_args is not None else None

        if (override_args is None) != (override_kwargs is None):
            return CommandResult(
                status="failed",
                error=(
                    "huey retry requires both complete override_args and "
                    "override_kwargs; the missing half cannot be recovered "
                    "from the brain's redacted task snapshot"
                ),
            )
        if override_args is None and override_kwargs is None:
            return CommandResult(
                status="failed",
                error=(
                    "huey adapter requires override_args/kwargs to retry - "
                    "the original signature isn't recoverable from the task "
                    "id alone (the brain stores task arguments redacted)"
                ),
            )

        # Look up the original task callable by name. Without a name
        # we can't enqueue. The brain's retry path forwards
        # ``parameters['task_name']`` for engines (like Huey) where
        # the callable lookup is name-based, not id-based. That name is
        # the one the task's lifecycle events carried, which is Huey's
        # bare task name and not the registry key (see
        # ``_resolve_task_entry``).
        if not task_name:
            return CommandResult(
                status="failed",
                error=(
                    "huey adapter retry needs ``__z4j_task_name__`` in "
                    "override_kwargs to look up the registered callable"
                ),
            )
        # The resolver also refuses a registry entry that is not a Huey task
        # (defense-in-depth: a future Huey internal change or a buggy plugin
        # that injects non-task entries would otherwise become an
        # arbitrary-callable invocation path for brain operators).
        callable_obj, refusal = _resolve_task_entry(self.huey, str(task_name))
        if callable_obj is None:
            return CommandResult(status="failed", error=refusal)

        # Mirror submit_task: the registry stores the Task SUBCLASS, so
        # calling ``callable_obj(*args, **kwargs)`` merely CONSTRUCTS a Task
        # (interpreting the args as Task.__init__ params) and never puts
        # anything on the broker -- a silent-success where the operator
        # thinks the retry fired but nothing ran. Instantiate with
        # ``args=/kwargs=`` then ``huey.enqueue`` so a real broker item
        # appears.
        try:
            init_kwargs: dict[str, Any] = {
                "args": tuple(override_args or ()),
                "kwargs": dict(override_kwargs or {}),
            }
            if eta is not None:
                from datetime import UTC, datetime

                init_kwargs["eta"] = datetime.fromtimestamp(eta, tz=UTC)
            if priority is not None:
                init_kwargs["priority"] = priority
            task_instance = callable_obj(**init_kwargs)
            self.huey.enqueue(task_instance)
            new_id = getattr(task_instance, "id", None)
        except Exception as exc:
            return CommandResult(status="failed", error=str(exc))
        return CommandResult(
            status="success",
            result={"new_task_id": new_id, "original_task_id": task_id},
        )

    async def cancel_task(self, task_id: str) -> CommandResult:
        """Register Huey's pending-task revocation for ``task_id``.

        Huey's ``revoke_by_id`` prevents future execution but cannot interrupt
        work that is already running. The result states that limitation rather
        than implying that running work was stopped.
        """
        try:
            self.huey.revoke_by_id(task_id)
        except Exception as exc:
            return CommandResult(status="failed", error=str(exc))
        return CommandResult(
            status="success",
            result={
                "task_id": task_id,
                "revoked": True,
                "pending_only": True,
            },
        )

    async def bulk_retry(
        self,
        filter: dict[str, Any],  # noqa: A002  public bulk_retry signature
        *,
        max: int = 1000,  # noqa: A002  public bulk_retry signature
    ) -> CommandResult:
        return CommandResult(
            status="failed",
            error="bulk_retry is not supported by the Huey adapter (Huey storage cannot enumerate completed tasks by filter)",
        )

    async def purge_queue(
        self,
        queue_name: str,
        *,
        confirm_token: str | None = None,
        force: bool = False,
    ) -> CommandResult:
        return CommandResult(
            status="failed",
            error="purge_queue is not supported by the Huey adapter (huey.flush() would nuke the whole instance, not one queue)",
        )

    async def requeue_dead_letter(self, task_id: str) -> CommandResult:
        return CommandResult(
            status="failed",
            error="huey has no dead-letter concept",
        )

    async def list_dead_letters(
        self,
        queue: str | None = None,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        # Not advertised in capabilities(); fails closed for direct callers.
        del queue, limit, cursor
        raise AdapterError("huey has no dead-letter concept")

    async def rate_limit(
        self,
        task_name: str,
        rate: str,
        *,
        worker_name: str | None = None,
    ) -> CommandResult:
        return CommandResult(
            status="failed",
            error="rate_limit not supported by huey",
        )

    async def restart_worker(self, worker_id: str) -> CommandResult:
        return CommandResult(
            status="failed",
            error="huey consumers expose no remote restart",
        )

    # ------------------------------------------------------------------
    # Capabilities
    # ------------------------------------------------------------------

    def capabilities(self) -> set[str]:
        return set(DEFAULT_CAPABILITIES)


def _resolve_task_entry(huey: Any, name: str) -> tuple[Any | None, str | None]:
    """Find the registered task for a name: ``(entry, None)`` or ``(None, refusal)``.

    Huey keys its registry by ``module.ClassName``, and that key is the name
    discovery reports. A task instance's own ``name`` is the bare class name,
    and that is what lifecycle events carry, so it is the name on the brain's
    task rows and in the retry command the brain builds from them. Both must
    resolve, or the retry of any task the brain learned about from its events
    cannot find its callable.

    The exact registry key wins. Otherwise a bare name resolves only when
    exactly one registered task carries it: two tasks sharing a bare name in
    different modules are refused with a message rather than guessed between.
    An entry that is not a Huey task is refused as well, so nothing but a
    decorated task is ever instantiated for a brain-supplied name.
    """
    registry = getattr(huey, "_registry", None)
    entries = getattr(registry, "_registry", None) if registry is not None else None
    if not isinstance(entries, dict):
        entries = {}
    entry = entries.get(name)
    if entry is None:
        matches = sorted(
            key
            for key, candidate in entries.items()
            if getattr(candidate, "__name__", None) == name
        )
        if len(matches) > 1:
            return None, (
                f"huey task name {name!r} is ambiguous: registered as "
                f"{', '.join(matches)}; use the full registered name"
            )
        if not matches:
            return None, f"unknown huey task {name!r}"
        entry = entries[matches[0]]
    if not _is_huey_task_entry(entry):
        return None, f"registry entry for {name!r} is not a Huey task (refusing to invoke)"
    return entry, None


def _is_huey_task_entry(obj: Any) -> bool:
    """Defense-in-depth: confirm a registry entry is a Huey task.

    Every Huey this adapter runs on (2.4 through 3.x) stores **subclasses
    of ``huey.api.Task``** in ``_registry._registry``, so the entries are
    *classes*, not instances. A ``TaskWrapper`` *instance* is accepted as
    well in case a storage layout stores the decorator's return value.
    """
    try:
        from huey.api import Task as _HueyTask
    except ImportError:  # pragma: no cover
        return True  # huey not installed → can't gate; trust caller

    # The measured shape on Huey 2 and 3: a class derived from Task.
    if isinstance(obj, type) and issubclass(obj, _HueyTask):
        return True
    # The decorator's return value, should a registry ever hold it.
    try:
        from huey.api import TaskWrapper as _TaskWrapper

        if isinstance(obj, _TaskWrapper):
            return True
    except (ImportError, AttributeError):
        pass
    return False


def _broker_type(huey: Any) -> str | None:
    """Sniff the storage backend from the Huey class name."""
    cls = type(huey).__name__
    if "Redis" in cls:
        return "redis"
    if "Sqlite" in cls:
        return "sqlite"
    if "Memory" in cls:
        return "memory"
    if "FileStorage" in cls:
        return "filesystem"
    return None


__all__ = ["ENGINE_NAME", "HueyEngineAdapter"]
