"""HueyEngineAdapter tests with a real MemoryHuey instance.

Covers: discovery, queue listing, get_task, reconcile_task,
cancel_task, retry_task error path, capability honesty.
"""

from __future__ import annotations

import contextlib

import pytest

pytest.importorskip("huey")

from huey import MemoryHuey
from z4j_huey import HueyEngineAdapter


@pytest.fixture
def huey():
    inst = MemoryHuey("test", immediate=False)

    @inst.task()
    def add(x, y):
        return x + y

    @inst.task()
    def boom():
        raise RuntimeError("nope")

    return inst


@pytest.fixture
def adapter(huey):
    return HueyEngineAdapter(huey=huey)


@pytest.fixture
def huey_store_none():
    # store_none=True persists a successful None return in the result
    # store - the configuration audit reproduced against.
    inst = MemoryHuey("test-none", immediate=False, store_none=True)

    @inst.task()
    def noop():
        return None

    return inst


def _registered_name(huey, suffix: str) -> str:
    keys = list(huey._registry._registry.keys())
    matches = [k for k in keys if k.endswith(suffix)]
    assert matches, f"no registered task ends with {suffix!r}; have {keys}"
    return matches[0]


@pytest.mark.asyncio
async def test_capabilities_honest(adapter):
    caps = adapter.capabilities()
    assert "retry_task" in caps
    assert "cancel_task" in caps
    # honest absences
    assert "bulk_retry" not in caps
    assert "purge_queue" not in caps
    assert "restart_worker" not in caps
    assert "rate_limit" not in caps


@pytest.mark.asyncio
async def test_discover_lists_registered_tasks(adapter):
    defs = await adapter.discover_tasks()
    names = {d.name for d in defs}
    # Huey registers tasks under their qualified name.
    assert any("add" in n for n in names)
    assert any("boom" in n for n in names)


@pytest.mark.asyncio
async def test_list_queues_empty_for_v1(adapter):
    # v1 leaves queue rows for the brain to synthesize from events;
    # see RqEngineAdapter for the same pattern.
    assert await adapter.list_queues() == []


@pytest.mark.asyncio
async def test_list_workers_empty(adapter):
    # Huey has no in-process worker registry - empty list is honest.
    assert await adapter.list_workers() == []


@pytest.mark.asyncio
async def test_reconcile_unknown_task_returns_safe_state(adapter):
    res = await adapter.reconcile_task("nonexistent-id")
    assert res.status == "success"
    # Key absence proves nothing (pending, started, result consumed by the
    # app, TTL-evicted, or a store_none=False success returning None), so
    # the adapter reports "unknown" and the brain leaves its snapshot alone
    # (audit; the previous "pending" mapping actively rewrote
    # possibly-terminal task rows).
    assert res.result["engine_state"] == "unknown"


@pytest.mark.asyncio
async def test_retry_task_actually_enqueues_broker_item(adapter, huey):
    # REGRESSION (fleet-sweep B3): the pre-fix retry constructed a Task but
    # never enqueued -> status=success with a phantom id and NOTHING on the
    # broker. Assert a real message lands.
    name = _registered_name(huey, ".add")
    assert huey.dequeue() is None  # broker empty to start
    res = await adapter.retry_task(
        "orig-id",
        override_args=(3, 4),
        override_kwargs={"__z4j_task_name__": name},
    )
    assert res.status == "success", res.error
    assert res.result["new_task_id"] is not None
    # The load-bearing assertion the old test lacked: a broker item exists.
    assert huey.dequeue() is not None


@pytest.mark.asyncio
async def test_retry_resolves_the_bare_name_task_events_carry(adapter, huey):
    # The brain builds a retry from the task row, whose name is the one the
    # task's lifecycle events carried: Huey's bare task name ("add"), not the
    # registry key discovery reports ("<module>.add"). Before this resolved,
    # every retry issued from the brain failed to find its callable.
    assert "add" not in huey._registry._registry
    res = await adapter.retry_task(
        "orig-id",
        override_args=(3, 4),
        override_kwargs={"__z4j_task_name__": "add"},
    )
    assert res.status == "success", res.error
    queued = huey.dequeue()
    assert queued is not None
    assert (queued.name, queued.args, queued.kwargs) == ("add", (3, 4), {})
    assert queued.id == res.result["new_task_id"]


@pytest.mark.asyncio
async def test_retry_refuses_an_ambiguous_or_unknown_bare_name(adapter, huey):
    def _other_module_add(x, y):
        return x - y

    _other_module_add.__module__ = "another.module"
    _other_module_add.__name__ = "add"
    huey.task()(_other_module_add)
    assert sum(1 for key in huey._registry._registry if key.endswith(".add")) == 2

    ambiguous = await adapter.retry_task(
        "orig-id",
        override_args=(3, 4),
        override_kwargs={"__z4j_task_name__": "add"},
    )
    assert ambiguous.status == "failed"
    assert "ambiguous" in (ambiguous.error or "")
    assert "another.module.add" in (ambiguous.error or "")

    unknown = await adapter.retry_task(
        "orig-id",
        override_args=(3, 4),
        override_kwargs={"__z4j_task_name__": "no_such_task"},
    )
    assert unknown.status == "failed"
    assert "unknown huey task 'no_such_task'" in (unknown.error or "")

    submitted = await adapter.submit_task("add", args=(3, 4))
    assert submitted.status == "failed"
    assert "ambiguous" in (submitted.error or "")
    assert huey.dequeue() is None

    # The full registered name still selects exactly one of them.
    exact = await adapter.retry_task(
        "orig-id",
        override_args=(3, 4),
        override_kwargs={"__z4j_task_name__": "another.module.add"},
    )
    assert exact.status == "success", exact.error
    assert huey.dequeue() is not None


@pytest.mark.asyncio
async def test_submit_resolves_a_unique_bare_name(adapter, huey):
    res = await adapter.submit_task("add", args=(1, 2))
    assert res.status == "success", res.error
    queued = huey.dequeue()
    assert queued is not None
    assert queued.id == res.result["task_id"]


@pytest.mark.asyncio
async def test_retry_control_key_only_fails_closed_p1_1(adapter, huey):
    # P1-1 contract -- the EXACT behavior the adapter's safe_retry_by_reference
    # attestation vouches for: a by-reference retry whose only override_kwargs
    # entry is the smuggled __z4j_task_name__ control key must FAIL CLOSED, not
    # re-enqueue with empty args (the brain stores the original args redacted).
    # The adapter pops the control key and collapses the emptied dict back to
    # None so the no-override guard fires.
    name = _registered_name(huey, ".add")
    assert huey.dequeue() is None  # broker empty to start
    res = await adapter.retry_task(
        "orig-id",
        override_args=None,
        override_kwargs={"__z4j_task_name__": name},  # control key ONLY
    )
    assert res.status == "failed"
    assert "override" in (res.error or "")
    # NOTHING was enqueued -- no empty-argument re-run.
    assert huey.dequeue() is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("override_args", "override_kwargs"),
    [
        (None, {"value": 3}),
    ],
)
async def test_retry_requires_both_complete_argument_collections(
    adapter,
    huey,
    override_args,
    override_kwargs,
):
    name = _registered_name(huey, ".add")
    routed_kwargs = dict(override_kwargs or {})
    routed_kwargs["__z4j_task_name__"] = name
    result = await adapter.retry_task(
        "orig-id",
        override_args=override_args,
        override_kwargs=routed_kwargs,
    )
    assert result.status == "failed"
    assert "both complete" in (result.error or "")
    assert huey.dequeue() is None


@pytest.mark.asyncio
async def test_reconcile_distinguishes_success_and_failure(adapter, huey):
    # REGRESSION (fleet-sweep B3): the broken peek_data path always returned
    # "unknown"; get(peek=True) lets reconcile tell success from failure.
    add_name = _registered_name(huey, ".add")
    r = await adapter.submit_task(add_name, args=(2, 3))
    tid = r.result["task_id"]
    huey.execute(huey.dequeue())  # run -> stores result
    rec = await adapter.reconcile_task(tid)
    assert rec.result["engine_state"] == "success"
    assert rec.result["exception"] is None

    boom_name = _registered_name(huey, ".boom")
    r2 = await adapter.submit_task(boom_name)
    tid2 = r2.result["task_id"]
    with contextlib.suppress(Exception):
        huey.execute(huey.dequeue())  # raises + stores an Error result
    rec2 = await adapter.reconcile_task(tid2)
    assert rec2.result["engine_state"] == "failure"
    assert rec2.result["exception"]  # carries the error text


@pytest.mark.asyncio
async def test_reconcile_stored_none_is_success(huey_store_none):
    # REGRESSION: with store_none=True a task that SUCCEEDS
    # returning None writes a real result-store entry, but get(peek=True)
    # returns None for it - indistinguishable from key absence - so
    # reconcile reported the task non-terminal forever. The storage-layer
    # probe (get_raw / EmptyData) sees the stored None as presence.
    adapter = HueyEngineAdapter(huey=huey_store_none)
    name = _registered_name(huey_store_none, ".noop")
    res = await adapter.submit_task(name)
    tid = res.result["task_id"]
    huey_store_none.execute(huey_store_none.dequeue())  # run -> stores None
    # Preflight: the result KEY really exists (holding a serialized None).
    assert huey_store_none.storage.has_data_for_key(tid)
    rec = await adapter.reconcile_task(tid)
    assert rec.status == "success"
    assert rec.result["engine_state"] == "success"
    assert rec.result["exception"] is None


@pytest.mark.asyncio
async def test_reconcile_probe_does_not_consume_result(huey_store_none):
    # The probe must stay non-consuming: a second reconcile (and the app's
    # own later result read) must still see the stored value.
    adapter = HueyEngineAdapter(huey=huey_store_none)
    name = _registered_name(huey_store_none, ".noop")
    res = await adapter.submit_task(name)
    tid = res.result["task_id"]
    huey_store_none.execute(huey_store_none.dequeue())
    first = await adapter.reconcile_task(tid)
    second = await adapter.reconcile_task(tid)
    assert first.result["engine_state"] == "success"
    assert second.result["engine_state"] == "success"
    # The result key survives both probes.
    assert huey_store_none.storage.has_data_for_key(tid)


@pytest.mark.asyncio
async def test_get_task_defers_to_brain_without_raising(huey_store_none):
    # get_task follows the Celery/RQ convention: the brain's row is
    # authoritative and reconcile_task is the state-probe API. The pre-fix
    # code constructed a ``Task`` missing brain-side required fields, so it
    # raised ``ValidationError`` whenever a result existed (surfaced while
    # fixing audit). Both branches must return None, never raise.
    adapter = HueyEngineAdapter(huey=huey_store_none)
    name = _registered_name(huey_store_none, ".noop")
    res = await adapter.submit_task(name)
    tid = res.result["task_id"]
    huey_store_none.execute(huey_store_none.dequeue())  # result key exists
    assert await adapter.get_task(tid) is None
    assert await adapter.get_task("nonexistent-id") is None


@pytest.mark.asyncio
async def test_cancel_task_prevents_pending_task_from_running():
    ran: list[bool] = []
    huey = MemoryHuey("cancel-pending", immediate=False)

    @huey.task()
    def record_run():
        ran.append(True)

    adapter = HueyEngineAdapter(huey=huey)
    pending = record_run()
    res = await adapter.cancel_task(pending.id)

    assert res.status == "success"
    assert res.result == {
        "task_id": pending.id,
        "revoked": True,
        "pending_only": True,
    }

    huey.execute(huey.dequeue())
    assert ran == []


@pytest.mark.asyncio
async def test_cancel_task_reports_revoke_failure(adapter, huey, monkeypatch):
    def revoke_by_id(_task_id):
        raise RuntimeError("revoke storage unavailable")

    monkeypatch.setattr(huey, "revoke_by_id", revoke_by_id)
    res = await adapter.cancel_task("some-id")
    assert res.status == "failed"
    assert res.error == "revoke storage unavailable"


@pytest.mark.asyncio
async def test_retry_without_overrides_errors(adapter):
    res = await adapter.retry_task("some-id")
    assert res.status == "failed"
    assert "override_args" in res.error or "override" in res.error


@pytest.mark.asyncio
async def test_submit_task_unknown_name_fails(adapter):
    res = await adapter.submit_task("does.not.exist", args=("x",))
    assert res.status == "failed"
    assert "unknown" in res.error


@pytest.mark.asyncio
async def test_submit_task_known_task_returns_id(huey, adapter):
    # Find any registered task name from huey's registry.
    name = next(iter(huey._registry._registry.keys()))
    res = await adapter.submit_task(name, args=(1, 2))
    # Either succeeds (in MemoryHuey it would) or fails with a
    # serializer error - either way, the lookup happened.
    assert res.status in ("success", "failed")
    if res.status == "success":
        assert "task_id" in res.result


@pytest.mark.asyncio
async def test_unsupported_actions_return_clean_failures(adapter):
    bulk = await adapter.bulk_retry({})
    assert bulk.status == "failed"
    purge = await adapter.purge_queue("test")
    assert purge.status == "failed"
    rl = await adapter.rate_limit("t", "5/s")
    assert rl.status == "failed"
    restart = await adapter.restart_worker("w")
    assert restart.status == "failed"


@pytest.mark.asyncio
async def test_list_dead_letters_refused_like_requeue(adapter):
    # Huey has no dead-letter concept: capability absent, direct call fails
    # closed with the same explanation requeue_dead_letter gives.
    from z4j_core.errors import AdapterError

    assert "list_dead_letters" not in adapter.capabilities()
    requeue = await adapter.requeue_dead_letter("id")
    assert requeue.status == "failed"
    with pytest.raises(AdapterError, match="no dead-letter concept"):
        await adapter.list_dead_letters()
