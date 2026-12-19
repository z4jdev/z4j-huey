"""One side of the cross-major wire check in ``test_wire_across_majors.py``.

Run as a script under an interpreter that has one Huey major installed. It is
not a test module: the test starts it twice, once per major, against the same
storage, so that work written by one Huey is read by the other.

    wire_peer.py write <backend> <location> <name>
    wire_peer.py read  <backend> <location> <name> <json from the writer>

``backend`` is ``sqlite`` (``location`` is the database file) or ``redis``
(``location`` is the URL). The outcome is one JSON object on stdout.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime
from importlib.metadata import version
from typing import Any

from huey import RedisHuey, SqliteHuey
from z4j_huey import HueyEngineAdapter


def _build(backend: str, location: str, name: str) -> Any:
    if backend == "redis":
        return RedisHuey(name, url=location)
    return SqliteHuey(name, filename=location)


def _write(huey: Any, adapter: HueyEngineAdapter, add: Any, boom: Any) -> dict[str, Any]:
    # Two finished tasks first, so the result store holds one value and one
    # error written by this Huey.
    succeeded = add(10, 20)
    huey.execute(huey.dequeue())
    failed = boom()
    huey.execute(huey.dequeue())

    # Then three queued messages: the application's own enqueue, and the two
    # ways z4j enqueues (a schedule fire or submit, and an operator retry).
    native = add(1, 2)
    submitted = asyncio.run(adapter.submit_task("add", args=(3, 4)))
    retried = asyncio.run(
        adapter.retry_task(
            "original-id",
            override_args=(5, 6),
            override_kwargs={"__z4j_task_name__": "add"},
        ),
    )
    assert submitted.status == "success", submitted.error
    assert retried.status == "success", retried.error

    # And one message parked in the schedule, already due.
    parked = add.s(7, 8)
    parked.eta = datetime(2001, 1, 1)
    huey.add_schedule(parked)

    return {
        "succeeded": succeeded.id,
        "failed": failed.id,
        "queued": [native.id, submitted.result["task_id"], retried.result["new_task_id"]],
        "parked": parked.id,
    }


def _read(huey: Any, adapter: HueyEngineAdapter, written: dict[str, Any]) -> dict[str, Any]:
    dequeued: list[dict[str, Any]] = []
    for _ in written["queued"]:
        try:
            task = huey.dequeue()
        except Exception as exc:
            dequeued.append({"error": f"{type(exc).__name__}: {exc}"})
            continue
        if task is None:
            dequeued.append({"empty": True})
        else:
            dequeued.append({"id": task.id, "value": huey.execute(task)})

    try:
        due = [task.id for task in huey.read_schedule()]
        schedule: dict[str, Any] = {"ids": due}
    except Exception as exc:
        schedule = {"error": f"{type(exc).__name__}: {exc}"}

    stored = {
        key: bool(huey.storage.has_data_for_key(written[key])) for key in ("succeeded", "failed")
    }
    reconciled = {
        key: asyncio.run(adapter.reconcile_task(written[key])).result["engine_state"]
        for key in ("succeeded", "failed")
    }
    outcome = {
        "dequeued": dequeued,
        "left_in_queue": huey.pending_count(),
        "schedule": schedule,
        "left_in_schedule": huey.scheduled_count(),
        "stored": stored,
        "reconciled": reconciled,
    }
    huey.flush()  # leave the shared storage as it was found
    return outcome


def main(argv: list[str]) -> int:
    mode, backend, location, name = argv[:4]
    huey = _build(backend, location, name)

    @huey.task()
    def add(left: int, right: int) -> int:
        return left + right

    @huey.task()
    def boom() -> None:
        raise RuntimeError("wire")

    adapter = HueyEngineAdapter(huey=huey)
    if mode == "write":
        outcome = _write(huey, adapter, add, boom)
    else:
        outcome = _read(huey, adapter, json.loads(argv[4]))
    outcome["huey"] = version("huey")
    sys.stdout.write(json.dumps(outcome) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
