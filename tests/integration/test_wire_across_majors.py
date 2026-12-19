"""What crosses a Huey major on the wire, established by execution.

Huey pickles a ``huey.registry.Message`` for every queued and scheduled task.
Huey 3 widened that tuple from 12 to 15 fields. This module writes work with one
major and reads it with the other, in both directions, against one storage.

z4j owns no queue format. Its two enqueue paths (a schedule fire or submit, and
an operator retry) call ``huey.enqueue`` on the application's own Huey instance,
so what they write is exactly what that Huey writes. The check below puts both
next to the application's own enqueue to prove it: all three cross a major, or
fail to, together. What z4j reads back is the result store, never the queue,
and that read works in both directions.

The measured outcome, which is Huey's and not the adapter's:

- written by Huey 2, read by Huey 3: every message runs;
- written by Huey 3, read by Huey 2: every dequeue raises ``TypeError`` and the
  message is consumed, so the task is lost. A due scheduled task is dropped the
  same way.

It needs two interpreters, so it is defined only when
``Z4J_HUEY_PEER_PYTHON`` names one that has the OTHER Huey major installed
together with ``z4j-huey``. The gate sets it in the Huey block of the
``adapterfloors`` lane (``scripts/ci-local.sh``) and fails if these tests did
not run there. ``Z4J_HUEY_TEST_REDIS_URL`` moves the shared storage from a
SQLite file to Redis.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("huey")

pytestmark = pytest.mark.integration

PEER_PYTHON = os.environ.get("Z4J_HUEY_PEER_PYTHON")
PEER_SCRIPT = Path(__file__).with_name("wire_peer.py")
OWN_MAJOR = int(version("huey").split(".")[0])
TOO_WIDE = "TypeError: Message.__new__() takes from 1 to 13 positional arguments but 16 were given"


def _peer(python: str, *arguments: str) -> dict[str, Any]:
    completed = subprocess.run(
        [python, str(PEER_SCRIPT), *arguments],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]
    return json.loads(completed.stdout.strip().splitlines()[-1])


def _storage(tmp_path: Path) -> tuple[str, str, str]:
    name = f"z4jwire{uuid.uuid4().hex[:16]}"
    url = os.environ.get("Z4J_HUEY_TEST_REDIS_URL")
    if url:
        return "redis", url, name
    return "sqlite", str(tmp_path / "wire.db"), name


def _cross(writer: str, reader: str, tmp_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    backend, location, name = _storage(tmp_path)
    written = _peer(writer, "write", backend, location, name)
    read = _peer(reader, "read", backend, location, name, json.dumps(written))
    return written, read


if PEER_PYTHON:

    def _majors(written: dict[str, Any], read: dict[str, Any]) -> tuple[int, int]:
        return int(written["huey"].split(".")[0]), int(read["huey"].split(".")[0])

    def _assert_crossing(written: dict[str, Any], read: dict[str, Any]) -> None:
        writer_major, reader_major = _majors(written, read)
        assert {writer_major, reader_major} == {2, 3}, (
            "Z4J_HUEY_PEER_PYTHON must have the other Huey major installed; "
            f"both sides report Huey {written['huey']} and {read['huey']}"
        )

        # The result store crosses in both directions: a value and an error
        # written by one major are present under the other. The agent never
        # decodes them, so reconciliation answers "unknown" for both.
        assert read["stored"] == {"succeeded": True, "failed": True}
        assert read["reconciled"] == {"succeeded": "unknown", "failed": "unknown"}

        # Nothing is ever left half-read: the queue and the schedule are empty
        # either way, which is what makes the downgrade direction a loss.
        assert read["left_in_queue"] == 0
        assert read["left_in_schedule"] == 0

        if reader_major >= writer_major:
            assert read["dequeued"] == [
                {"id": task_id, "value": value}
                for task_id, value in zip(written["queued"], (3, 7, 11), strict=True)
            ]
            assert read["schedule"] == {"ids": [written["parked"]]}
            return

        # A Huey 2 reader cannot unpickle a Huey 3 message. The application's
        # own enqueue and both of z4j's fail identically: there is one format.
        assert read["dequeued"] == [{"error": TOO_WIDE}] * 3
        # Huey 2.5.2 and later log the scheduled message and drop it; before
        # that the same TypeError escapes ``read_schedule``.
        assert read["schedule"] in ({"ids": []}, {"error": TOO_WIDE})

    def test_work_written_by_this_huey_and_read_by_the_other_major(tmp_path: Path) -> None:
        written, read = _cross(sys.executable, PEER_PYTHON, tmp_path)
        assert int(written["huey"].split(".")[0]) == OWN_MAJOR
        _assert_crossing(written, read)

    def test_work_written_by_the_other_major_and_read_by_this_huey(tmp_path: Path) -> None:
        written, read = _cross(PEER_PYTHON, sys.executable, tmp_path)
        assert int(read["huey"].split(".")[0]) == OWN_MAJOR
        _assert_crossing(written, read)


def test_the_wire_cases_are_defined_exactly_when_a_peer_interpreter_is_named() -> None:
    cases = {
        "test_work_written_by_this_huey_and_read_by_the_other_major",
        "test_work_written_by_the_other_major_and_read_by_this_huey",
    }
    assert (cases & set(globals())) == (cases if PEER_PYTHON else set())
    assert PEER_SCRIPT.is_file()
